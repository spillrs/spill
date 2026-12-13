use base64::{Engine, prelude::BASE64_STANDARD};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    task::JoinHandle,
};

pub const BIN: &str = env!("CARGO_BIN_EXE_spill");

pub(crate) fn control_endpoint(root: &Path) -> PathBuf {
    #[cfg(unix)]
    return root.join("control.sock");
    #[cfg(windows)]
    root.file_name().unwrap().into()
}

#[cfg(unix)]
async fn connect(endpoint: &Path) -> std::io::Result<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(endpoint).await
}

#[cfg(windows)]
async fn connect(
    endpoint: &Path,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    let sid = windows_token::Token::open_current_process_with_access(8)
        .unwrap()
        .user_sid()
        .unwrap()
        .to_display_string();
    let name = format!(r"\\.\pipe\spill.{sid}.{}", endpoint.display());
    loop {
        match tokio::net::windows::named_pipe::ClientOptions::new()
            .security_qos_flags(0x0001_0000)
            .open(&name)
        {
            Err(error) if error.raw_os_error() == Some(231) => {
                tokio::time::sleep(Duration::from_millis(10)).await
            }
            result => return result,
        }
    }
}
pub struct Daemon {
    pub child: Child,
    pub socket: PathBuf,
}
#[derive(Clone)]
pub(crate) struct DaemonConfig {
    pub(crate) listen: std::net::SocketAddr,
    pub(crate) web_listen: Option<std::net::SocketAddr>,
    pub(crate) allow_local_network: bool,
    pub(crate) port_mapping: bool,
    pub(crate) port_mapping_gateway: Option<String>,
    pub(crate) utp: Option<bool>,
    pub(crate) peers: Option<usize>,
    pub(crate) session_peers: Option<usize>,
    pub(crate) write_queue_bytes: Option<usize>,
    pub(crate) active_downloads: usize,
    pub(crate) active_seeds: usize,
    pub(crate) trackers: bool,
    pub(crate) dht: bool,
    pub(crate) dht_bootstrap: Vec<String>,
    pub(crate) pex: bool,
    pub(crate) web_seeds: bool,
    pub(crate) upload_limit: u64,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:0".parse().unwrap(),
            web_listen: None,
            allow_local_network: true,
            port_mapping: false,
            port_mapping_gateway: None,
            utp: None,
            peers: Some(4),
            session_peers: None,
            write_queue_bytes: Some(32768),
            active_downloads: 1,
            active_seeds: 1,
            trackers: false,
            dht: false,
            dht_bootstrap: Vec::new(),
            pex: false,
            web_seeds: true,
            upload_limit: 0,
        }
    }
}

impl DaemonConfig {
    pub(crate) fn write(&self, root: &Path) {
        let sections = [
            (
                "",
                json!({
                    "state_dir": root.join("state"),
                    "download_dir": root.join("downloads"),
                    "control_socket": control_endpoint(root),
                    "listen": self.listen,
                    "web_listen": self.web_listen.map(|a| a.to_string()).unwrap_or_default(),
                    "allow_local_network": self.allow_local_network,
                    "port_mapping": self.port_mapping,
                    "port_mapping_gateway": self.port_mapping_gateway,
                    "utp": self.utp,
                    "peer_encryption": "allowed",
                    "peers": self.peers,
                    "session_peers": self.session_peers,
                    "write_queue_bytes": self.write_queue_bytes,
                    "active_downloads": self.active_downloads,
                    "active_seeds": self.active_seeds,
                    "dht_bootstrap": self.dht_bootstrap,
                }),
            ),
            (
                "\n[defaults]\n",
                json!({
                    "trackers": self.trackers,
                    "dht": self.dht,
                    "pex": self.pex,
                    "web_seeds": self.web_seeds,
                    "upload_limit": self.upload_limit,
                }),
            ),
        ];
        let mut text = String::new();
        for (header, values) in sections {
            text.push_str(header);
            for (key, value) in values.as_object().unwrap() {
                if !value.is_null() {
                    text.push_str(&format!("{key} = {value}\n"));
                }
            }
        }
        std::fs::write(root.join("config.toml"), text).unwrap();
    }
}

impl Daemon {
    pub async fn start(root: &Path, config: DaemonConfig) -> Self {
        config.write(root);
        Self::start_config(root).await
    }
    pub async fn start_config(root: &Path) -> Self {
        let socket = control_endpoint(root);
        let config = root.join("config.toml");
        let child = Command::new(BIN)
            .arg("serve")
            .arg("--config")
            .arg(config)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut daemon = Self { child, socket };
        daemon.wait_ready().await;
        daemon
    }
    pub async fn wait_ready(&mut self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    panic!("daemon exited: {status}");
                }
                if connect(&self.socket).await.is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("daemon readiness");
        // A bound control socket can precede the HTTP listener's startup.
        self.call(json!({"op":"health"})).await;
    }
    pub async fn raw(&self, request: Value) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = connect(&self.socket).await.unwrap();
            let mut bytes = serde_json::to_vec(&request).unwrap();
            bytes.push(b'\n');
            stream.write_all(&bytes).await.unwrap();
            let mut bytes = Vec::new();
            BufReader::new(stream)
                .read_until(b'\n', &mut bytes)
                .await
                .unwrap();
            serde_json::from_slice(&bytes).unwrap()
        })
        .await
        .expect("control deadline")
    }
    pub async fn call(&self, request: Value) -> Value {
        let response = self.raw(request).await;
        assert_eq!(response["code"], 0, "{response}");
        response["data"].clone()
    }
    pub async fn add(&self, bytes: &[u8], output: Option<&Path>) -> String {
        self.call(json!({"op":"add","metainfo":BASE64_STANDARD.encode(bytes),"magnet":null,"output_dir":output}))
            .await["id"]
            .as_str()
            .unwrap()
            .into()
    }
    pub async fn state(&self, id: &str, state: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = self.call(json!({"op":"get","id":id})).await;
                assert!(row["last_error"].is_null(), "{row}");
                if row["state"] == state {
                    return row;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("waiting for {state}"))
    }
    pub async fn failed(&self, id: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = self.call(json!({"op":"get","id":id})).await;
                if row["last_error"].is_string() {
                    return row;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("waiting for torrent failure")
    }
    pub async fn stop(&mut self) {
        self.call(json!({"op":"shutdown"})).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(4), self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}
pub async fn peer_frame(peer: &mut tokio::net::TcpStream) -> Vec<u8> {
    let length = peer.read_u32().await.unwrap();
    let mut bytes = length.to_be_bytes().to_vec();
    bytes.resize(4 + length as usize, 0);
    peer.read_exact(&mut bytes[4..]).await.unwrap();
    bytes
}

pub async fn raw_peer(address: &str, hash: [u8; 20], identity: u8) -> tokio::net::TcpStream {
    let mut peer = tokio::net::TcpStream::connect(address).await.unwrap();
    peer.write_all(
        &spill::protocol::peer::Handshake {
            reserved: [0; 8],
            info_hash: hash,
            peer_id: [identity; 20],
        }
        .encode(),
    )
    .await
    .unwrap();
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await.unwrap();
    peer
}

pub struct WebSeed {
    pub url: String,
    pub hits: Arc<AtomicUsize>,
    pub requests: Arc<Mutex<Vec<(String, usize, usize)>>>,
    task: JoinHandle<()>,
}
impl Drop for WebSeed {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl WebSeed {
    pub async fn new() -> Self {
        let mut seed = Self::files(&[("/payload", b"abc")], false).await;
        seed.url.push_str("payload");
        seed
    }

    // The first response can carry incorrect bytes with otherwise valid HTTP
    // framing, so recovery must pass through piece hashing rather than HTTP retry.
    pub async fn files(files: &[(&str, &[u8])], corrupt_first: bool) -> Self {
        let files: Vec<_> = files
            .iter()
            .map(|(p, b)| (p.to_string(), b.to_vec()))
            .collect();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let count = hits.clone();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let log = requests.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                while !bytes.ends_with(b"\r\n\r\n") {
                    bytes.push(stream.read_u8().await.unwrap());
                }
                let request = String::from_utf8(bytes).unwrap();
                assert_eq!(
                    request.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("user-agent")
                            .then_some(value.trim())
                    }),
                    Some(concat!("spill/", env!("CARGO_PKG_VERSION")))
                );
                let path = request.split_whitespace().nth(1).unwrap();
                let range = request
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("range").then_some(value.trim())
                    })
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap();
                let (start, end) = range.split_once('-').unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                log.lock().unwrap().push((path.to_owned(), start, end));
                let (_, content) = files
                    .iter()
                    .find(|(p, _)| p == path)
                    .expect("unexpected web-seed path");
                let mut body = content[start..=end].to_vec();
                if count.fetch_add(1, Ordering::Relaxed) == 0 && corrupt_first {
                    body[0] ^= 0xff;
                }
                let header = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nConnection: close\r\n\r\n",
                    body.len(),
                    content.len()
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });
        Self {
            url,
            hits,
            requests,
            task,
        }
    }
}
pub fn metainfo(web: Option<&str>) -> Vec<u8> {
    let mut bytes = b"d".to_vec();
    if let Some(url) = web {
        bytes.extend_from_slice(format!("8:url-list{}:{url}", url.len()).as_bytes());
    }
    bytes.extend_from_slice(b"4:infod6:lengthi3e4:name1:x12:piece lengthi4e6:pieces20:");
    bytes.extend_from_slice(&Sha1::digest(b"abc"));
    bytes.extend_from_slice(b"ee");
    bytes
}
// Tiny multi-file torrents with four-byte pieces, including cross-file pieces.
// Padding participates in hashes but must never be requested or materialized.
pub fn multifile_metainfo(web: &str, files: &[(&str, &[u8], bool)]) -> Vec<u8> {
    let mut bytes = format!("d8:url-list{}:{web}4:infod5:filesl", web.len()).into_bytes();
    let mut content = Vec::new();
    for (name, data, padding) in files {
        bytes.push(b'd');
        if *padding {
            bytes.extend_from_slice(b"4:attr1:p");
        }
        bytes.extend_from_slice(
            format!("6:lengthi{}e4:pathl{}:{name}ee", data.len(), name.len()).as_bytes(),
        );
        content.extend_from_slice(data);
    }
    bytes.extend_from_slice(
        format!(
            "e4:name4:test12:piece lengthi4e6:pieces{}:",
            content.len().div_ceil(4) * 20
        )
        .as_bytes(),
    );
    for piece in content.chunks(4) {
        bytes.extend_from_slice(&Sha1::digest(piece));
    }
    bytes.extend_from_slice(b"ee");
    bytes
}

pub async fn http(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &[u8],
) -> String {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let token = token
        .map(|t| format!("X-Spill-Token: {t}\r\n"))
        .unwrap_or_default();
    let content_type = if path.starts_with("/api/upload") {
        "application/x-bittorrent"
    } else {
        "application/json"
    };
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\n{token}Content-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    String::from_utf8(bytes).unwrap()
}
