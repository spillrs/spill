use crate::v2_peer as raw;
use sha1::{Digest, Sha1};
use spill::engine::{
    parse_owned,
    session::{Limits, NetworkOptions, Session},
    settings::TorrentSettings,
    storage::{
        object::{Credentials, GuardMode, ObjectStorage},
        remote::{RemoteDestination, RemoteHeader, RemotePersistence, RemotePiece},
    },
    torrent::{Destination, TorrentOptions, TorrentSource},
};
use std::{
    collections::BTreeMap,
    env, fs,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpStream;

type Snapshot = Arc<Mutex<(Option<RemoteHeader>, BTreeMap<u32, RemotePiece>)>>;

#[tokio::test]
#[ignore = "requires pinned loopback AWS Emulator; run tests/interop/s3_emulator.py"]
async fn download_seed_and_restore_v1() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let get = |name| env::var(name).unwrap();
        let endpoint: url::Url = get("AWS_ENDPOINT_URL").parse().unwrap();
        assert_eq!(endpoint.host_str(), Some("127.0.0.1"));
        let storage = ObjectStorage::new(
            endpoint,
            "us-east-1".into(),
            get("SPILL_TEST_S3_BUCKET"),
            true,
            Credentials::new(get("AWS_ACCESS_KEY_ID"), get("AWS_SECRET_ACCESS_KEY"), None),
            Some(fs::read(get("AWS_CA_BUNDLE")).unwrap()),
            match get("SPILL_TEST_S3_GUARD").as_str() {
                "etag" => GuardMode::StableEtag,
                "version" => GuardMode::Version,
                _ => unreachable!(),
            },
        )
        .unwrap()
        .with_assembly_bytes(12)
        .unwrap();
        // Piece A has data, interior padding, more data, and trailing padding.
        let mut bytes = b"d4:infod5:filesld6:lengthi2e4:pathl1:aeed4:attr1:p6:lengthi1e4:pathl1:peed6:lengthi1e4:pathl1:beed4:attr1:p6:lengthi2e4:pathl1:qeed6:lengthi12e4:pathl1:ceee4:name6:bundle12:piece lengthi6e6:pieces60:".to_vec();
        bytes.extend_from_slice(&Sha1::digest(b"ab\0c\0\0"));
        bytes.extend_from_slice(&Sha1::digest(b"defghi"));
        bytes.extend_from_slice(&Sha1::digest(b"jklmno"));
        bytes.extend_from_slice(b"ee");
        let meta = parse_owned(&bytes).unwrap();
        let key = meta.info_hash().wire_key();
        let snapshot = Arc::new(Mutex::new((None::<RemoteHeader>, BTreeMap::<u32, RemotePiece>::new())));
        let options = |meta: &spill::protocol::metainfo::OwnedMetainfo, snapshot: &Snapshot| {
            let (commit, load, lookup) = (snapshot.clone(), snapshot.clone(), snapshot.clone());
            let mut options = TorrentOptions::new(TorrentSource::Metainfo(meta.clone()), Destination::Remote(RemoteDestination {
                storage: storage.clone(), prefix: get("SPILL_TEST_S3_GUARD"), completed_announces: Vec::new(),
                persistence: RemotePersistence {
                    commit: Some(Arc::new(move |header, records, _retain_roots| {
                        let mut snapshot = commit.lock().unwrap();
                        snapshot.0 = Some(header);
                        snapshot.1.extend(records);
                        Ok(())
                    })),
                    load: Some(Arc::new(move || Ok(load.lock().unwrap().0.clone()))),
                    piece: Some(Arc::new(move |piece| Ok(lookup.lock().unwrap().1.get(&piece).cloned()))),
                },
            }));
            options.settings = TorrentSettings { trackers: false, dht: false, pex: false, web_seeds: false, ..Default::default() };
            options
        };
        let network = || NetworkOptions { listen: "127.0.0.1:0".parse().unwrap(), allow_local_network: true, ..Default::default() };
        let admitting = Session::bind(network(), Limits::default()).await.unwrap();
        let handle = admitting.admit(options(&meta, &snapshot)).unwrap();
        let mut source = TcpStream::connect(admitting.local_addr()).await.unwrap();
        raw::initiate(&mut source, key, 12, false).await;
        raw::send(&mut source, 5, &[0x80]).await;
        raw::send(&mut source, 1, &[]).await;
        loop {
            let frame = raw::frame(&mut source).await.unwrap();
            if frame.first() == Some(&6) {
                let index = u32::from_be_bytes(frame[1..5].try_into().unwrap());
                assert_eq!(index, 0);
                let offset = u32::from_be_bytes(frame[5..9].try_into().unwrap()) as usize;
                let length = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
                raw::send(&mut source, 7, &[&frame[1..9], &b"ab\0c\0\0"[offset..offset+length]].concat()).await;
            } else if frame.first() == Some(&4) {
                assert_eq!(&frame[1..], &0u32.to_be_bytes());
                break;
            }
        }
        read_a(admitting.local_addr(), key).await;
        assert_eq!(handle.snapshot().progress.verified_pieces, 1);
        drop(source);
        handle.stop().await.unwrap();
        admitting.shutdown().await.unwrap();
        {
            let snapshot = snapshot.lock().unwrap();
            assert_eq!(snapshot.0.as_ref().unwrap().verified, [0x80]);
            assert_eq!(snapshot.1.len(), 1);
        }
        let restarted = Session::bind(network(), Limits::default()).await.unwrap();
        let restored = restarted.admit(options(&meta, &snapshot)).unwrap();
        read_a(restarted.local_addr(), key).await;
        assert_eq!(restored.snapshot().progress.verified_pieces, 1);
        let mut source = TcpStream::connect(restarted.local_addr()).await.unwrap();
        raw::initiate(&mut source, key, 12, false).await;
        raw::send(&mut source, 5, &[0x40]).await;
        raw::send(&mut source, 1, &[]).await;
        let request = raw::next(&mut source, 6).await;
        assert_eq!(request[1..], raw::request(1, 0, 6));
        raw::send(&mut source, 7, &[&request[1..9], b"defghi"].concat()).await;
        let gate = std::path::PathBuf::from(get("SPILL_TEST_S3_GATE"));
        while !gate.join("held").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // A fresh peer sees only A and can read it even though S3 has accepted B.
        read_a(restarted.local_addr(), key).await;
        assert_eq!(restored.snapshot().progress.verified_pieces, 1);

        // A different session using the same client cannot allocate another piece yet.
        let other_session = Session::bind(network(), Limits::default()).await.unwrap();
        let other_meta = parse_owned(&crate::payload::seed_metainfo("other", b"xyz", None)).unwrap();
        let other = other_session.admit(options(&other_meta, &Default::default())).unwrap();
        let mut peer = TcpStream::connect(other_session.local_addr()).await.unwrap();
        raw::initiate(&mut peer, other_meta.info_hash().wire_key(), 16, false).await;
        raw::send(&mut peer, 5, &[0x80]).await;
        raw::send(&mut peer, 1, &[]).await;
        let request = {
            let request = raw::next(&mut peer, 6);
            tokio::pin!(request);
            assert!(tokio::time::timeout(Duration::from_millis(200), &mut request).await.is_err());
            // The incumbent has more work ready before the held PUT frees the budget.
            raw::send(&mut source, 4, &2u32.to_be_bytes()).await;
            fs::write(gate.join("release"), []).unwrap();
            assert_eq!(raw::next(&mut source, 4).await, [4, 0, 0, 0, 1]);
            request.await
        };
        assert_eq!(request[1..], raw::request(0, 0, 3));
        raw::send(&mut peer, 7, &[&request[1..9], b"xyz"].concat()).await;
        other.wait_complete().await.unwrap();
        other_session.shutdown().await.unwrap();
        let request = raw::next(&mut source, 6).await;
        assert_eq!(request[1..], raw::request(2, 0, 6));
        raw::send(&mut source, 7, &[&request[1..9], b"jklmno"].concat()).await;
        restored.wait_complete().await.unwrap();
        {
            let snapshot = snapshot.lock().unwrap();
            assert_eq!(snapshot.0.as_ref().unwrap().verified, [0xe0]);
            assert_eq!(snapshot.1.len(), 3);
        }
        restarted.shutdown().await.unwrap();
    }).await.unwrap();
}

async fn read_a(address: std::net::SocketAddr, key: [u8; 20]) {
    let mut peer = TcpStream::connect(address).await.unwrap();
    raw::initiate(&mut peer, key, 13, false).await;
    assert_eq!(raw::next(&mut peer, 5).await, [5, 0x80]);
    raw::send(&mut peer, 2, &[]).await;
    raw::next(&mut peer, 1).await;
    raw::send(&mut peer, 6, &raw::request(0, 0, 6)).await;
    let frame = raw::next(&mut peer, 7).await;
    assert_eq!(&frame[1..9], &[0; 8]);
    assert_eq!(&frame[9..], b"ab\0c\0\0");
}

const TEST_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBazCCARKgAwIBAgIUOWSIwMJjuXLWRHpFRZvEzgAsbK0wCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJMTI3LjAuMC4xMCAXDTI2MTIxMDE3Mzg0OFoYDzIxMjYxMTE2
MTczODQ4WjAUMRIwEAYDVQQDDAkxMjcuMC4wLjEwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAARTdevyoqvjk/QNqj6V1NqqWLdQTYchGCSVfP31rQTGJ8eSHvVKCSSx
s+3TsER3wkerXfAWr4vCVqSy7c2LIM/ao0AwPjAdBgNVHQ4EFgQUSGRp7WbHlLFB
lvwXUupEDMyawEcwDwYDVR0RBAgwBocEfwAAATAMBgNVHRMBAf8EAjAAMAoGCCqG
SM49BAMCA0cAMEQCIG5CyAxbHu71etqAms/Qk9oarosHzJPTbcMWa1l3tXQiAiAP
D5NzXS1XAgOxKxyCv1worFkBxMfYaIPM/4KbnD0Muw==
-----END CERTIFICATE-----
";

const TEST_CERT_DER_B64: &str = "\
MIIBazCCARKgAwIBAgIUOWSIwMJjuXLWRHpFRZvEzgAsbK0wCgYIKoZIzj0EAwIw\
FDESMBAGA1UEAwwJMTI3LjAuMC4xMCAXDTI2MTIxMDE3Mzg0OFoYDzIxMjYxMTE2\
MTczODQ4WjAUMRIwEAYDVQQDDAkxMjcuMC4wLjEwWTATBgcqhkjOPQIBBggqhkjO\
PQMBBwNCAARTdevyoqvjk/QNqj6V1NqqWLdQTYchGCSVfP31rQTGJ8eSHvVKCSSx\
s+3TsER3wkerXfAWr4vCVqSy7c2LIM/ao0AwPjAdBgNVHQ4EFgQUSGRp7WbHlLFB\
lvwXUupEDMyawEcwDwYDVR0RBAgwBocEfwAAATAMBgNVHRMBAf8EAjAAMAoGCCqG\
SM49BAMCA0cAMEQCIG5CyAxbHu71etqAms/Qk9oarosHzJPTbcMWa1l3tXQiAiAP\
D5NzXS1XAgOxKxyCv1worFkBxMfYaIPM/4KbnD0Muw==";

const TEST_KEY_DER_B64: &str = "\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgOSAQrBeLILfvXL0l\
0lHbQ6129vA3S6IGD+keKhr+S7WhRANCAARTdevyoqvjk/QNqj6V1NqqWLdQTYch\
GCSVfP31rQTGJ8eSHvVKCSSxs+3TsER3wkerXfAWr4vCVqSy7c2LIM/a";

fn spawn_s3_get_stub(
    pieces: Vec<Vec<u8>>,
) -> (
    std::net::SocketAddr,
    Arc<Mutex<Vec<u32>>>,
    Arc<std::sync::atomic::AtomicBool>,
) {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use std::io::{BufRead, BufReader, Write};
    use std::sync::atomic::{AtomicBool, Ordering};

    let cert = CertificateDer::from(STANDARD.decode(TEST_CERT_DER_B64).unwrap());
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        STANDARD.decode(TEST_KEY_DER_B64).unwrap(),
    ));
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap(),
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fetches = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let server_fetches = Arc::clone(&fetches);
    let server_stop = Arc::clone(&stop);
    let pieces = Arc::new(pieces);
    std::thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        while !server_stop.load(Ordering::Relaxed) {
            let Ok((stream, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            };
            stream.set_nonblocking(false).unwrap();
            let tls = Arc::clone(&tls);
            let fetches = Arc::clone(&server_fetches);
            let pieces = Arc::clone(&pieces);
            std::thread::spawn(move || {
                let conn = rustls::ServerConnection::new(tls).unwrap();
                let mut reader = BufReader::new(rustls::StreamOwned::new(conn, stream));
                loop {
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
                        break;
                    }
                    let path = req_line.split_whitespace().nth(1).unwrap_or("");
                    let mut range = None;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0
                            || line == "\r\n"
                            || line == "\n"
                        {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':')
                            && k.eq_ignore_ascii_case("range")
                        {
                            range = Some(v.trim().to_owned());
                        }
                    }
                    let index: u32 = path
                        .rsplit('/')
                        .next()
                        .and_then(|s| s.parse().ok())
                        .expect("piece index in S3 GET path");
                    let body = &pieces[index as usize];
                    let (start, end) = range
                        .as_deref()
                        .and_then(|r| r.strip_prefix("bytes="))
                        .and_then(|r| r.split_once('-'))
                        .map(|(a, b)| (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()))
                        .unwrap();
                    fetches.lock().unwrap().push(index);
                    let slice = &body[start..=end];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nETag: \"piece-{index}\"\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\n\r\n",
                        body.len(),
                        slice.len()
                    );
                    let stream = reader.get_mut();
                    if stream.write_all(header.as_bytes()).is_err()
                        || stream.write_all(slice).is_err()
                        || stream.flush().is_err()
                    {
                        break;
                    }
                }
            });
        }
    });
    (addr, fetches, stop)
}

#[tokio::test]
async fn remote_read_cache_displaces_abandoned_active_working_set() {
    use spill::engine::storage::{object::ReadGuard, remote::RemoteBinding};
    const CHUNK: usize = 512 * 1024;
    const BLOCK: u32 = 16 * 1024;
    tokio::time::timeout(Duration::from_secs(20), async {
        let pieces: Vec<Vec<u8>> = (0..4u8).map(|i| vec![b'a' + i; CHUNK]).collect();
        let (s3_addr, fetches, stop_s3) = spawn_s3_get_stub(pieces.clone());
        let endpoint: url::Url = format!("https://{s3_addr}/").parse().unwrap();
        // 1 MiB cache = 2 chunks; active cap = 768 KiB (1 active chunk), stale window = 4 inserts.
        let storage = ObjectStorage::new(
            endpoint.clone(),
            "us-east-1".into(),
            "test-bucket".into(),
            true,
            Credentials::new("ak", "sk", None),
            Some(TEST_CERT_PEM.as_bytes().to_vec()),
            GuardMode::StableEtag,
        )
        .unwrap()
        .with_read_cache_bytes(2 * CHUNK)
        .unwrap();
        let mut raw_meta = format!(
            "d4:infod6:lengthi{}e4:name5:cache12:piece lengthi{CHUNK}e6:pieces80:",
            CHUNK * 4
        )
        .into_bytes();
        for piece in &pieces {
            raw_meta.extend_from_slice(&Sha1::digest(piece));
        }
        raw_meta.extend_from_slice(b"ee");
        let meta = parse_owned(&raw_meta).unwrap();
        let hash_hex = meta.info_hash().v1().unwrap().to_string();
        let wire_key = meta.info_hash().wire_key();
        let header = RemoteHeader {
            binding: RemoteBinding {
                layout_version: 1,
                endpoint: endpoint.to_string(),
                bucket: "test-bucket".into(),
                prefix: "cache".into(),
                info_hash: hash_hex,
                guard_mode: GuardMode::StableEtag,
            },
            verified: vec![0xf0],
        };
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: false,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Remote(RemoteDestination {
                storage,
                prefix: "cache".into(),
                completed_announces: Vec::new(),
                persistence: RemotePersistence {
                    commit: Some(Arc::new(|_, _, _| Ok(()))),
                    load: Some(Arc::new(move || Ok(Some(header.clone())))),
                    piece: Some(Arc::new(|index| {
                        Ok(Some(RemotePiece {
                            guard: ReadGuard::Etag(format!("\"piece-{index}\"")),
                            temporary_root: None,
                        }))
                    })),
                },
            }),
        );
        options.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let handle = session.admit(options).unwrap();
        handle.wait_complete().await.unwrap();

        let mut peer = TcpStream::connect(session.local_addr()).await.unwrap();
        raw::initiate(&mut peer, wire_key, 21, false).await;
        assert_eq!(raw::next(&mut peer, 5).await, [5, 0xf0]);
        raw::send(&mut peer, 2, &[]).await;
        raw::next(&mut peer, 1).await;

        async fn fetch_block(peer: &mut TcpStream, piece: u32, block: u32) {
            raw::send(peer, 6, &raw::request(piece, block * BLOCK, BLOCK)).await;
            let frame = raw::next(peer, 7).await;
            assert_eq!(frame.len(), BLOCK as usize + 9);
            assert_eq!(frame[9], b'a' + piece as u8);
        }

        // 1. Old working set: piece 0 reads two blocks (Active), then is abandoned.
        fetch_block(&mut peer, 0, 0).await;
        fetch_block(&mut peer, 0, 1).await;
        assert_eq!(*fetches.lock().unwrap(), vec![0]);

        // 2. New working set: piece 1 reads two blocks (Active), demoting piece 0 to Probation.
        fetch_block(&mut peer, 1, 0).await;
        fetch_block(&mut peer, 1, 1).await;
        assert_eq!(*fetches.lock().unwrap(), vec![0, 1]);

        // 3. Single-hit probe on piece 2 evicts Probation (old piece 0), keeping Active piece 1.
        fetch_block(&mut peer, 2, 0).await;
        assert_eq!(*fetches.lock().unwrap(), vec![0, 1, 2]);
        fetch_block(&mut peer, 1, 2).await;
        assert_eq!(
            *fetches.lock().unwrap(),
            vec![0, 1, 2],
            "active piece 1 must survive a single-hit probation probe"
        );

        // 4. Re-reading abandoned piece 0 misses, proving the new working set displaced it.
        fetch_block(&mut peer, 0, 0).await;
        assert_eq!(
            *fetches.lock().unwrap(),
            vec![0, 1, 2, 0],
            "abandoned active piece 0 must be displaced by the new working set"
        );

        // 5. Aging: four more single-hit insertions age out idle piece 1 even without a new Active chunk.
        for piece in [3, 0, 3, 2] {
            fetch_block(&mut peer, piece, 0).await;
        }
        let before_recheck = fetches.lock().unwrap().len();
        fetch_block(&mut peer, 1, 3).await;
        assert_eq!(
            fetches.lock().unwrap().len(),
            before_recheck + 1,
            "stale active piece 1 must age out after two cache turnovers"
        );

        drop(peer);
        session.shutdown().await.unwrap();
        stop_s3.store(true, std::sync::atomic::Ordering::Relaxed);
    })
    .await
    .expect("remote read cache active cap and aging");
}

#[tokio::test]
async fn remote_read_cache_sequential_reader_evicts_aged_abandoned_chunks() {
    use spill::engine::storage::{object::ReadGuard, remote::RemoteBinding};
    const CHUNK: usize = 512 * 1024;
    const BLOCK: u32 = 16 * 1024;
    const BLOCKS_PER_CHUNK: u32 = CHUNK as u32 / BLOCK;
    const PIECES: usize = 8;
    tokio::time::timeout(Duration::from_secs(20), async {
        let pieces: Vec<Vec<u8>> = (0..PIECES as u8).map(|i| vec![b'a' + i; CHUNK]).collect();
        let (s3_addr, fetches, stop_s3) = spawn_s3_get_stub(pieces.clone());
        let endpoint: url::Url = format!("https://{s3_addr}/").parse().unwrap();
        // 3-chunk (1.5 MiB) cache: active cap = 2 chunks, stale window = 6 inserts.
        // One abandoned Active chunk plus one sequential chunk never trips active_cap,
        // so only Stale aging ahead of Completed can reclaim the abandoned slot.
        let storage = ObjectStorage::new(
            endpoint.clone(),
            "us-east-1".into(),
            "test-bucket".into(),
            true,
            Credentials::new("ak", "sk", None),
            Some(TEST_CERT_PEM.as_bytes().to_vec()),
            GuardMode::StableEtag,
        )
        .unwrap()
        .with_read_cache_bytes(3 * CHUNK)
        .unwrap();
        let mut raw_meta = format!(
            "d4:infod6:lengthi{}e4:name3:seq12:piece lengthi{CHUNK}e6:pieces{}:",
            CHUNK * PIECES,
            PIECES * 20
        )
        .into_bytes();
        for piece in &pieces {
            raw_meta.extend_from_slice(&Sha1::digest(piece));
        }
        raw_meta.extend_from_slice(b"ee");
        let meta = parse_owned(&raw_meta).unwrap();
        let hash_hex = meta.info_hash().v1().unwrap().to_string();
        let wire_key = meta.info_hash().wire_key();
        let header = RemoteHeader {
            binding: RemoteBinding {
                layout_version: 1,
                endpoint: endpoint.to_string(),
                bucket: "test-bucket".into(),
                prefix: "seq".into(),
                info_hash: hash_hex,
                guard_mode: GuardMode::StableEtag,
            },
            verified: vec![0xff],
        };
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: false,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Remote(RemoteDestination {
                storage,
                prefix: "seq".into(),
                completed_announces: Vec::new(),
                persistence: RemotePersistence {
                    commit: Some(Arc::new(|_, _, _| Ok(()))),
                    load: Some(Arc::new(move || Ok(Some(header.clone())))),
                    piece: Some(Arc::new(|index| {
                        Ok(Some(RemotePiece {
                            guard: ReadGuard::Etag(format!("\"piece-{index}\"")),
                            temporary_root: None,
                        }))
                    })),
                },
            }),
        );
        options.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let handle = session.admit(options).unwrap();
        handle.wait_complete().await.unwrap();

        let mut peer = TcpStream::connect(session.local_addr()).await.unwrap();
        raw::initiate(&mut peer, wire_key, 22, false).await;
        assert_eq!(raw::next(&mut peer, 5).await, [5, 0xff]);
        raw::send(&mut peer, 2, &[]).await;
        raw::next(&mut peer, 1).await;

        async fn fetch_block(peer: &mut TcpStream, piece: u32, block: u32) {
            raw::send(peer, 6, &raw::request(piece, block * BLOCK, BLOCK)).await;
            let frame = raw::next(peer, 7).await;
            assert_eq!(frame.len(), BLOCK as usize + 9);
            assert_eq!(frame[9], b'a' + piece as u8);
        }

        // 1. Abandon piece 0 after two blocks (Active, 1 of 2 allowed active slots).
        fetch_block(&mut peer, 0, 0).await;
        fetch_block(&mut peer, 0, 1).await;
        assert_eq!(*fetches.lock().unwrap(), vec![0]);

        // 2. Sequential reader completes pieces 1..=7 (32 blocks each, 7 inserts > stale_window=6).
        // When piece 6/7 arrives, piece 0 ages to Stale and evicts ahead of recent Completed pieces.
        for piece in 1..PIECES as u32 {
            for block in 0..BLOCKS_PER_CHUNK {
                fetch_block(&mut peer, piece, block).await;
            }
        }
        assert_eq!(
            *fetches.lock().unwrap(),
            (0..PIECES as u32).collect::<Vec<_>>()
        );

        // 3. The sequential reader's last 3 completed pieces (5, 6, 7) fill the 3-chunk cache,
        // proving aged-out piece 0 was evicted ahead of Completed pieces.
        for piece in [5, 6, 7] {
            fetch_block(&mut peer, piece, 0).await;
        }
        assert_eq!(
            fetches.lock().unwrap().len(),
            PIECES,
            "recent completed chunks must stay cached ahead of aged-out piece 0"
        );
        fetch_block(&mut peer, 0, 2).await;
        assert_eq!(
            fetches.lock().unwrap().len(),
            PIECES + 1,
            "abandoned active piece 0 must be evicted under sequential reads"
        );

        drop(peer);
        session.shutdown().await.unwrap();
        stop_s3.store(true, std::sync::atomic::Ordering::Relaxed);
    })
    .await
    .expect("sequential reader evicts aged-out abandoned active chunks");
}
