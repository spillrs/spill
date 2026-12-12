use super::transport::{utp_tracker, wait_transport};
use crate::common::{Daemon, DaemonConfig, WebSeed, metainfo};
use crate::payload::{Temp, seed_metainfo};
use serde_json::json;
use sha1::Digest;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[tokio::test]
async fn discovery_accepts_new_contacts_after_4096_known_addresses() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = Temp::new();
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = tokio::net::UdpSocket::bind(peer.local_addr().unwrap())
        .await
        .unwrap();
    let (url, tracker_task) = utp_tracker(peer.local_addr().unwrap()).await;
    let frame = |id: u8, payload: &[u8]| {
        let mut bytes = ((payload.len() + 2) as u32).to_be_bytes().to_vec();
        bytes.extend_from_slice(&[20, id]);
        bytes.extend_from_slice(payload);
        bytes
    };
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            utp: Some(true),
            peers: Some(33),
            write_queue_bytes: None,
            active_downloads: 4,
            active_seeds: 16,
            pex: true,
            web_seeds: false,
            trackers: true,
            ..Default::default()
        },
    )
    .await;
    let id = daemon
        .add(&seed_metainfo("x", b"abc", Some(&url)), None)
        .await;
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(6), peer.accept())
        .await
        .unwrap()
        .unwrap();
    let mut hello = [0; 68];
    socket.read_exact(&mut hello).await.unwrap();
    let (mut handshake, _) = spill::protocol::peer::Handshake::decode(&hello).unwrap();
    handshake.peer_id = [46; 20];
    socket.write_all(&handshake.encode()).await.unwrap();
    wait_transport(&daemon, &id, "tcp").await;
    socket
        .write_all(&frame(0, b"d1:md6:ut_pexi2eee"))
        .await
        .unwrap();
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut sources = Vec::new();
    // Fill all peer slots before introducing hints, so none are dialed away.
    for i in 0..32 {
        let mut source = tokio::net::TcpStream::connect(&address).await.unwrap();
        handshake.peer_id = [50 + i; 20];
        source.write_all(&handshake.encode()).await.unwrap();
        source.read_exact(&mut hello).await.unwrap();
        source
            .write_all(&frame(0, b"d1:md6:ut_pexi2eee"))
            .await
            .unwrap();
        sources.push(source);
    }
    for (i, source) in sources.iter_mut().enumerate() {
        let count = if i == 31 { 127 } else { 128 };
        let mut peers = Vec::new();
        for n in 0..count {
            peers.extend_from_slice(&[127, 0, 0, 1]);
            peers.extend_from_slice(&(1024 + i as u16 * 128 + n).to_be_bytes());
        }
        let mut payload = format!("d5:added{}:", peers.len()).into_bytes();
        payload.extend_from_slice(&peers);
        payload.push(b'e');
        source.write_all(&frame(2, &payload)).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            if row["transfer"]["pending_contacts"] == 4095 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("initial bounded contact queue");
    socket
        .write_all(&frame(2, b"d5:added6:\x7f\x00\x00\x01\x30\x39e"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            if row["transfer"]["pending_contacts"] == 4096 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a retired uTP failure must not exclude a fresh tracker contact");
    daemon.stop().await;
    tracker_task.abort();
    drop(silent);
}

#[tokio::test]
async fn session_network_policy_controls_trackers_and_web_seeds() {
    use std::sync::{Arc, atomic::AtomicUsize};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    for allow_local_network in [false, true] {
        let root = Temp::new();
        let source = WebSeed::new().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let announce = format!(
            "http://localhost:{}/announce",
            listener.local_addr().unwrap().port()
        );
        let hits = Arc::new(AtomicUsize::new(0));
        let tracker_hits = hits.clone();
        let tracker = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                loop {
                    let mut line = String::new();
                    socket.read_line(&mut line).await.unwrap();
                    if line == "\r\n" {
                        break;
                    }
                }
                tracker_hits.fetch_add(1, Ordering::Relaxed);
                let body = b"d8:intervali30e5:peers0:e";
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                socket.write_all(body).await.unwrap();
            }
        });
        let mut bytes = format!("d8:announce{}:{}8:url-list{}:{}4:infod6:lengthi3e4:name1:x12:piece lengthi4e6:pieces20:", announce.len(), announce, source.url.len(), source.url).into_bytes();
        bytes.extend_from_slice(&sha1::Sha1::digest(b"abc"));
        bytes.extend_from_slice(b"ee");
        let mut daemon = Daemon::start(
            &root.0,
            DaemonConfig {
                trackers: true,
                allow_local_network,
                ..Default::default()
            },
        )
        .await;
        let id = daemon.add(&bytes, None).await;
        if allow_local_network {
            daemon.state(&id, "seeding").await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while hits.load(Ordering::Relaxed) == 0 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(source.hits.load(Ordering::Relaxed), 1);
        } else {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let row = daemon.call(json!({"op":"get","id":id})).await;
                    if row["transfer"]["trackers"][0]["state"] == "Error" {
                        assert_eq!(row["verified_bytes"], 0);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(hits.load(Ordering::Relaxed), 0);
            assert_eq!(source.hits.load(Ordering::Relaxed), 0);
        }
        daemon.stop().await;
        tracker.abort();
    }
}

#[tokio::test]
async fn magnet_resolves_metadata_then_downloads_and_seeds() {
    use spill::engine::{
        session::{Limits, NetworkOptions, Session},
        torrent::{Destination, TorrentOptions, TorrentSource},
    };
    use spill::protocol::{compact::PeersV4, tracker::udp};
    use tokio::net::UdpSocket;
    let meta = spill::engine::parse_owned(&metainfo(None)).unwrap();
    let hash = meta.info_hash().v1().unwrap();
    let seed = Session::bind(
        NetworkOptions {
            listen: "127.0.0.1:0".parse().unwrap(),
            allow_local_network: true,
            ..Default::default()
        },
        Limits::default(),
    )
    .await
    .unwrap();
    let seed_root = Temp::new();
    std::fs::write(seed_root.0.join("x"), b"abc").unwrap();
    seed.admit(TorrentOptions::new(
        TorrentSource::Metainfo(meta),
        Destination::Open(seed_root.0.clone()),
    ))
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !seed
            .torrent(spill::protocol::identity::TorrentIdentity::V1(hash))
            .unwrap()
            .snapshot()
            .progress
            .ready
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let address = seed.local_addr();
    let peer = match address {
        std::net::SocketAddr::V4(a) => a,
        _ => unreachable!(),
    };
    let mut contacts = peer.ip().octets().to_vec();
    contacts.extend_from_slice(&peer.port().to_be_bytes());
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let tracker = socket.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let codec = udp::Limits {
            max_packet_len: 65507,
            max_peers: 200,
        };
        let mut bytes = [0; 4096];
        loop {
            let (len, source) = socket.recv_from(&mut bytes).await.unwrap();
            let request = udp::Request::decode(&bytes[..len], codec).unwrap();
            let kind = match request.kind {
                udp::RequestKind::Connect { .. } => udp::ResponseKind::Connect {
                    connection_id: 17,
                    extensions: &[],
                },
                udp::RequestKind::Announce { .. } => udp::ResponseKind::Announce {
                    interval: 30,
                    seeders: 1,
                    leechers: 0,
                    peers: udp::Peers::V4(PeersV4::parse(&contacts, 1).unwrap()),
                },
                _ => panic!(),
            };
            let reply = udp::Response {
                transaction_id: request.transaction_id,
                kind,
            }
            .encode(codec)
            .unwrap();
            socket.send_to(&reply, source).await.unwrap();
        }
    });
    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let magnet = format!("magnet:?xt=urn:btih:{hash}&tr=udp://{tracker}/announce");
    let id = daemon
        .call(json!({"op":"add","metainfo":null,"magnet":magnet,"output_dir":null}))
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    daemon
        .call(json!({"op":"set","id":id,"values":{"trackers":true}}))
        .await;
    daemon.state(&id, "seeding").await;
    assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), b"abc");
    daemon.stop().await;
    seed.shutdown().await.unwrap();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn tracker_tiers_override_persists_reannounces_and_resets() {
    use base64::Engine;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    async fn serve_http(
        listener: TcpListener,
        label: &'static str,
        events: tokio::sync::mpsc::UnboundedSender<(&'static str, String)>,
    ) {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            let query = line
                .split_whitespace()
                .nth(1)
                .unwrap()
                .split_once('?')
                .unwrap()
                .1;
            let event = query
                .split('&')
                .find_map(|pair| pair.strip_prefix("event="))
                .unwrap_or("none")
                .to_owned();
            loop {
                line.clear();
                if socket.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                    break;
                }
            }
            let _ = events.send((label, event));
            let body = b"d8:intervali600e5:peers0:e";
            let mut socket = socket.into_inner();
            let _ = socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
            let _ = socket.write_all(body).await;
        }
    }

    let tracker_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tracker_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tracker_gone = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = tracker_a.local_addr().unwrap();
    let url_a = format!("http://{addr_a}/announce");
    let url_long = format!(
        "http://{addr_a}/announce?pad={}",
        "a".repeat(2084 - format!("http://{addr_a}/announce?pad=").len())
    );
    assert_eq!(url_long.len(), 2084);
    let url_b = format!("http://{}/announce", tracker_b.local_addr().unwrap());
    let url_gone = format!("http://{}/announce", tracker_gone.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let task_a = tokio::spawn(serve_http(tracker_a, "a", tx.clone()));
    let task_b = tokio::spawn(serve_http(tracker_b, "b", tx));
    let task_gone = tokio::spawn(async move {
        loop {
            let (mut socket, _) = tracker_gone.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut buf).await;
            let _ = socket
                .write_all(b"HTTP/1.1 410 Gone\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await;
        }
    });

    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let info = [
        b"d6:lengthi3e4:name1:x12:piece lengthi3e6:pieces20:".as_slice(),
        &sha1::Sha1::digest(b"abc"),
        b"e",
    ]
    .concat();
    let unsupported = "wss://unsupported.example/announce";
    let bstr = |s: &str| format!("{}:{s}", s.len());
    let announce_list = format!(
        "ll{}el{}el{}ee",
        bstr(&url_a),
        bstr(&url_long),
        bstr(unsupported)
    );
    let torrent = [
        b"d13:announce-list".as_slice(),
        announce_list.as_bytes(),
        b"4:info",
        &info,
        b"e",
    ]
    .concat();
    let b64 = base64::engine::general_purpose::STANDARD.encode(&torrent);

    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon
        .call(json!({"op":"add","metainfo":b64,"paused":true,"settings":{"trackers":true}}))
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Paused torrent reports effective metainfo tracker tiers using the announcer's URL rules
    // (keeping valid >2048-byte source URLs, dropping unsupported schemes like wss://).
    let paused = daemon.call(json!({"op":"get","id":id})).await;
    assert_eq!(paused["tracker_tiers"], json!([[url_a], [url_long]]));
    assert!(paused["settings"]["tracker_tiers"].is_null());

    // Invalid URLs, empty tiers, and >2048-byte override URLs are rejected at the boundary.
    let bad_scheme = daemon
        .raw(json!({"op":"set","id":id,"values":{"tracker_tiers":[["ftp://bad/announce"]]}}))
        .await;
    assert_ne!(bad_scheme["code"], 0);
    let empty_tier = daemon
        .raw(json!({"op":"set","id":id,"values":{"tracker_tiers":[[]]}}))
        .await;
    assert_ne!(empty_tier["code"], 0);
    let overlong_override = daemon
        .raw(json!({"op":"set","id":id,"values":{"tracker_tiers":[[url_long]]}}))
        .await;
    assert_ne!(overlong_override["code"], 0);

    // Override with duplicate URLs in flat shorthand + announce_all_tiers; get deduplicates like the announcer.
    let updated = daemon
        .call(json!({"op":"set","id":id,"values":{"tracker_tiers":[url_a, url_a, url_b],"announce_all_tiers":true}}))
        .await;
    assert_eq!(updated["tracker_tiers"], json!([[url_a], [url_a], [url_b]]));
    let view = daemon.call(json!({"op":"get","id":id})).await;
    assert_eq!(view["tracker_tiers"], json!([[url_a], [url_b]]));
    daemon.call(json!({"op":"resume","id":id})).await;
    daemon.state(&id, "seeding").await;
    let mut started = vec![
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    ];
    started.sort();
    assert_eq!(started, [("a", "started".into()), ("b", "started".into())]);

    // Restart the daemon and verify the tracker override persists and re-announces to both tiers.
    daemon.stop().await;
    while rx.try_recv().is_ok() {}
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    daemon.state(&id, "seeding").await;
    let restarted = daemon.call(json!({"op":"get","id":id})).await;
    assert_eq!(restarted["tracker_tiers"], json!([[url_a], [url_b]]));
    assert_eq!(
        restarted["settings"]["tracker_tiers"],
        json!([[url_a], [url_a], [url_b]])
    );
    let mut restarted_events = vec![
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    ];
    restarted_events.sort();
    assert_eq!(
        restarted_events,
        [("a", "started".into()), ("b", "started".into())]
    );

    // With announce_all_tiers, a permanently failing (HTTP 410) tier does not set tracker_error
    // while another tier succeeds, but when every tier in the swarm fails, tracker_error is set.
    daemon
        .call(json!({"op":"set","id":id,"values":{"tracker_tiers":[url_a, url_gone],"announce_all_tiers":true}}))
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            let trackers = row["transfer"]["trackers"].as_array();
            if let Some(trackers) = trackers
                && trackers
                    .iter()
                    .any(|t| t["url"] == url_a && t["state"] == "Success")
                && trackers
                    .iter()
                    .any(|t| t["url"] == url_gone && t["state"] == "Error")
            {
                assert!(row["tracker_error"].is_null());
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    daemon
        .call(json!({"op":"set","id":id,"values":{"tracker_tiers":[url_gone],"announce_all_tiers":true}}))
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            let trackers = row["transfer"]["trackers"].as_array();
            if let Some(trackers) = trackers
                && trackers.len() == 1
                && trackers[0]["url"] == url_gone
                && trackers[0]["state"] == "Error"
            {
                assert!(
                    row["tracker_error"].as_str().is_some(),
                    "expected tracker_error when all tiers fail: {row}"
                );
                assert_eq!(trackers[0]["active"], true);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();

    // Resetting tracker_tiers to null restores the original metainfo tiers (including url_long).
    while rx.try_recv().is_ok() {}
    daemon
        .call(json!({"op":"set","id":id,"values":{"tracker_tiers":null}}))
        .await;
    let reset = daemon.call(json!({"op":"get","id":id})).await;
    assert_eq!(reset["tracker_tiers"], json!([[url_a], [url_long]]));
    assert!(reset["settings"]["tracker_tiers"].is_null());
    let mut restarted_a = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline && restarted_a < 2 {
        if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await
            && ev == ("a", "started".into())
        {
            restarted_a += 1;
        }
    }
    assert_eq!(restarted_a, 2);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), rx.recv())
            .await
            .is_err()
    );

    daemon.stop().await;
    task_a.abort();
    task_b.abort();
    task_gone.abort();
}

#[tokio::test]
async fn live_tracker_tiers_update_preserves_peers_and_existing_trackers() {
    use base64::Engine;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    async fn serve_http(
        listener: TcpListener,
        label: &'static str,
        events: tokio::sync::mpsc::UnboundedSender<(&'static str, String)>,
    ) {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            let query = line
                .split_whitespace()
                .nth(1)
                .unwrap()
                .split_once('?')
                .unwrap()
                .1;
            let event = query
                .split('&')
                .find_map(|pair| pair.strip_prefix("event="))
                .unwrap_or("none")
                .to_owned();
            loop {
                line.clear();
                if socket.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                    break;
                }
            }
            let _ = events.send((label, event));
            let body = b"d8:intervali600e5:peers0:e";
            let mut socket = socket.into_inner();
            let _ = socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
            let _ = socket.write_all(body).await;
        }
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        let tracker_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url_a = format!("http://{}/announce", tracker_a.local_addr().unwrap());
        let url_b = format!("http://{}/announce", tracker_b.local_addr().unwrap());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let task_a = tokio::spawn(serve_http(tracker_a, "a", tx.clone()));
        let task_b = tokio::spawn(serve_http(tracker_b, "b", tx));

        let root = Temp::new();
        std::fs::create_dir_all(root.0.join("downloads")).unwrap();
        std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
        let torrent = crate::payload::seed_metainfo("x", b"abc", Some(&url_a));
        let meta = spill::engine::parse_owned(&torrent).unwrap();
        let b64 = base64::engine::general_purpose::STANDARD.encode(&torrent);

        let mut daemon = Daemon::start(
            &root.0,
            DaemonConfig {
                web_seeds: false,
                utp: Some(false),
                ..Default::default()
            },
        )
        .await;
        let id = daemon
            .call(json!({
                "op": "add",
                "metainfo": b64,
                "settings": {"trackers": true, "announce_all_tiers": true}
            }))
            .await["id"]
            .as_str()
            .unwrap()
            .to_owned();
        daemon.state(&id, "seeding").await;
        assert_eq!(rx.recv().await.unwrap(), ("a", "started".into()));

        // Connect an active peer that must survive all live tracker_tiers edits.
        let address = daemon.call(json!({"op": "health"})).await["listen"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut peer = tokio::net::TcpStream::connect(address).await.unwrap();
        crate::v2_peer::initiate(&mut peer, meta.info_hash().wire_key(), 91, false).await;

        // 1) Append tracker B: B announces started, A is NOT re-announced.
        daemon
            .call(json!({"op": "set", "id": id, "values": {"tracker_tiers": [url_a, url_b]}}))
            .await;
        assert_eq!(rx.recv().await.unwrap(), ("b", "started".into()));
        assert!(
            tokio::time::timeout(Duration::from_millis(150), rx.recv())
                .await
                .is_err(),
            "existing tracker a should not be re-announced"
        );

        // 2) Remove tracker B: B receives stopped, A stays untouched.
        daemon
            .call(json!({"op": "set", "id": id, "values": {"tracker_tiers": [url_a]}}))
            .await;
        assert_eq!(rx.recv().await.unwrap(), ("b", "stopped".into()));
        assert!(
            tokio::time::timeout(Duration::from_millis(150), rx.recv())
                .await
                .is_err()
        );

        // 3) Clear all trackers: A receives stopped.
        daemon
            .call(json!({"op": "set", "id": id, "values": {"tracker_tiers": []}}))
            .await;
        assert_eq!(rx.recv().await.unwrap(), ("a", "stopped".into()));

        // 4) Add tracker B from an empty tracker list: B announces started immediately.
        daemon
            .call(json!({"op": "set", "id": id, "values": {"tracker_tiers": [url_b]}}))
            .await;
        assert_eq!(rx.recv().await.unwrap(), ("b", "started".into()));

        // Peer stayed connected across all four live tracker updates.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), async {
                loop {
                    crate::v2_peer::read_frame(&mut peer)
                        .await
                        .expect("live tracker_tiers update disconnected peer");
                }
            })
            .await
            .is_err()
        );

        drop(peer);
        daemon.stop().await;
        task_a.abort();
        task_b.abort();
    })
    .await
    .expect("live tracker_tiers updates without restart");
}

#[tokio::test]
async fn engine_handle_set_tracker_tiers_adds_live_and_validates() {
    use spill::engine::{
        Destination, Limits, NetworkOptions, RunPolicy, Session, TorrentOptions, TorrentSource,
    };
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    let tracker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", tracker.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        loop {
            let (socket, _) = tracker.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            let _ = tx.send(line.clone());
            loop {
                line.clear();
                if socket.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                    break;
                }
            }
            let body = b"d8:intervali600e5:peers0:e";
            let mut socket = socket.into_inner();
            let _ = socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
            let _ = socket.write_all(body).await;
        }
    });

    let root = Temp::new();
    std::fs::write(root.0.join("x"), b"abc").unwrap();
    let torrent = crate::payload::seed_metainfo("x", b"abc", None);
    let meta = spill::engine::parse_owned(&torrent).unwrap();
    let session = Session::bind(
        NetworkOptions {
            allow_local_network: true,
            ..Default::default()
        },
        Limits::default(),
    )
    .await
    .unwrap();
    let mut options = TorrentOptions::new(
        TorrentSource::Metainfo(meta),
        Destination::Adopt(root.0.clone()),
    );
    options.run = RunPolicy::Persistent;
    options.settings.trackers = true;
    let handle = session.admit(options).unwrap();
    handle.wait_complete().await.unwrap();

    // Invalid URLs must be rejected immediately.
    let err = handle
        .set_tracker_tiers(Some(vec![vec!["ftp://bad/announce".into()]]))
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

    // Adding a tracker to a trackerless torrent starts announcing live.
    handle.set_tracker_tiers(Some(vec![vec![url]])).unwrap();
    let req = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(req.contains("event=started"), "unexpected announce: {req}");

    handle.stop().await.unwrap();
    let err = handle.set_tracker_tiers(None).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotConnected);
    session.shutdown().await.unwrap();
    server.abort();
}
