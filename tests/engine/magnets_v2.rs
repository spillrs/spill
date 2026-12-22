use crate::{metadata_peer, payload::Temp};
use spill::{
    engine::{
        profile::Profile,
        session::{InspectOptions, Limits, NetworkOptions, PeerEncryption, Session},
        settings::TorrentSettings,
        torrent::{Destination, TorrentOptions, TorrentSource},
    },
    protocol::{identity::TorrentIdentity, magnet::Magnet, metainfo::OwnedMetainfo},
};
use std::time::Duration;
use tokio::net::TcpListener;

const V2: &[u8] = include_bytes!("../protocol/fixtures/v2.torrent");
const HYBRID: &[u8] = include_bytes!("../protocol/fixtures/libtorrent-hybrid.torrent");

async fn session() -> Session {
    session_with_limits(Limits::default()).await
}

async fn session_with_limits(limits: Limits) -> Session {
    Session::bind(
        NetworkOptions {
            listen: "127.0.0.1:0".parse().unwrap(),
            allow_local_network: true,
            utp: false,
            peer_encryption: PeerEncryption::Allowed,
            ..Default::default()
        },
        limits,
    )
    .await
    .unwrap()
}
fn settings() -> TorrentSettings {
    TorrentSettings {
        dht: false,
        pex: false,
        web_seeds: false,
        ..Default::default()
    }
}
fn magnet(meta: &OwnedMetainfo, topic: &str, tracker: &str) -> Magnet {
    let mut topics = Vec::new();
    if topic != "v2" {
        topics.push(format!("xt=urn:btih:{}", meta.info_hash().v1().unwrap()));
    }
    if topic != "v1" {
        topics.push(format!(
            "xt=urn:btmh:1220{}",
            meta.info_hash().v2().unwrap()
        ));
    }
    Magnet::parse(
        &format!("magnet:?{}&tr={tracker}", topics.join("&")),
        Default::default(),
    )
    .unwrap()
}
async fn source(
    meta: &OwnedMetainfo,
    fault: u8,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    (
        address,
        tokio::spawn(metadata_peer::serve_full(listener, meta.clone(), fault)),
    )
}

#[tokio::test]
async fn shared_root_ranges_are_disjoint_and_reassigned_after_reject_or_timeout() {
    use crate::v2_peer as raw;
    use sha2::{Digest, Sha256};
    use spill::protocol::bencode::{self, Node, Value};
    use std::collections::BTreeMap;
    tokio::time::timeout(Duration::from_secs(60), async {
        let layer: Vec<[u8; 32]> = (0u32..1027)
            .map(|index| Sha256::digest(index.to_be_bytes()).into())
            .collect();
        let padding: [u8; 32] = Sha256::digest([0; 64]).into();
        let mut nodes = layer.clone();
        nodes.resize(nodes.len().next_power_of_two(), padding);
        while nodes.len() > 1 {
            nodes = nodes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| Sha256::digest([pair[0], pair[1]].concat()).into())
                .collect();
        }
        let root = nodes[0];
        let leaf = Node::new(Value::Dictionary(BTreeMap::from([(
            b"".as_slice(),
            Node::new(Value::Dictionary(BTreeMap::from([
                (
                    b"length".as_slice(),
                    Node::new(Value::Integer(1027 * 32768)),
                ),
                (b"pieces root".as_slice(), Node::new(Value::Bytes(&root))),
            ]))),
        )])));
        let doc = Node::new(Value::Dictionary(BTreeMap::from([
            (
                b"info".as_slice(),
                Node::new(Value::Dictionary(BTreeMap::from([
                    (
                        b"file tree".as_slice(),
                        Node::new(Value::Dictionary(BTreeMap::from([
                            (b"a".as_slice(), leaf.clone()),
                            (b"b".as_slice(), leaf),
                        ]))),
                    ),
                    (b"meta version".as_slice(), Node::new(Value::Integer(2))),
                    (b"name".as_slice(), Node::new(Value::Bytes(b"copies"))),
                    (b"piece length".as_slice(), Node::new(Value::Integer(32768))),
                ]))),
            ),
            (
                b"piece layers".as_slice(),
                Node::new(Value::Dictionary(BTreeMap::from([(
                    root.as_slice(),
                    Node::new(Value::Bytes(layer.as_flattened())),
                )]))),
            ),
        ])));
        let meta = spill::engine::parse_owned(&bencode::encode(&doc, Default::default()).unwrap())
            .unwrap();
        for reject in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            // Separate ports keep discovery from collapsing the three independent peers.
            let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let third = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (url, tracker) = metadata_peer::tracker(&[
                address,
                second.local_addr().unwrap(),
                third.local_addr().unwrap(),
            ])
            .await;
            let (requests, mut received) = tokio::sync::mpsc::unbounded_channel();
            let ready = std::sync::Arc::new(tokio::sync::Barrier::new(3));
            let mut sources = tokio::task::JoinSet::new();
            for (id, listener) in [listener, second, third].into_iter().enumerate() {
                let meta = meta.clone();
                let requests = requests.clone();
                let ready = ready.clone();
                sources.spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    raw::accept(&mut socket, meta.info_hash().wire_key(), 90 + id as u8).await;
                    ready.wait().await;
                    let hello = format!(
                        "d1:md11:ut_metadatai3ee13:metadata_sizei{}ee",
                        meta.info_bytes().len()
                    );
                    raw::send(&mut socket, 20, &[&[0], hello.as_bytes()].concat()).await;
                    let mut metadata_id = None;
                    while let Ok(frame) = raw::frame(&mut socket).await {
                        match frame.as_slice() {
                            [20, 0, payload @ ..] => {
                                let doc = bencode::decode(payload, Default::default()).unwrap();
                                let Value::Integer(id) =
                                    doc.get(b"m").unwrap().get(b"ut_metadata").unwrap().value()
                                else {
                                    unreachable!()
                                };
                                metadata_id = Some(*id as u8);
                            }
                            [20, 3, ..] => {
                                let mut reply = vec![metadata_id.unwrap()];
                                reply.extend_from_slice(
                                    format!(
                                        "d8:msg_typei1e5:piecei0e10:total_sizei{}ee",
                                        meta.info_bytes().len()
                                    )
                                    .as_bytes(),
                                );
                                reply.extend_from_slice(meta.info_bytes());
                                raw::send(&mut socket, 20, &reply).await;
                            }
                            [21, header @ ..] => {
                                let (response, wait) = tokio::sync::oneshot::channel::<(
                                    bool,
                                    Option<tokio::sync::oneshot::Sender<()>>,
                                )>();
                                requests.send((id, header.to_vec(), response)).unwrap();
                                match wait.await {
                                    Ok((true, sync)) => {
                                        raw::send(
                                            &mut socket,
                                            22,
                                            &metadata_peer::hash_reply(&meta, header),
                                        )
                                        .await;
                                        if let Some(done) = sync {
                                            // Wait for a FIFO ut_metadata reject so the late reply
                                            // is guaranteed processed before advancing the clock.
                                            let mut probe = vec![metadata_id.unwrap()];
                                            probe.extend_from_slice(b"d8:msg_typei0e5:piecei0ee");
                                            raw::send(&mut socket, 20, &probe).await;
                                            while let Ok(frame) = raw::frame(&mut socket).await {
                                                if frame.starts_with(&[20, 3]) {
                                                    let _ = done.send(());
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    Ok((false, _)) => raw::send(&mut socket, 23, header).await,
                                    Err(_) => return,
                                }
                            }
                            _ => {}
                        }
                    }
                });
            }
            let session = session().await;
            let handle = session
                .inspect(magnet(&meta, "v2", &url), Profile::default(), settings())
                .unwrap();
            let mut assigned = BTreeMap::new();
            for _ in 0..3 {
                let (peer, header, response) = received.recv().await.unwrap();
                assert_eq!(&header[..32], &root);
                let index = u32::from_be_bytes(header[36..40].try_into().unwrap());
                assert!(
                    assigned.insert(index, (peer, response)).is_none(),
                    "no duplicate in-flight ranges"
                );
            }
            assert_eq!(assigned.keys().copied().collect::<Vec<_>>(), [0, 512, 1024]);
            let (tail_peer, response) = assigned.remove(&1024).unwrap();
            response.send((true, None)).unwrap();
            while handle.snapshot().progress.hash_bytes != 3 * 32 {
                tokio::task::yield_now().await;
            }
            let (mut duplicate_peer, header, mut duplicate_reply) = received.recv().await.unwrap();
            assert_eq!(duplicate_peer, tail_peer);
            let duplicate_index = u32::from_be_bytes(header[36..40].try_into().unwrap());
            assert!(matches!(duplicate_index, 0 | 512));
            assigned.remove(&0).unwrap().1.send((true, None)).unwrap();
            while handle.snapshot().progress.hash_bytes != 515 * 32 {
                tokio::task::yield_now().await;
            }
            if duplicate_index == 0 {
                // The late reply releases its claim even though range 0 is stored.
                let (done, cleared) = tokio::sync::oneshot::channel();
                duplicate_reply.send((true, Some(done))).unwrap();
                cleared.await.unwrap();
                let (peer, header, response) = received.recv().await.unwrap();
                assert_ne!(peer, assigned.get(&512).unwrap().0);
                assert_eq!(u32::from_be_bytes(header[36..40].try_into().unwrap()), 512);
                duplicate_peer = peer;
                duplicate_reply = response;
            }
            assert!(received.try_recv().is_err(), "at most two claims per range");
            let (failed_peer, response) = assigned.remove(&512).unwrap();
            let pending_duplicate = if reject {
                response.send((false, None)).unwrap();
                let (peer, header, response) = received.recv().await.unwrap();
                assert_ne!(peer, failed_peer);
                assert_ne!(peer, duplicate_peer);
                assert_eq!(u32::from_be_bytes(header[36..40].try_into().unwrap()), 512);
                duplicate_reply.send((true, None)).unwrap();
                Some(response)
            } else {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(31)).await;
                tokio::time::resume();
                drop(response);
                drop(duplicate_reply);
                let (peer, header, response) = received.recv().await.unwrap();
                assert_ne!(peer, failed_peer);
                assert_ne!(peer, duplicate_peer);
                assert_eq!(u32::from_be_bytes(header[36..40].try_into().unwrap()), 512);
                response.send((true, None)).unwrap();
                None
            };
            let resolved = handle.wait_metadata().await.unwrap();
            drop(pending_duplicate);
            assert_eq!(resolved.info_hash(), meta.info_hash());
            assert_eq!(handle.snapshot().progress.hash_bytes, 1027 * 32);
            for index in 0..meta.layout().piece_count() {
                assert_eq!(resolved.verification(index), meta.verification(index));
            }
            assert!(handle.outcome().await.cleanup_complete);
            session.shutdown().await.unwrap();
            sources.abort_all();
            tracker.abort();
        }
    })
    .await
    .expect("disjoint authenticated ranges survive peer rejection and timeout");
}

#[tokio::test]
async fn metadata_resolution_preserves_pending_dials_and_inflight_handshakes() {
    use crate::v2_peer as raw;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UdpSocket;
    tokio::time::timeout(Duration::from_secs(15), async {
        let meta = spill::engine::parse_owned(V2).unwrap();
        let bootstrap = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let inflight = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Seed a real uTP-capable peer behind a gated UDP-only proxy so its dial stays
        // pending in `Client::tasks` across metadata resolution, then finishes over uTP.
        let seed_dir = Temp::new();
        for (name, length) in ["block", "empty", "odd", "one", "piece", "tail"]
            .into_iter()
            .zip([16384, 0, 65659, 1, 32768, 123])
        {
            std::fs::create_dir_all(seed_dir.0.join("vectors")).unwrap();
            std::fs::write(
                seed_dir.0.join("vectors").join(name),
                raw::payload(0, length),
            )
            .unwrap();
        }
        let seed = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: true,
                peer_encryption: PeerEncryption::Allowed,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut seed_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Adopt(seed_dir.0.clone()),
        );
        seed_opts.settings = settings();
        let seed_handle = seed.admit(seed_opts).unwrap();
        seed_handle.wait_complete().await.unwrap();
        let seed_addr = seed.local_addr();

        let pending_front = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let pending_back = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let pending_addr = pending_front.local_addr().unwrap();
        let (url, tracker) = metadata_peer::tracker(&[
            bootstrap.local_addr().unwrap(),
            pending_addr,
            inflight.local_addr().unwrap(),
        ])
        .await;
        let (syn_seen, syn_wait) = tokio::sync::oneshot::channel();
        let (handshake_seen, handshake_wait) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let pending_relay = tokio::spawn(async move {
            let (mut a, mut b) = ([0u8; 2048], [0u8; 2048]);
            let (n, client) = pending_front.recv_from(&mut a).await.unwrap();
            syn_seen.send(()).unwrap();
            released.await.unwrap();
            let _ = pending_back.send_to(&a[..n], seed_addr).await;
            loop {
                tokio::select! {
                    Ok((n, _)) = pending_front.recv_from(&mut a) => {
                        let _ = pending_back.send_to(&a[..n], seed_addr).await;
                    }
                    Ok((n, _)) = pending_back.recv_from(&mut b) => {
                        let _ = pending_front.send_to(&b[..n], client).await;
                    }
                }
            }
        });
        let inflight_meta = meta.clone();
        let inflight_source = tokio::spawn(async move {
            let (mut socket, _) = inflight.accept().await.unwrap();
            let mut hello = [0; 68];
            socket.read_exact(&mut hello).await.unwrap();
            assert_eq!(
                &hello[28..48],
                &inflight_meta.info_hash().v2().unwrap().wire_key()
            );
            handshake_seen.send(()).unwrap();
            hello[20..28].copy_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
            hello[48..].fill(93);
            socket.write_all(&hello).await.unwrap();
            while let Ok(frame) = raw::frame(&mut socket).await {
                if let [21, header @ ..] = frame.as_slice() {
                    raw::send(
                        &mut socket,
                        22,
                        &metadata_peer::hash_reply(&inflight_meta, header),
                    )
                    .await;
                }
            }
        });
        let bootstrap_meta = meta.clone();
        let bootstrap_source = tokio::spawn(async move {
            syn_wait.await.unwrap();
            handshake_wait.await.unwrap();
            metadata_peer::serve_full(bootstrap, bootstrap_meta, 4).await;
        });
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: true,
                peer_encryption: PeerEncryption::Allowed,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let handle = session
            .inspect(magnet(&meta, "v2", &url), Profile::default(), settings())
            .unwrap();
        while !handle.snapshot().progress.info_validated {
            tokio::task::yield_now().await;
        }
        bootstrap_source.abort();
        release.send(()).unwrap();
        let resolved = handle.wait_metadata().await.unwrap();
        assert_eq!(resolved.info_hash(), meta.info_hash());
        assert!(handle.outcome().await.cleanup_complete);
        session.shutdown().await.unwrap();
        pending_relay.abort();
        seed.shutdown().await.unwrap();
        inflight_source.abort();
        tracker.abort();
    })
    .await
    .expect("pending sockets and inflight handshakes acquire v2 layers");
}

#[tokio::test]
async fn hybrid_inspection_authenticates_piece_layers_without_payload() {
    use spill::engine::create::{self, Format, Options};
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = Temp::new();
        std::fs::write(root.0.join("a"), vec![1; 65535]).unwrap();
        std::fs::write(root.0.join("b"), vec![2; 70001]).unwrap();
        let session = session().await;
        for (topic, piece_length, hashes) in [
            ("v1", 32768, 5),
            ("dual", 32768, 5),
            ("v2", 32768, 5),
            // Both files fit in one piece each; a v1-only peer suffices.
            ("v1", 131072, 0),
        ] {
            let options = Options {
                format: Format::Hybrid,
                piece_length,
                ..Default::default()
            };
            let created = create::create(&root.0, &options, &mut |_, _| Ok(())).unwrap();
            let meta = spill::engine::parse_owned(&created.metainfo).unwrap();
            let (address, source) = source(&meta, if hashes == 0 { 7 } else { 0 }).await;
            let mut opts =
                InspectOptions::new(magnet(&meta, topic, "http://example.invalid/announce"));
            opts.settings = TorrentSettings {
                trackers: false,
                ..settings()
            };
            opts.initial_peers.push(address);
            opts.require_piece_layers = true;
            let handle = session.inspect_with(opts).unwrap();
            let resolved = handle.wait_metadata().await.unwrap();
            assert!(handle.outcome().await.cleanup_complete);
            assert!(!resolved.layers_pending(), "{topic}");
            let progress = handle.snapshot().progress;
            assert_eq!(progress.downloaded_bytes, 0);
            assert_eq!(progress.hash_total_bytes, hashes * 32);
            assert_eq!(progress.hash_bytes, progress.hash_total_bytes);
            for piece in 0..meta.layout().piece_count() {
                assert_eq!(resolved.verification(piece), meta.verification(piece));
            }
            source.abort();
        }
        session.shutdown().await.unwrap();
    })
    .await
    .expect("hybrid metadata inspection");
}

#[tokio::test]
async fn hybrid_inspection_routes_inbound_hashes_after_v1_bootstrap() {
    use crate::v2_peer as raw;
    tokio::time::timeout(Duration::from_secs(10), async {
        let meta = spill::engine::parse_owned(HYBRID).unwrap();
        let (address, source) = source(&meta, 7).await;
        let (url, tracker) = metadata_peer::tracker(&[address]).await;
        let session = session().await;
        let mut opts = InspectOptions::new(magnet(&meta, "v1", &url));
        opts.settings = settings();
        opts.require_piece_layers = true;
        let mut handle = session.inspect_with(opts).unwrap();
        while !handle.snapshot().progress.info_validated {
            assert!(handle.changed().await);
        }
        assert!(session.torrent(meta.info_hash()).is_some());
        let key = meta.info_hash().v2().unwrap().wire_key();
        for corrupt in [true, false] {
            let mut peer = tokio::net::TcpStream::connect(session.local_addr())
                .await
                .unwrap();
            raw::initiate(&mut peer, key, 91 + u8::from(corrupt), false).await;
            let request = raw::next(&mut peer, 21).await;
            let mut reply = metadata_peer::hash_reply(&meta, &request[1..]);
            if corrupt {
                reply[48] ^= 1;
            }
            raw::send(&mut peer, 22, &reply).await;
            if corrupt {
                assert!(raw::frame(&mut peer).await.is_err());
                assert!(handle.metainfo().is_none());
            }
        }
        assert!(!handle.wait_metadata().await.unwrap().layers_pending());
        assert!(handle.outcome().await.cleanup_complete);
        session.shutdown().await.unwrap();
        tracker.abort();
        source.abort();
    })
    .await
    .expect("inbound v2 peer supplies authenticated hybrid layers");
}

#[tokio::test]
async fn hybrid_inspection_without_hash_peers_releases_both_keys_on_stop_or_timeout() {
    tokio::time::timeout(Duration::from_secs(75), async {
        let meta = spill::engine::parse_owned(HYBRID).unwrap();
        let (address, source) = source(&meta, 7).await;
        let (url, tracker) = metadata_peer::tracker(&[address]).await;
        let session = session().await;
        let mut opts = InspectOptions::new(magnet(&meta, "v1", &url));
        opts.settings = settings();
        let handle = session.inspect_with(opts.clone()).unwrap();
        assert!(handle.wait_metadata().await.unwrap().layers_pending());
        assert!(handle.outcome().await.cleanup_complete);

        opts.require_piece_layers = true;
        for cancel in [true, false] {
            let mut handle = session.inspect_with(opts.clone()).unwrap();
            while !handle.snapshot().progress.info_validated {
                assert!(handle.changed().await);
            }
            assert!(handle.metainfo().is_none());
            if cancel {
                handle.stop().await.unwrap();
            } else {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(46)).await;
                tokio::time::resume();
                assert_eq!(
                    handle.wait_metadata().await.err().unwrap().kind(),
                    std::io::ErrorKind::TimedOut
                );
            }
            assert!(handle.outcome().await.cleanup_complete);
            assert!(session.torrents().is_empty());
        }
        session.shutdown().await.unwrap();
        tracker.abort();
        source.abort();
    })
    .await
    .expect("hybrid inspection cleanup");
}

#[tokio::test]
async fn hybrid_inspection_retries_direct_v2_peer_without_direct_backoff() {
    use crate::v2_peer as raw;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(5), async {
        let meta = spill::engine::parse_owned(HYBRID).unwrap();
        let v2_key = meta.info_hash().v2().unwrap().wire_key();
        let v1_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let v1_addr = v1_listener.local_addr().unwrap();
        let v2_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let v2_addr = v2_listener.local_addr().unwrap();

        let v1_parked = std::sync::Arc::new(tokio::sync::Notify::new());
        let parked = v1_parked.clone();
        let v2_meta = meta.clone();
        // Rejects v1 handshakes (triggering direct retry backoff) and serves layers on v2.
        let v2_peer = tokio::spawn(async move {
            let mut rejected = 0usize;
            while let Ok((mut socket, _)) = v2_listener.accept().await {
                let mut hello = [0; 68];
                if socket.read_exact(&mut hello).await.is_err() {
                    continue;
                }
                if hello[0] != 19 || hello[28..48] != v2_key {
                    rejected += 1;
                    drop(socket);
                    if rejected == 2 {
                        parked.notify_one();
                    }
                    continue;
                }
                hello[20..28].copy_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
                hello[48..].fill(96);
                socket.write_all(&hello).await.unwrap();
                while let Ok(frame) = raw::frame(&mut socket).await {
                    if frame.first() == Some(&21) {
                        let reply = metadata_peer::hash_reply(&v2_meta, &frame[1..]);
                        raw::send(&mut socket, 22, &reply).await;
                    }
                }
            }
        });

        let v1_meta = meta.clone();
        // Serves v1 metadata only after v2_peer has rejected v1 and entered the 30 s direct backoff.
        let v1_peer = tokio::spawn(async move {
            v1_parked.notified().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            metadata_peer::serve_full(v1_listener, v1_meta, 7).await;
        });

        let session = session().await;
        let mut opts = InspectOptions::new(magnet(&meta, "v1", "http://example.invalid/announce"));
        opts.settings = TorrentSettings {
            trackers: false,
            ..settings()
        };
        opts.initial_peers = vec![v1_addr, v2_addr];
        opts.require_piece_layers = true;

        let handle = session.inspect_with(opts).unwrap();
        let resolved = handle.wait_metadata().await.unwrap();
        assert!(!resolved.layers_pending());
        assert!(handle.outcome().await.cleanup_complete);

        session.shutdown().await.unwrap();
        v1_peer.abort();
        v2_peer.abort();
    })
    .await
    .expect("direct v2 peer must retry immediately after v1 bootstrap");
}

#[tokio::test]
async fn raw_magnets_authenticate_layers_download_and_own_learned_aliases() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for (fixture, topic) in [
            (V2, "v2"),
            (HYBRID, "v1"),
            (HYBRID, "v2"),
            (HYBRID, "dual"),
            (
                include_bytes!("../protocol/fixtures/v2-single.torrent").as_slice(),
                "v2",
            ),
            (
                include_bytes!("../protocol/fixtures/v2-leaves.torrent").as_slice(),
                "v2",
            ),
            (
                include_bytes!("../protocol/fixtures/v2-copies.torrent").as_slice(),
                "v2",
            ),
        ] {
            let meta = spill::engine::parse_owned(fixture).unwrap();
            let fault = if meta.info_hash().v1().is_some() && topic == "v1" {
                7
            } else {
                0
            };
            let (address, source) = source(&meta, fault).await;
            let (url, tracker) = metadata_peer::tracker(&[address]).await;
            let session = session().await;
            let root = Temp::new();
            let mut options = TorrentOptions::new(
                TorrentSource::Magnet(magnet(&meta, topic, &url)),
                Destination::Create(root.0.clone()),
            );
            options.settings = settings();
            let mut handle = session.admit(options).unwrap();
            let resolved = handle.wait_metadata().await.unwrap();
            assert_eq!(resolved.info_bytes(), meta.info_bytes());
            for index in 0..meta.layout().piece_count() {
                if resolved.layers_pending() {
                    assert_eq!(
                        resolved.verification(index),
                        Some(spill::protocol::metainfo::PieceVerification::V1(
                            *meta.piece_hash(index).unwrap()
                        ))
                    );
                } else {
                    assert_eq!(resolved.verification(index), meta.verification(index));
                }
            }
            handle.wait_complete().await.unwrap();
            while handle.snapshot().progress.layers_pending {
                assert!(handle.changed().await, "{:?}", handle.snapshot());
            }
            let progress = handle.snapshot().progress;
            assert!(progress.metadata_ready && progress.info_validated);
            assert!(!progress.layers_pending);
            assert_eq!(progress.hash_bytes, progress.hash_total_bytes);
            let rebuilt = handle.metainfo().unwrap();
            assert!(!rebuilt.layers_pending());
            for piece in 0..meta.layout().piece_count() {
                assert_eq!(rebuilt.verification(piece), meta.verification(piece));
            }
            assert!(
                session
                    .torrent(TorrentIdentity::V2(meta.info_hash().v2().unwrap()))
                    .is_some()
            );
            assert!(
                session
                    .inspect(magnet(&meta, "v2", &url), Profile::default(), settings())
                    .is_err()
            );
            if meta.info_hash().v1().is_some() {
                assert!(
                    session
                        .torrent(TorrentIdentity::V1(meta.info_hash().v1().unwrap()))
                        .is_some()
                );
                assert!(
                    session
                        .inspect(magnet(&meta, "v1", &url), Profile::default(), settings())
                        .is_err()
                );
            }
            handle.stop().await.unwrap();
            let recovery = handle.recovery().unwrap();
            session.shutdown().await.unwrap();
            assert!(session.torrents().is_empty());
            if topic == "v1" {
                use crate::v2_peer as raw;
                use spill::protocol::peer::hash::HashRequest;
                let restarted = self::session().await;
                let mut opts = TorrentOptions::new(
                    TorrentSource::Metainfo(rebuilt.clone()),
                    Destination::Recover {
                        root: root.0.clone(),
                        state: recovery,
                    },
                );
                opts.settings = settings();
                let recovered = restarted.admit(opts).unwrap();
                recovered.wait_complete().await.unwrap();
                let mut peer = tokio::net::TcpStream::connect(restarted.local_addr())
                    .await
                    .unwrap();
                raw::initiate(
                    &mut peer,
                    rebuilt.info_hash().v2().unwrap().wire_key(),
                    90,
                    false,
                )
                .await;
                let file = rebuilt
                    .layout()
                    .files()
                    .iter()
                    .find(|file| file.length() > u64::from(rebuilt.layout().piece_length()))
                    .unwrap();
                let base_layer = (rebuilt.layout().piece_length() / 16384).ilog2();
                let request = HashRequest {
                    pieces_root: file.pieces_root().unwrap(),
                    base_layer,
                    index: 0,
                    length: (file
                        .length()
                        .div_ceil(u64::from(rebuilt.layout().piece_length()))
                        as u32)
                        .next_power_of_two(),
                    proof_layers: file.length().div_ceil(16384).next_power_of_two().ilog2()
                        - base_layer
                        - 1,
                };
                let mut header = request.pieces_root.to_vec();
                for value in [
                    request.base_layer,
                    request.index,
                    request.length,
                    request.proof_layers,
                ] {
                    header.extend_from_slice(&value.to_be_bytes());
                }
                raw::send(&mut peer, 21, &header).await;
                let response = raw::next(&mut peer, 22).await;
                request.verify(file.length(), 512, &response[49..]).unwrap();
                restarted.shutdown().await.unwrap();
            }
            source.abort();
            tracker.abort();
        }
    })
    .await
    .expect("raw v2 and hybrid magnet downloads");
}

#[tokio::test]
async fn select_only_waits_for_metadata_and_explicit_priorities_take_precedence() {
    tokio::time::timeout(Duration::from_secs(20), async {
        for (fixture, so, explicit) in [
            (V2, "0&so=0-0", false),
            (HYBRID, "0,1-1", false),
            (V2, "0-4294967295", false),
            (V2, "4294967295", false),
            (V2, "4294967295", true),
        ] {
            let meta = spill::engine::parse_owned(fixture).unwrap();
            let (address, source) = source(&meta, 0).await;
            let (url, tracker) = metadata_peer::tracker(&[address]).await;
            let topic = meta.info_hash().v1().map_or_else(
                || format!("btmh:1220{}", meta.info_hash().v2().unwrap()),
                |hash| format!("btih:{hash}"),
            );
            let magnet = Magnet::parse(
                &format!("magnet:?xt=urn:{topic}&tr={url}&so={so}"),
                Default::default(),
            )
            .unwrap();
            let session = session().await;
            let root = Temp::new();
            let mut options = TorrentOptions::new(
                TorrentSource::Magnet(magnet),
                Destination::Create(root.0.clone()),
            );
            options.settings = settings();
            if explicit {
                options.settings.file_priorities =
                    spill::engine::selection::FileSelection::all(meta.layout())
                        .file_priorities()
                        .to_vec();
            }
            let handle = session.admit(options).unwrap();
            handle.wait_complete().await.unwrap();
            assert!(handle.metainfo().is_some());
            let progress = handle.snapshot().progress;
            if explicit || so == "0-4294967295" {
                assert!(progress.full_complete);
            } else if so == "4294967295" {
                assert_eq!(progress.wanted_bytes, 0);
            } else {
                assert_eq!(progress.wanted_bytes, meta.layout().files()[0].length());
                assert!(progress.verified_bytes < progress.total_bytes);
                let path: std::path::PathBuf = meta.layout().files()[0]
                    .path()
                    .iter()
                    .map(|p| std::str::from_utf8(p).unwrap())
                    .collect();
                assert_eq!(
                    std::fs::read(
                        root.0
                            .join(std::str::from_utf8(meta.name()).unwrap())
                            .join(path)
                    )
                    .unwrap(),
                    crate::v2_peer::payload(0, progress.wanted_bytes as usize)
                );
            }
            handle.stop().await.unwrap();
            session.shutdown().await.unwrap();
            source.abort();
            tracker.abort();
        }
    })
    .await
    .expect("bounded magnet selection after metadata acquisition");
}

#[tokio::test]
async fn magnet_tracker_tiers_skip_failed_tracker_on_later_announce() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let meta = spill::engine::parse_owned(V2).unwrap();
        let (address, source) = source(&meta, 0).await;
        let (url, tracker) = metadata_peer::tracker(&[address]).await;
        // Reserve a non-listening port so refusal is immediate and cannot race reuse.
        let dead = tokio::net::TcpSocket::new_v4().unwrap();
        dead.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let dead_url = format!("http://{}/announce", dead.local_addr().unwrap());
        let link = magnet(&meta, "v2", &format!("{dead_url}&tr={url}&tr={url}"));
        let session = session().await;
        let root = Temp::new();
        let mut options = TorrentOptions::new(
            TorrentSource::Magnet(link),
            Destination::Create(root.0.clone()),
        );
        options.settings = settings();
        options.diagnostics = true;
        let mut handle = session.admit(options).unwrap();
        let resolved = handle.wait_metadata().await.unwrap();
        assert_eq!(resolved.info_bytes(), meta.info_bytes());
        let document = resolved.decode_document();
        let spill::protocol::bencode::Value::List(tiers) =
            document.get(b"announce-list").unwrap().value()
        else {
            unreachable!()
        };
        assert_eq!(tiers.len(), 2);
        for (tier, expected) in tiers.iter().zip([&dead_url, &url]) {
            let spill::protocol::bencode::Value::List(urls) = tier.value() else {
                unreachable!()
            };
            assert_eq!(urls.len(), 1);
            assert_eq!(
                urls[0].value(),
                &spill::protocol::bencode::Value::Bytes(expected.as_bytes())
            );
        }
        handle.wait_complete().await.unwrap();
        loop {
            let snapshot = handle.snapshot();
            let trackers = &snapshot.diagnostics.as_ref().unwrap().trackers;
            if trackers.iter().any(|t| t.url == url && t.exchanges >= 2) {
                assert_eq!(trackers.len(), 2);
                assert_eq!(
                    trackers
                        .iter()
                        .find(|t| t.url == dead_url)
                        .unwrap()
                        .exchanges,
                    1
                );
                break;
            }
            assert!(handle.changed().await);
        }
        let before = handle
            .snapshot()
            .diagnostics
            .as_ref()
            .unwrap()
            .trackers
            .iter()
            .find(|t| t.url == url)
            .unwrap()
            .exchanges;
        handle.reannounce();
        loop {
            let snapshot = handle.snapshot();
            let trackers = &snapshot.diagnostics.as_ref().unwrap().trackers;
            if trackers
                .iter()
                .any(|t| t.url == url && t.exchanges > before)
            {
                assert_eq!(
                    trackers
                        .iter()
                        .find(|t| t.url == dead_url)
                        .unwrap()
                        .exchanges,
                    1
                );
                break;
            }
            assert!(handle.changed().await);
        }
        let dead_address = dead.local_addr().unwrap();
        drop(dead);
        let stalled = TcpListener::bind(dead_address).await.unwrap();
        let before = handle
            .snapshot()
            .diagnostics
            .as_ref()
            .unwrap()
            .trackers
            .iter()
            .find(|t| t.url == url)
            .unwrap()
            .exchanges;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(18)).await;
        tokio::time::resume();
        handle.reannounce();
        let (_silent, _) = tokio::time::timeout(Duration::from_secs(3), stalled.accept())
            .await
            .expect("expired failure backoff starts a retry")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let snapshot = handle.snapshot();
                let trackers = &snapshot.diagnostics.as_ref().unwrap().trackers;
                if trackers
                    .iter()
                    .any(|t| t.url == url && t.exchanges > before)
                {
                    assert_eq!(
                        trackers
                            .iter()
                            .find(|t| t.url == dead_url)
                            .unwrap()
                            .exchanges,
                        1,
                        "working tracker answers while the failed tracker retry is still pending"
                    );
                    break;
                }
                assert!(handle.changed().await);
            }
        })
        .await
        .expect("a failed tracker retry must not delay the working tracker");
        handle.reannounce();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stalled.accept())
                .await
                .is_err(),
            "reannounce must not duplicate a tracker's pending retry"
        );
        handle.stop().await.unwrap();
        session.shutdown().await.unwrap();
        source.abort();
        tracker.abort();
    })
    .await
    .expect("magnet fallback, backoff and non-blocking failure retry");
}

#[tokio::test]
async fn oversized_magnet_metadata_is_rejected_before_requesting_pieces() {
    use crate::v2_peer as raw;
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, tracker) = metadata_peer::tracker(&[listener.local_addr().unwrap()]).await;
        let meta = spill::engine::parse_owned(V2).unwrap();
        let magnet = magnet(&meta, "v2", &url);
        let key = magnet.info_hash().wire_key();
        let session = session().await;
        let handle = session
            .inspect(magnet, Profile::default(), settings())
            .unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        raw::accept(&mut peer, key, 96).await;
        raw::next(&mut peer, 20).await;
        raw::send(
            &mut peer,
            20,
            b"\0d1:md11:ut_metadatai3ee13:metadata_sizei536870913ee",
        )
        .await;
        while let Ok(frame) = raw::frame(&mut peer).await {
            assert!(!frame.starts_with(&[20, 3]));
        }
        handle.stop().await.unwrap();
        session.shutdown().await.unwrap();
        tracker.abort();
    })
    .await
    .expect("oversized metadata peer disconnected");
}

fn padded_manifest(padding: usize) -> OwnedMetainfo {
    let mut bytes = format!("d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:012345678901234567891:x{padding}:").into_bytes();
    bytes.resize(bytes.len() + padding, 0);
    bytes.extend_from_slice(b"ee");
    spill::engine::parse_owned(&bytes).unwrap()
}

async fn advertise(
    listener: &TcpListener,
    key: [u8; 20],
    id: u8,
    size: usize,
) -> tokio::net::TcpStream {
    use crate::v2_peer as raw;
    let (mut peer, _) = listener.accept().await.unwrap();
    raw::accept(&mut peer, key, id).await;
    raw::next(&mut peer, 20).await;
    let hello = format!("\0d1:md11:ut_metadatai3ee13:metadata_sizei{size}ee");
    raw::send(&mut peer, 20, hello.as_bytes()).await;
    peer
}

async fn requested(peer: &mut tokio::net::TcpStream) -> usize {
    let frame = crate::v2_peer::next(peer, 20).await;
    request_piece(&frame)
}

fn request_piece(frame: &[u8]) -> usize {
    use spill::protocol::bencode::{self, Value};
    assert_eq!(frame[1], 3);
    let doc = bencode::decode(&frame[2..], Default::default()).unwrap();
    let Value::Integer(piece) = doc.get(b"piece").unwrap().value() else {
        unreachable!()
    };
    *piece as usize
}

async fn reject_block(peer: &mut tokio::net::TcpStream, piece: usize) {
    let reply = format!("\x01d8:msg_typei2e5:piecei{piece}ee");
    crate::v2_peer::send(peer, 20, reply.as_bytes()).await;
}

async fn answer(peer: &mut tokio::net::TcpStream, info: &[u8], piece: usize) {
    let mut reply = format!(
        "\x01d8:msg_typei1e5:piecei{piece}e10:total_sizei{}ee",
        info.len()
    )
    .into_bytes();
    let start = piece * 16384;
    reply.extend_from_slice(&info[start..(start + 16384).min(info.len())]);
    crate::v2_peer::send(peer, 20, &reply).await;
}

// A FIFO round trip ensures preceding frames have reached the scheduler.
async fn expect_metadata_reject(peer: &mut tokio::net::TcpStream) {
    crate::v2_peer::send(peer, 20, b"\x01d8:msg_typei0e5:piecei0ee").await;
    assert_eq!(
        crate::v2_peer::next(peer, 20).await,
        b"\x14\x03d8:msg_typei2e5:piecei0ee"
    );
}

async fn advance(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn magnet_layers_follow_manifest_order_and_verify_late_duplicates() {
    use crate::v2_peer as raw;
    use sha2::{Digest, Sha256};
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut layers = [[0u8; 64], [1; 64]].map(|layer| (Sha256::digest(layer), layer));
        layers.sort_by_key(|(root, _)| *root);
        let mut bytes = b"d4:infod9:file treed".to_vec();
        for (name, (root, _)) in ["a", "b"].into_iter().zip(layers.iter().rev()) {
            bytes.extend_from_slice(
                format!("1:{name}d0:d6:lengthi32768e11:pieces root32:").as_bytes(),
            );
            bytes.extend_from_slice(root);
            bytes.extend_from_slice(b"ee");
        }
        bytes.extend_from_slice(
            b"e12:meta versioni2e4:name4:pair12:piece lengthi16384ee12:piece layersd",
        );
        for (root, layer) in &layers {
            bytes.extend_from_slice(b"32:");
            bytes.extend_from_slice(root);
            bytes.extend_from_slice(b"64:");
            bytes.extend_from_slice(layer);
        }
        bytes.extend_from_slice(b"ee");
        let meta = spill::engine::parse_owned(&bytes).unwrap();
        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, tracker) = metadata_peer::tracker(&[first.local_addr().unwrap()]).await;
        let session = session().await;
        let root = Temp::new();
        let mut options = TorrentOptions::new(
            TorrentSource::Magnet(magnet(&meta, "v2", &url)),
            Destination::Create(root.0.clone()),
        );
        options.settings = settings();
        let handle = session.admit(options).unwrap();
        let key = meta.info_hash().wire_key();
        let mut first = advertise(&first, key, 91, meta.info_bytes().len()).await;
        assert_eq!(requested(&mut first).await, 0);
        answer(&mut first, meta.info_bytes(), 0).await;
        let a = raw::next(&mut first, 21).await;
        let mut second = tokio::net::TcpStream::connect(session.local_addr())
            .await
            .unwrap();
        raw::initiate(&mut second, key, 92, false).await;
        let b = raw::next(&mut second, 21).await;
        assert_eq!(&a[1..33], layers[1].0.as_slice());
        assert_eq!(&b[1..33], layers[0].0.as_slice());
        let mut late = tokio::net::TcpStream::connect(session.local_addr())
            .await
            .unwrap();
        raw::initiate(&mut late, key, 93, false).await;
        let duplicate = raw::next(&mut late, 21).await;
        let mut sources = [(&mut first, a), (&mut second, b)];
        if duplicate == sources[1].1 {
            sources.swap(0, 1);
        }
        let [(winner, request), (other, remaining)] = sources;
        assert_eq!(duplicate, request);
        let mut reply = metadata_peer::hash_reply(&meta, &request[1..]);
        raw::send(winner, 22, &reply).await;
        assert_eq!(raw::next(winner, 21).await, remaining);
        // Even a late duplicate must be verified before reusing the peer.
        reply[48] ^= 1;
        raw::send(&mut late, 22, &reply).await;
        assert!(raw::frame(&mut late).await.is_err());
        let mut reply = metadata_peer::hash_reply(&meta, &remaining[1..]);
        raw::send(other, 22, &reply).await;
        assert_eq!(
            handle.wait_metadata().await.unwrap().info_hash(),
            meta.info_hash()
        );
        assert_eq!(handle.snapshot().progress.hash_bytes, 128);
        // The last duplicate can arrive after promotion to the payload phase.
        reply[48] ^= 1;
        raw::send(winner, 22, &reply).await;
        while raw::frame(winner).await.is_ok() {}
        handle.stop().await.unwrap();
        session.shutdown().await.unwrap();
        tracker.abort();
    })
    .await
    .expect("both file layers acquired");
}

#[tokio::test]
async fn magnet_rejected_or_corrupt_retries_do_not_extend_discovery() {
    use crate::v2_peer as raw;
    for size in [16 * 1024 * 1024 + 1, 100, 16385] {
        tokio::time::timeout(Duration::from_secs(55), async {
            let meta = padded_manifest(100);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let session = session().await;
            let mut opts = InspectOptions::new(magnet(&meta, "v1", ""));
            opts.settings = settings();
            opts.settings.trackers = false;
            opts.initial_peers.push(listener.local_addr().unwrap());
            let handle = session.inspect_with(opts).unwrap();
            for delay in [31, 15] {
                let mut peer = advertise(&listener, meta.info_hash().wire_key(), 91, size).await;
                while let Ok(frame) = raw::frame(&mut peer).await {
                    if frame.starts_with(&[20, 3]) {
                        if size > 16 * 1024 * 1024 {
                            reject_block(&mut peer, request_piece(&frame)).await;
                        } else {
                            answer(&mut peer, &vec![0; size], request_piece(&frame)).await;
                        }
                    }
                }
                advance(delay).await;
            }
            assert_eq!(
                handle.wait_metadata().await.unwrap_err().kind(),
                std::io::ErrorKind::TimedOut
            );
            session.shutdown().await.unwrap();
        })
        .await
        .expect("failed transfers must not restart discovery");
    }
}

#[tokio::test]
async fn overlapping_corrupt_candidates_cannot_chain_response_windows() {
    tokio::time::timeout(Duration::from_secs(55), async {
        let meta = padded_manifest(2 * 16384);
        let key = meta.info_hash().wire_key();
        let corrupt = vec![0; meta.info_bytes().len()];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, tracker) = metadata_peer::tracker(&[listener.local_addr().unwrap()]).await;
        let session = session().await;
        let handle = session
            .inspect(magnet(&meta, "v1", &url), Profile::default(), settings())
            .unwrap();
        let mut first = advertise(&listener, key, 91, corrupt.len()).await;
        for piece in 0..2 {
            assert_eq!(requested(&mut first).await, piece);
            advance(23).await;
            answer(&mut first, &corrupt, piece).await;
        }
        assert_eq!(requested(&mut first).await, 2);
        let next = TcpListener::bind("127.0.0.1:0").await.unwrap();
        handle.add_peers(&[next.local_addr().unwrap()]).unwrap();
        let mut next = advertise(&next, key, 92, corrupt.len()).await;
        assert_eq!(requested(&mut next).await, 0);
        answer(&mut next, &corrupt, 0).await;
        assert_eq!(requested(&mut next).await, 1);
        answer(&mut first, &corrupt, 2).await;
        assert_eq!(
            handle.wait_metadata().await.unwrap_err().kind(),
            std::io::ErrorKind::TimedOut
        );
        session.shutdown().await.unwrap();
        tracker.abort();
    })
    .await
    .expect("a late arrival cannot inherit a failed transfer's time");
}

#[tokio::test]
async fn magnet_waiting_large_peers_yield_at_torrent_and_session_limits() {
    use crate::v2_peer as raw;
    tokio::time::timeout(Duration::from_secs(10), async {
        let meta = padded_manifest(100);
        let key = meta.info_hash().wire_key();
        for (torrent_peers, session_peers, outbound) in
            [(3, 4, false), (8, 3, false), (8, 3, true), (8, 2, true)]
        {
            let (url, tracker) = metadata_peer::tracker(&[]).await;
            let session = session_with_limits(Limits {
                peers: session_peers,
                ..Limits::default()
            })
            .await;
            let profile = Profile {
                peers: torrent_peers,
                ..Profile::default()
            };
            let handle = session
                .inspect(magnet(&meta, "v1", &url), profile, settings())
                .unwrap();
            let addr = session.local_addr();
            let inbound = |id, size| async move {
                let mut peer = tokio::net::TcpStream::connect(addr).await.unwrap();
                raw::initiate(&mut peer, key, id, false).await;
                raw::next(&mut peer, 20).await;
                let hello = format!("\0d1:md11:ut_metadatai3ee13:metadata_sizei{size}ee");
                raw::send(&mut peer, 20, hello.as_bytes()).await;
                peer
            };
            let mut peers = Vec::new();
            for idx in 0..torrent_peers.min(session_peers) {
                let mut peer = inbound(90 + idx as u8, 16 * 1024 * 1024 + idx + 1).await;
                if idx == 0 {
                    assert_eq!(requested(&mut peer).await, 0);
                } else {
                    expect_metadata_reject(&mut peer).await;
                }
                peers.push(peer);
            }
            let info = meta.info_bytes();
            let mut replacement = if outbound {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                handle.add_peers(&[listener.local_addr().unwrap()]).unwrap();
                advertise(&listener, key, 94, info.len()).await
            } else {
                inbound(94, info.len()).await
            };
            assert_eq!(requested(&mut replacement).await, 0);
            assert!(raw::frame(peers.last_mut().unwrap()).await.is_err());
            answer(&mut replacement, info, 0).await;
            assert_eq!(handle.wait_metadata().await.unwrap().info_bytes(), info);
            session.shutdown().await.unwrap();
            tracker.abort();
        }
    })
    .await
    .expect("a new metadata source can replace a standby at either peer limit");
}

#[tokio::test]
async fn large_magnet_yields_when_off_pace_with_one_slot_or_a_replaced_standby() {
    let meta = padded_manifest(100);
    let key = meta.info_hash().wire_key();
    let large = vec![0; 16 * 1024 * 1024 + 1];
    for peers in [1, 2] {
        tokio::time::timeout(Duration::from_secs(90), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let session = session_with_limits(Limits {
                peers,
                ..Limits::default()
            })
            .await;
            let mut opts = InspectOptions::new(magnet(&meta, "v1", ""));
            opts.settings = settings();
            opts.settings.trackers = false;
            opts.initial_peers.push(listener.local_addr().unwrap());
            let handle = session.inspect_with(opts).unwrap();
            let mut slow = advertise(&listener, key, 90, large.len()).await;
            for piece in 0..16 {
                assert_eq!(requested(&mut slow).await, piece);
                reject_block(&mut slow, piece).await;
            }
            assert_eq!(requested(&mut slow).await, 0);
            let mut standby = None;
            if peers == 2 {
                let first_standby = TcpListener::bind("127.0.0.1:0").await.unwrap();
                handle
                    .add_peers(&[first_standby.local_addr().unwrap()])
                    .unwrap();
                let mut first = advertise(&first_standby, key, 91, large.len()).await;
                expect_metadata_reject(&mut first).await;
                standby = Some(first);
            }
            // Deliver one block at t=0 (sets started_at for peers==1), then trickle
            // at 16 KiB per 20 s (~0.8 KiB/s, far below the ~9.3 KiB/s needed for 30 min).
            answer(&mut slow, &large, 0).await;
            assert_eq!(requested(&mut slow).await, 1);
            advance(20).await;
            answer(&mut slow, &large, 1).await;
            assert_eq!(requested(&mut slow).await, 2);
            if peers == 2 {
                // Replace the standby at t=20s; replacing it must not reset the
                // 30-second contention grace started at t=0.
                let replacement = TcpListener::bind("127.0.0.1:0").await.unwrap();
                handle
                    .add_peers(&[replacement.local_addr().unwrap()])
                    .unwrap();
                let mut next = advertise(&replacement, key, 92, large.len()).await;
                expect_metadata_reject(&mut next).await;
                standby = Some(next);
            }
            // Advance 15 s (t=35s total: past 30s batch slack + ~3.5s trickle
            // credit, well before slow's 30s request timeout at t=50s and well
            // before replacement+30s at t=50s).
            advance(15).await;
            if let Some(mut peer) = standby {
                let piece = tokio::time::timeout(Duration::from_secs(2), requested(&mut peer))
                    .await
                    .expect("handoff before the slow peer's response timeout");
                assert_eq!(piece, 0);
            } else {
                expect_metadata_reject(&mut slow).await;
                let good = TcpListener::bind("127.0.0.1:0").await.unwrap();
                handle.add_peers(&[good.local_addr().unwrap()]).unwrap();
                let mut peer = advertise(&good, key, 93, meta.info_bytes().len()).await;
                assert_eq!(requested(&mut peer).await, 0);
                answer(&mut peer, meta.info_bytes(), 0).await;
                assert_eq!(
                    handle.wait_metadata().await.unwrap().info_bytes(),
                    meta.info_bytes()
                );
            }
            session.shutdown().await.unwrap();
        })
        .await
        .expect("off-pace large transfer must yield to the alternative");
    }
}

#[tokio::test]
async fn productive_large_magnet_source_is_preserved_past_half_time_when_on_pace() {
    // 17 MiB delivered in discrete 256 KiB batches every 24 s (~10.7 KiB/s,
    // ~1,656 s / 27m36s total): exceeds both 15 min half-time and a half-timeout
    // slack window, yet finishes within the 30-minute overall deadline. Neither
    // an idle conflicting standby (peers == 2) nor a newcomer arriving past
    // 15 min (peers == 1) may evict it.
    let meta = padded_manifest(17 * 1024 * 1024);
    let info = meta.info_bytes();
    let key = meta.info_hash().wire_key();
    let count = info.len().div_ceil(16384);
    for peers in [1, 2] {
        tokio::time::timeout(Duration::from_secs(1800), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let session = session_with_limits(Limits {
                peers,
                ..Limits::default()
            })
            .await;
            let mut opts = InspectOptions::new(magnet(&meta, "v1", ""));
            opts.settings = settings();
            opts.settings.trackers = false;
            opts.initial_peers.push(listener.local_addr().unwrap());
            let handle = session.inspect_with(opts).unwrap();
            let mut source = advertise(&listener, key, 90, info.len()).await;
            let mut standby = if peers == 2 {
                let standby_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                handle
                    .add_peers(&[standby_listener.local_addr().unwrap()])
                    .unwrap();
                let mut standby = advertise(&standby_listener, key, 91, info.len() + 1).await;
                expect_metadata_reject(&mut standby).await;
                Some(standby)
            } else {
                None
            };
            let newcomer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut newcomer_added = false;
            let mut elapsed_s = 0u64;
            for start in (0..count).step_by(16) {
                let batch = start..(start + 16).min(count);
                for piece in batch.clone() {
                    assert_eq!(requested(&mut source).await, piece);
                }
                // 256 KiB every 24 s (~10.7 KiB/s, ~27m36s for 17 MiB).
                advance(24).await;
                elapsed_s += 24;
                if let Some(peer) = &mut standby
                    && elapsed_s.is_multiple_of(144)
                {
                    expect_metadata_reject(peer).await;
                }
                if peers == 1 && !newcomer_added && elapsed_s >= 920 {
                    newcomer_added = true;
                    handle.add_peers(&[newcomer.local_addr().unwrap()]).unwrap();
                }
                for piece in batch {
                    answer(&mut source, info, piece).await;
                }
            }
            assert!(
                elapsed_s > 1600,
                "transfer must cross 15-minute half-time ({elapsed_s}s)"
            );
            assert_eq!(handle.wait_metadata().await.unwrap().info_bytes(), info);
            session.shutdown().await.unwrap();
        })
        .await
        .expect("productive on-pace large source must complete");
    }
}

#[tokio::test]
async fn session_metadata_memory_budget_bounds_and_serializes_concurrent_magnets() {
    use crate::v2_peer as raw;
    tokio::time::timeout(Duration::from_secs(20), async {
        // Reject budgets below the minimum.
        let bad = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: false,
                ..Default::default()
            },
            Limits {
                metadata_memory_bytes: 1024,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(bad.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);

        // A custom-parsed magnet whose tracker prefix exceeds the session
        // metadata budget must fail cleanly with InvalidInput instead of panicking.
        let small_session = session_with_limits(Limits {
            metadata_memory_bytes: 64 * 1024,
            ..Default::default()
        })
        .await;
        let mut huge_uri = format!(
            "magnet:?xt=urn:btih:{}",
            "0123456789abcdef0123456789abcdef01234567"
        );
        for i in 0..80 {
            huge_uri.push_str(&format!("&tr=http%3A%2F%2F127.0.0.1%3A9%2F{:0>900}", i));
        }
        let huge_magnet = Magnet::parse(
            &huge_uri,
            spill::protocol::magnet::Limits {
                max_input_bytes: 128 * 1024,
                max_parameters: 256,
                max_component_bytes: 4096,
            },
        )
        .unwrap();
        let huge_handle = small_session
            .inspect(huge_magnet, Profile::default(), settings())
            .unwrap();
        assert_eq!(
            huge_handle.wait_metadata().await.unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        small_session.shutdown().await.unwrap();

        // Two ~512 KiB magnets contending for a 640 KiB budget: both grow
        // incrementally until the budget fills, then the younger magnet yields
        // its partial buffer to the priority borrower and resumes after it finishes.
        let meta_a = padded_manifest(32 * 16384);
        let meta_b = padded_manifest(32 * 16384 + 1);
        let info_a = meta_a.info_bytes().to_vec();
        let info_b = meta_b.info_bytes().to_vec();
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oversized = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url_a, tracker_a) = metadata_peer::tracker(&[listener_a.local_addr().unwrap()]).await;
        let (url_b, tracker_b) = metadata_peer::tracker(&[listener_b.local_addr().unwrap()]).await;

        let session = session_with_limits(Limits {
            metadata_memory_bytes: 640 * 1024,
            ..Default::default()
        })
        .await;

        let handle_a = session
            .inspect(
                magnet(&meta_a, "v1", &url_a),
                Profile::default(),
                settings(),
            )
            .unwrap();
        let mut peer_a =
            advertise(&listener_a, meta_a.info_hash().wire_key(), 91, info_a.len()).await;
        // Stop at piece 15 (~257 KiB reserved) before the next doubling step.
        for piece in 0..15 {
            assert_eq!(requested(&mut peer_a).await, piece);
            answer(&mut peer_a, &info_a, piece).await;
        }
        assert_eq!(requested(&mut peer_a).await, 15);

        let handle_b = session
            .inspect(
                magnet(&meta_b, "v1", &url_b),
                Profile::default(),
                settings(),
            )
            .unwrap();
        let mut peer_b =
            advertise(&listener_b, meta_b.info_hash().wire_key(), 92, info_b.len()).await;
        // Both magnets now hold ~257 KiB (~514 KiB of 640 KiB total).
        for piece in 0..15 {
            assert_eq!(requested(&mut peer_b).await, piece);
            answer(&mut peer_b, &info_b, piece).await;
        }
        assert_eq!(requested(&mut peer_b).await, 15);

        // Answer piece 15 on both peers, then serve remaining requests concurrently.
        answer(&mut peer_a, &info_a, 15).await;
        answer(&mut peer_b, &info_b, 15).await;
        let b_restarted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let b_restarted_flag = b_restarted.clone();
        let serve =
            |mut peer: tokio::net::TcpStream,
             info: Vec<u8>,
             flag: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>| async move {
                while let Ok(frame) = raw::frame(&mut peer).await {
                    if frame.starts_with(&[20, 3]) {
                        let piece = request_piece(&frame);
                        if piece == 0
                            && let Some(flag) = &flag
                        {
                            flag.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                        answer(&mut peer, &info, piece).await;
                    }
                }
            };
        let task_a = tokio::spawn(serve(peer_a, info_a.clone(), None));
        let task_b = tokio::spawn(serve(peer_b, info_b.clone(), Some(b_restarted_flag)));

        assert_eq!(handle_a.wait_metadata().await.unwrap().info_bytes(), info_a);
        assert_eq!(handle_b.wait_metadata().await.unwrap().info_bytes(), info_b);
        assert!(
            b_restarted.load(std::sync::atomic::Ordering::Relaxed),
            "younger magnet must yield and restart from piece 0 under budget contention"
        );
        task_a.abort();
        task_b.abort();
        tracker_a.abort();
        tracker_b.abort();

        // A peer advertising metadata above the session budget is rejected.
        let small_meta = padded_manifest(16384);
        let (over_url, over_tracker) =
            metadata_peer::tracker(&[oversized.local_addr().unwrap()]).await;
        let over_handle = session
            .inspect(
                magnet(&small_meta, "v1", &over_url),
                Profile::default(),
                settings(),
            )
            .unwrap();
        let mut over_peer = advertise(
            &oversized,
            small_meta.info_hash().wire_key(),
            93,
            700 * 1024,
        )
        .await;
        assert!(raw::frame(&mut over_peer).await.is_err());
        over_handle.stop().await.unwrap();
        over_tracker.abort();

        // Intra-magnet contention: two concurrent ~400 KiB peers inside one
        // magnet under the 640 KiB budget must not deadlock.
        let meta_c = padded_manifest(25 * 16384);
        let info_c = meta_c.info_bytes().to_vec();
        let c1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let c2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url_c, tracker_c) =
            metadata_peer::tracker(&[c1.local_addr().unwrap(), c2.local_addr().unwrap()]).await;
        let handle_c = session
            .inspect(
                magnet(&meta_c, "v1", &url_c),
                Profile::default(),
                settings(),
            )
            .unwrap();
        let mut peer_c1 = advertise(&c1, meta_c.info_hash().wire_key(), 94, info_c.len()).await;
        let mut peer_c2 = advertise(&c2, meta_c.info_hash().wire_key(), 95, info_c.len()).await;
        for piece in 0..15 {
            assert_eq!(requested(&mut peer_c1).await, piece);
            assert_eq!(requested(&mut peer_c2).await, piece);
            answer(&mut peer_c1, &info_c, piece).await;
            answer(&mut peer_c2, &info_c, piece).await;
        }
        let task_c1 = tokio::spawn(serve(peer_c1, info_c.clone(), None));
        let task_c2 = tokio::spawn(serve(peer_c2, info_c.clone(), None));
        assert_eq!(handle_c.wait_metadata().await.unwrap().info_bytes(), info_c);
        task_c1.abort();
        task_c2.abort();
        tracker_c.abort();

        session.shutdown().await.unwrap();
    })
    .await
    .expect("session metadata memory budget");
}

#[tokio::test]
async fn metadata_budget_wait_refreshes_idle_deadline_and_peerless_waiter_cannot_block() {
    use crate::v2_peer as raw;
    tokio::time::timeout(Duration::from_secs(90), async {
        let session = session_with_limits(Limits {
            metadata_memory_bytes: 64 * 1024,
            ..Default::default()
        })
        .await;

        let serve = |mut peer: tokio::net::TcpStream, info: Vec<u8>| async move {
            while let Ok(frame) = raw::frame(&mut peer).await {
                if frame.starts_with(&[20, 3]) {
                    let piece = request_piece(&frame);
                    answer(&mut peer, &info, piece).await;
                }
            }
        };

        // 1. Waiting >45 s for budget must not immediately expire the idle
        //    deadline when capacity becomes available.
        let meta_a = padded_manifest(3 * 16384 + 8000);
        let meta_b = padded_manifest(3 * 16384 + 8001);
        let info_a = meta_a.info_bytes().to_vec();
        let info_b = meta_b.info_bytes().to_vec();
        let la = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lb = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut opts_a = InspectOptions::new(magnet(&meta_a, "v1", ""));
        opts_a.settings = settings();
        opts_a.settings.trackers = false;
        opts_a.initial_peers.push(la.local_addr().unwrap());
        let handle_a = session.inspect_with(opts_a).unwrap();
        let mut peer_a = advertise(&la, meta_a.info_hash().wire_key(), 90, info_a.len()).await;
        // Pieces 0..2 grow A's reservation to cover the full ~57 KiB manifest,
        // leaving <16 KiB free in the 64 KiB budget so B cannot reserve piece 0.
        for piece in 0..2 {
            assert_eq!(requested(&mut peer_a).await, piece);
            answer(&mut peer_a, &info_a, piece).await;
        }
        assert_eq!(requested(&mut peer_a).await, 2);

        // B connects and blocks on the exhausted 64 KiB budget.
        let mut opts_b = InspectOptions::new(magnet(&meta_b, "v1", ""));
        opts_b.settings = settings();
        opts_b.settings.trackers = false;
        opts_b.initial_peers.push(lb.local_addr().unwrap());
        let handle_b = session.inspect_with(opts_b).unwrap();
        let mut peer_b = advertise(&lb, meta_b.info_hash().wire_key(), 91, info_b.len()).await;
        expect_metadata_reject(&mut peer_b).await;

        // Wait 50 s (>45 s discovery idle deadline) while A completes slowly
        // within its 30 s per-request timeout; B stays quiet while waiting.
        advance(25).await;
        answer(&mut peer_a, &info_a, 2).await;
        assert_eq!(requested(&mut peer_a).await, 3);
        advance(25).await;
        // Finish A; B must unblock cleanly without immediate TimedOut.
        answer(&mut peer_a, &info_a, 3).await;
        assert_eq!(handle_a.wait_metadata().await.unwrap().info_bytes(), info_a);
        let task_b = tokio::spawn(serve(peer_b, info_b.clone()));
        assert_eq!(handle_b.wait_metadata().await.unwrap().info_bytes(), info_b);
        task_b.abort();

        // 2. A failed first reservation must not leave a zero-byte borrower in
        //    the priority queue that later blocks C and D once peerless.
        let meta_1 = padded_manifest(3 * 16384 + 8002);
        let meta_2 = padded_manifest(3 * 16384 + 8003);
        let meta_3 = padded_manifest(3 * 16384 + 8004);
        let meta_4 = padded_manifest(3 * 16384 + 8005);
        let info_1 = meta_1.info_bytes().to_vec();
        let info_2 = meta_2.info_bytes().to_vec();
        let info_3 = meta_3.info_bytes().to_vec();
        let info_4 = meta_4.info_bytes().to_vec();
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l4 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let inspect_with_peer = |meta: &OwnedMetainfo, addr| {
            let mut opts = InspectOptions::new(magnet(meta, "v1", ""));
            opts.settings = settings();
            opts.settings.trackers = false;
            opts.initial_peers.push(addr);
            session.inspect_with(opts).unwrap()
        };

        let h1 = inspect_with_peer(&meta_1, l1.local_addr().unwrap());
        let mut p1 = advertise(&l1, meta_1.info_hash().wire_key(), 92, info_1.len()).await;
        for piece in 0..3 {
            assert_eq!(requested(&mut p1).await, piece);
            answer(&mut p1, &info_1, piece).await;
        }
        assert_eq!(requested(&mut p1).await, 3);

        // h2 attempts reservation while budget is full, then loses its peer.
        let h2 = inspect_with_peer(&meta_2, l2.local_addr().unwrap());
        let mut p2 = advertise(&l2, meta_2.info_hash().wire_key(), 93, info_2.len()).await;
        expect_metadata_reject(&mut p2).await;
        drop(p2);
        while h2.snapshot().progress.active_peers > 0 {
            tokio::task::yield_now().await;
        }

        // Release h1; h2 remains alive and peerless.
        answer(&mut p1, &info_1, 3).await;
        assert_eq!(h1.wait_metadata().await.unwrap().info_bytes(), info_1);

        // C holds ~32 KiB and D holds ~16 KiB (<16 KiB left in the 64 KiB
        // budget): neither can advance without priority reclamation, which must
        // succeed even while peerless h2 stays open.
        let h3 = inspect_with_peer(&meta_3, l3.local_addr().unwrap());
        let mut p3 = advertise(&l3, meta_3.info_hash().wire_key(), 94, info_3.len()).await;
        assert_eq!(requested(&mut p3).await, 0);
        answer(&mut p3, &info_3, 0).await;
        assert_eq!(requested(&mut p3).await, 1);

        let h4 = inspect_with_peer(&meta_4, l4.local_addr().unwrap());
        let mut p4 = advertise(&l4, meta_4.info_hash().wire_key(), 95, info_4.len()).await;
        assert_eq!(requested(&mut p4).await, 0);
        answer(&mut p4, &info_4, 0).await;
        expect_metadata_reject(&mut p4).await;

        answer(&mut p3, &info_3, 1).await;
        let t3 = tokio::spawn(serve(p3, info_3.clone()));
        let t4 = tokio::spawn(serve(p4, info_4.clone()));
        assert_eq!(h3.wait_metadata().await.unwrap().info_bytes(), info_3);
        assert_eq!(h4.wait_metadata().await.unwrap().info_bytes(), info_4);
        t3.abort();
        t4.abort();
        h2.stop().await.unwrap();
        session.shutdown().await.unwrap();
    })
    .await
    .expect("budget unblock and peerless waiter regression");
}

#[tokio::test]
async fn budget_pause_does_not_penalize_productive_large_magnet_pace() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let meta_a = padded_manifest(17 * 1024 * 1024);
        let meta_b = padded_manifest(17 * 1024 * 1024 + 1);
        let info_a = meta_a.info_bytes();
        let info_b = meta_b.info_bytes();
        let count_a = info_a.len().div_ceil(16384);
        let count_b = info_b.len().div_ceil(16384);

        // Enough for Magnet A's full ~17 MiB plus Magnet B's first 256 KiB batch,
        // forcing B to pause locally before its second batch without A yielding it.
        let session = session_with_limits(Limits {
            metadata_memory_bytes: info_a.len() + 384 * 1024,
            ..Default::default()
        })
        .await;

        let la = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut opts_a = InspectOptions::new(magnet(&meta_a, "v1", ""));
        opts_a.settings = settings();
        opts_a.settings.trackers = false;
        opts_a.initial_peers.push(la.local_addr().unwrap());
        let handle_a = session.inspect_with(opts_a).unwrap();
        let mut peer_a = advertise(&la, meta_a.info_hash().wire_key(), 90, info_a.len()).await;

        // Drive A through piece 1024 so its reservation covers the full ~17 MiB.
        for start in (0..1024).step_by(16) {
            let batch = start..(start + 16).min(count_a);
            for piece in batch.clone() {
                assert_eq!(requested(&mut peer_a).await, piece);
            }
            for piece in batch {
                answer(&mut peer_a, info_a, piece).await;
            }
        }
        for piece in 1024..1040.min(count_a) {
            assert_eq!(requested(&mut peer_a).await, piece);
        }

        // Start Magnet B with a productive large source and a queued standby.
        let lb = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lb_standby = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut opts_b = InspectOptions::new(magnet(&meta_b, "v1", ""));
        opts_b.settings = settings();
        opts_b.settings.trackers = false;
        opts_b.initial_peers.push(lb.local_addr().unwrap());
        let handle_b = session.inspect_with(opts_b).unwrap();
        let mut source_b = advertise(&lb, meta_b.info_hash().wire_key(), 91, info_b.len()).await;
        handle_b
            .add_peers(&[lb_standby.local_addr().unwrap()])
            .unwrap();
        let mut standby_b = advertise(
            &lb_standby,
            meta_b.info_hash().wire_key(),
            92,
            info_b.len() + 1,
        )
        .await;
        expect_metadata_reject(&mut standby_b).await;

        // B receives its first 256 KiB batch, then blocks on the local budget.
        for piece in 0..16 {
            assert_eq!(requested(&mut source_b).await, piece);
        }
        for piece in 0..16 {
            answer(&mut source_b, info_b, piece).await;
        }
        expect_metadata_reject(&mut source_b).await;

        // Hold A for 60 simulated seconds (>30 s pace grace) before releasing.
        let remaining_starts: Vec<_> = (1024..count_a).step_by(16).collect();
        for (idx, &start) in remaining_starts.iter().enumerate() {
            let batch = start..(start + 16).min(count_a);
            if idx > 0 {
                for piece in batch.clone() {
                    assert_eq!(requested(&mut peer_a).await, piece);
                }
            }
            if idx < 3 {
                advance(20).await;
            }
            for piece in batch {
                answer(&mut peer_a, info_a, piece).await;
            }
        }
        assert_eq!(handle_a.wait_metadata().await.unwrap().info_bytes(), info_a);

        // After A releases capacity, source_b must resume at piece 16 rather than
        // being evicted in favor of standby_b for the 60 s local budget wait.
        for start in (16..count_b).step_by(16) {
            let batch = start..(start + 16).min(count_b);
            for piece in batch.clone() {
                assert_eq!(requested(&mut source_b).await, piece);
            }
            for piece in batch {
                answer(&mut source_b, info_b, piece).await;
            }
        }
        assert_eq!(handle_b.wait_metadata().await.unwrap().info_bytes(), info_b);
        session.shutdown().await.unwrap();
    })
    .await
    .expect("local budget wait must not evict productive large source");
}

#[tokio::test]
async fn small_magnet_requests_stay_serial_and_independent_of_conflicting_sizes() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let meta = padded_manifest(3 * 16384);
        let info = meta.info_bytes();
        let key = meta.info_hash().wire_key();
        for second_size in [info.len() - 2, 16 * 1024 * 1024 + 1] {
            let slow = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let good = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (url, tracker) = metadata_peer::tracker(&[
                slow.local_addr().unwrap(),
                stalled.local_addr().unwrap(),
                good.local_addr().unwrap(),
            ])
            .await;
            let session = session().await;
            let handle = session
                .inspect(magnet(&meta, "v1", &url), Profile::default(), settings())
                .unwrap();
            let mut slow = advertise(&slow, key, 91, info.len() - 1).await;
            assert_eq!(requested(&mut slow).await, 0);
            if second_size > info.len() {
                answer(&mut slow, &info[1..], 0).await;
                assert_eq!(requested(&mut slow).await, 1);
            }
            let mut stalled = advertise(&stalled, key, 92, second_size).await;
            assert_eq!(requested(&mut stalled).await, 0);
            let mut good = advertise(&good, key, 93, info.len()).await;
            for piece in 0..info.len().div_ceil(16384) {
                assert_eq!(requested(&mut good).await, piece);
                // A busy source may silently discard any additional requests.
                expect_metadata_reject(&mut good).await;
                answer(&mut good, info, piece).await;
            }
            assert_eq!(handle.wait_metadata().await.unwrap().info_bytes(), info);
            session.shutdown().await.unwrap();
            tracker.abort();
        }
    })
    .await
    .expect("a conflicting size must not delay a healthy source");
}

#[tokio::test]
async fn large_magnet_pipelines_out_of_order_past_the_idle_timeout() {
    tokio::time::timeout(Duration::from_secs(210), async {
        let meta = padded_manifest(16 * 1024 * 1024);
        let info = meta.info_bytes();
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, tracker) =
            metadata_peer::tracker(&[silent.local_addr().unwrap(), stalled.local_addr().unwrap()])
                .await;
        let session = session().await;
        let handle = session
            .inspect(magnet(&meta, "v1", &url), Profile::default(), settings())
            .unwrap();
        let key = meta.info_hash().wire_key();
        let mut silent = advertise(&silent, key, 89, info.len() + 1).await;
        assert_eq!(requested(&mut silent).await, 0);
        let mut stalled = advertise(&stalled, key, 90, info.len()).await;
        expect_metadata_reject(&mut stalled).await;
        advance(31).await;
        for piece in 0..16 {
            assert_eq!(requested(&mut stalled).await, piece);
        }
        answer(&mut stalled, info, 0).await;
        expect_metadata_reject(&mut stalled).await;
        advance(16).await;
        answer(&mut stalled, info, 1).await;
        expect_metadata_reject(&mut stalled).await;
        // The second source was blocked by the live transfer, even after discovery.
        handle.add_peers(&[listener.local_addr().unwrap()]).unwrap();
        let mut peer = advertise(&listener, key, 91, info.len()).await;
        expect_metadata_reject(&mut peer).await;
        advance(31).await;
        assert!(crate::v2_peer::frame(&mut stalled).await.is_err());
        let count = info.len().div_ceil(16384);
        for start in (0..count).step_by(8) {
            let batch = start..(start + 8).min(count);
            for piece in batch.clone() {
                assert_eq!(requested(&mut peer).await, piece);
            }
            if matches!(start, 0 | 32 | 64 | 96) {
                advance(if start == 0 { 25 } else { 16 }).await;
            }
            for piece in batch.rev() {
                answer(&mut peer, info, piece).await;
            }
        }
        let resolved = handle.wait_metadata().await.unwrap();
        assert_eq!(resolved.info_bytes(), info);
        assert_eq!(resolved.tracker_tiers(), vec![vec![url.into_bytes()]]);
        session.shutdown().await.unwrap();
        tracker.abort();
    })
    .await
    .expect("pipelined large magnet");
}

#[tokio::test]
async fn large_magnet_retries_rejected_or_silently_dropped_blocks_serially() {
    let meta = padded_manifest(16 * 1024 * 1024);
    let info = meta.info_bytes();
    for reject in [false, true] {
        tokio::time::timeout(Duration::from_secs(80), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (url, tracker) = metadata_peer::tracker(&[listener.local_addr().unwrap()]).await;
            let session = session().await;
            let handle = session
                .inspect(magnet(&meta, "v1", &url), Profile::default(), settings())
                .unwrap();
            let mut peer = advertise(&listener, meta.info_hash().wire_key(), 91, info.len()).await;
            for piece in 0..16 {
                assert_eq!(requested(&mut peer).await, piece);
                if reject && piece != 0 {
                    reject_block(&mut peer, piece).await;
                }
            }
            answer(&mut peer, info, 0).await;
            if !reject {
                expect_metadata_reject(&mut peer).await;
                advance(31).await;
            }
            for piece in 1..info.len().div_ceil(16384) {
                assert_eq!(requested(&mut peer).await, piece);
                if piece == 1 || piece == 16 {
                    expect_metadata_reject(&mut peer).await;
                }
                if piece == 1 && !reject {
                    // The serial retry needs its own response window.
                    advance(25).await;
                }
                answer(&mut peer, info, piece).await;
            }
            assert_eq!(handle.wait_metadata().await.unwrap().info_bytes(), info);
            session.shutdown().await.unwrap();
            tracker.abort();
        })
        .await
        .expect("serial metadata fallback");
    }
}

#[tokio::test]
async fn corrupt_metadata_and_bad_hash_peers_do_not_poison_honest_resolution() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let meta = spill::engine::parse_owned(V2).unwrap();
        for fault in [1, 2, 3, 4, 5, 6] {
            let (bad, bad_task) = source(&meta, fault).await;
            let (good, good_task) = source(&meta, 0).await;
            let (url, tracker) = metadata_peer::tracker(&[bad, good]).await;
            let session = session().await;
            let handle = session
                .inspect(magnet(&meta, "v2", &url), Profile::default(), settings())
                .unwrap();
            let resolved = handle.wait_metadata().await.unwrap();
            for index in 0..meta.layout().piece_count() {
                assert_eq!(resolved.verification(index), meta.verification(index));
            }
            assert!(handle.outcome().await.cleanup_complete);
            session.shutdown().await.unwrap();
            bad_task.abort();
            good_task.abort();
            tracker.abort();
        }
    })
    .await
    .expect("honest peer survives invalid metadata and hash replies");
}

#[tokio::test]
async fn full_v2_topics_are_checked_even_when_the_wire_prefix_matches() {
    use crate::v2_peer as raw;
    use spill::protocol::bencode::{self, Value};
    use tokio::io::AsyncReadExt;
    tokio::time::timeout(Duration::from_secs(10), async {
        let meta = spill::engine::parse_owned(HYBRID).unwrap();
        let mut wrong = *meta.info_hash().v2().unwrap().as_bytes();
        wrong[31] ^= 1;
        let wrong = spill::protocol::identity::InfoHashV2::from_bytes(wrong);
        for dual in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (url, tracker) = metadata_peer::tracker(&[listener.local_addr().unwrap()]).await;
            let uri = format!(
                "magnet:?xt=urn:btmh:1220{wrong}{}&tr={url}",
                if dual {
                    format!("&xt=urn:btih:{}", meta.info_hash().v1().unwrap())
                } else {
                    String::new()
                }
            );
            let magnet = Magnet::parse(&uri, Default::default()).unwrap();
            let key = magnet.info_hash().wire_key();
            let info = meta.info_bytes().to_vec();
            let source = tokio::spawn(async move {
                let (mut peer, _) = listener.accept().await.unwrap();
                raw::accept(&mut peer, key, 96).await;
                let hello = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{}ee", info.len());
                raw::send(&mut peer, 20, &[&[0], hello.as_bytes()].concat()).await;
                let mut metadata_id = None;
                loop {
                    let frame = raw::frame(&mut peer).await.unwrap();
                    if frame.starts_with(&[20, 0]) {
                        let doc = bencode::decode(&frame[2..], Default::default()).unwrap();
                        let Value::Integer(id) =
                            doc.get(b"m").unwrap().get(b"ut_metadata").unwrap().value()
                        else {
                            unreachable!()
                        };
                        metadata_id = Some(*id as u8);
                    } else if frame.starts_with(&[20, 3]) {
                        let mut reply = vec![metadata_id.unwrap()];
                        reply.extend_from_slice(
                            format!("d8:msg_typei1e5:piecei0e10:total_sizei{}ee", info.len())
                                .as_bytes(),
                        );
                        reply.extend_from_slice(&info);
                        raw::send(&mut peer, 20, &reply).await;
                        break;
                    }
                }
                peer.read_to_end(&mut Vec::new()).await.unwrap();
            });
            let session = session().await;
            let handle = session
                .inspect(magnet, Profile::default(), settings())
                .unwrap();
            source.await.unwrap();
            assert!(!handle.snapshot().progress.info_validated);
            assert!(handle.metainfo().is_none());
            handle.stop().await.unwrap();
            session.shutdown().await.unwrap();
            tracker.abort();
        }
    })
    .await
    .expect("full magnet topics, not only routing keys, authenticate metadata");
}

#[tokio::test]
async fn large_layers_use_bounded_ranges_proofs_and_a_padded_final_pair() {
    use sha2::{Digest, Sha256};
    use spill::protocol::bencode::{self, Node, Value};
    use std::collections::BTreeMap;
    tokio::time::timeout(Duration::from_secs(10), async {
        let hashes: Vec<[u8; 32]> = (0u32..1025)
            .map(|index| Sha256::digest(index.to_be_bytes()).into())
            .collect();
        let mut nodes = hashes.clone();
        nodes.resize(2048, [0; 32]);
        while nodes.len() > 1 {
            nodes = nodes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| Sha256::digest([pair[0], pair[1]].concat()).into())
                .collect();
        }
        let root = nodes[0];
        let file = Node::new(Value::Dictionary(BTreeMap::from([
            (
                b"length".as_slice(),
                Node::new(Value::Integer(1025 * 16384 - 123)),
            ),
            (b"pieces root".as_slice(), Node::new(Value::Bytes(&root))),
        ])));
        let tree = Node::new(Value::Dictionary(BTreeMap::from([(
            b"large".as_slice(),
            Node::new(Value::Dictionary(BTreeMap::from([(b"".as_slice(), file)]))),
        )])));
        let info = Node::new(Value::Dictionary(BTreeMap::from([
            (b"file tree".as_slice(), tree),
            (b"meta version".as_slice(), Node::new(Value::Integer(2))),
            (b"name".as_slice(), Node::new(Value::Bytes(b"large"))),
            (b"piece length".as_slice(), Node::new(Value::Integer(16384))),
        ])));
        let layer = hashes.concat();
        let doc = Node::new(Value::Dictionary(BTreeMap::from([
            (b"info".as_slice(), info),
            (
                b"piece layers".as_slice(),
                Node::new(Value::Dictionary(BTreeMap::from([(
                    root.as_slice(),
                    Node::new(Value::Bytes(&layer)),
                )]))),
            ),
        ])));
        let meta = spill::engine::parse_owned(&bencode::encode(&doc, Default::default()).unwrap())
            .unwrap();
        let (address, source) = source(&meta, 0).await;
        let (url, tracker) = metadata_peer::tracker(&[address]).await;
        let session = session().await;
        let handle = session
            .inspect(magnet(&meta, "v2", &url), Profile::default(), settings())
            .unwrap();
        let resolved = handle.wait_metadata().await.unwrap();
        for index in 0..1025 {
            assert_eq!(resolved.verification(index), meta.verification(index));
        }
        assert_eq!(handle.snapshot().progress.hash_bytes, 1025 * 32);
        assert!(handle.outcome().await.cleanup_complete);
        session.shutdown().await.unwrap();
        source.abort();
        tracker.abort();
    })
    .await
    .expect("multi-range authenticated layer acquisition");
}

#[tokio::test]
async fn inbound_metadata_peer_is_reused_for_payload_without_tracker_peers() {
    use crate::v2_peer as raw;
    use tokio::net::TcpStream;
    tokio::time::timeout(Duration::from_secs(10), async {
        for fast in [false, true] {
            let destination = Temp::new();
            let meta =
                spill::engine::parse_owned(&crate::payload::seed_metainfo("inbound", b"abc", None))
                    .unwrap();
            let download = Session::bind(
                NetworkOptions {
                    listen: "127.0.0.1:0".parse().unwrap(),
                    allow_local_network: true,
                    ..Default::default()
                },
                Limits::default(),
            )
            .await
            .unwrap();
            let (url, tracker) = metadata_peer::tracker(&[]).await;
            let mut options = TorrentOptions::new(
                TorrentSource::Magnet(magnet(&meta, "v1", &url)),
                Destination::Create(destination.0.clone()),
            );
            options.settings = settings();
            options.settings.pex = true;
            options.diagnostics = true;
            let handle = download.admit(options).unwrap();
            // This peer has no listener, advertises no p and never reconnects.
            let mut socket = TcpStream::connect(download.local_addr()).await.unwrap();
            raw::initiate(&mut socket, meta.info_hash().wire_key(), 92, fast).await;
            let (release, ready) = tokio::sync::oneshot::channel();
            let port = download.local_addr().port();
            let peer = tokio::spawn(async move {
                let mut ready = Some(ready);
                let info = meta.info_bytes();
                let hello = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{}ee", info.len());
                raw::send(&mut socket, 5, &[0x80]).await;
                raw::send(&mut socket, 1, &[]).await;
                raw::send(&mut socket, 20, &[&[0], hello.as_bytes()].concat()).await;
                let mut metadata_id = None;
                while let Ok(body) = raw::read_frame(&mut socket).await {
                    match body.as_slice() {
                        [20, 0, payload @ ..] => {
                            let doc = spill::protocol::bencode::decode(payload, Default::default())
                                .unwrap();
                            if doc.get(b"metadata_size").is_some() {
                                assert_eq!(
                                    doc.get(b"m").unwrap().get(b"ut_holepunch").unwrap().value(),
                                    &spill::protocol::bencode::Value::Integer(3)
                                );
                            } else {
                                assert!(doc.get(b"m").unwrap().get(b"ut_holepunch").is_none());
                            }
                            assert_eq!(
                                doc.get(b"p").unwrap().value(),
                                &spill::protocol::bencode::Value::Integer(i64::from(port))
                            );
                            if let spill::protocol::bencode::Value::Integer(id) =
                                doc.get(b"m").unwrap().get(b"ut_metadata").unwrap().value()
                            {
                                metadata_id = Some(*id as u8);
                            }
                        }
                        [20, 3, ..] => {
                            let mut reply = vec![metadata_id.unwrap()];
                            reply.extend_from_slice(
                                format!("d8:msg_typei1e5:piecei0e10:total_sizei{}ee", info.len())
                                    .as_bytes(),
                            );
                            reply.extend_from_slice(info);
                            raw::send(&mut socket, 20, &reply).await;
                        }
                        [6, request @ ..] => {
                            assert_eq!(request, raw::request(0, 0, 3));
                            if let Some(ready) = ready.take() {
                                ready.await.unwrap();
                            }
                            raw::send(&mut socket, 7, &[&request[..8], b"abc"].concat()).await;
                        }
                        _ => {}
                    }
                }
            });
            while !handle
                .snapshot()
                .diagnostics
                .unwrap()
                .peers
                .iter()
                .any(|p| p.source == "metadata")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            release.send(()).unwrap();
            handle.wait_complete().await.unwrap();
            assert_eq!(
                std::fs::read(destination.0.join("inbound")).unwrap(),
                b"abc"
            );
            assert_eq!(download.network_status().await.inbound_tcp.total, 1);
            download.shutdown().await.unwrap();
            peer.await.unwrap();
            tracker.abort();
        }
    })
    .await
    .expect("inbound metadata connection hands off to payload without reconnect");
}

#[tokio::test]
async fn stop_during_layers_and_duplicate_learned_alias_never_prepare_payload() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let meta = spill::engine::parse_owned(V2).unwrap();
        let (stalled, stalled_task) = source(&meta, 4).await;
        let (url, tracker) = metadata_peer::tracker(&[stalled]).await;
        let session = session().await;
        let root = Temp::new();
        let mut options = TorrentOptions::new(
            TorrentSource::Magnet(magnet(&meta, "v2", &url)),
            Destination::Create(root.0.clone()),
        );
        options.settings = settings();
        options.diagnostics = true;
        let mut pending = session.admit(options).unwrap();
        while !pending.snapshot().progress.info_validated {
            assert!(pending.changed().await, "{:?}", pending.snapshot());
        }
        assert_eq!(pending.snapshot().identity, meta.info_hash());
        assert!(!pending.snapshot().progress.metadata_ready);
        assert!(pending.snapshot().progress.hash_total_bytes > 0);
        loop {
            let snapshot = pending.snapshot();
            let diagnostics = snapshot.diagnostics.as_ref().unwrap();
            if diagnostics
                .trackers
                .iter()
                .any(|t| t.last_reply_ago_ms.is_some())
            {
                assert!(diagnostics.sampled_at.is_some());
                assert!(snapshot.progress.active_peers > 0);
                break;
            }
            assert!(pending.changed().await);
        }
        assert_eq!(std::fs::read_dir(&root.0).unwrap().count(), 0);
        assert!(
            session
                .inspect(magnet(&meta, "v2", &url), Profile::default(), settings())
                .is_err()
        );
        assert!(
            session
                .torrent(TorrentIdentity::V2(meta.info_hash().v2().unwrap()))
                .is_some()
        );
        pending.stop().await.unwrap();
        assert!(pending.outcome().await.cleanup_complete);
        assert_eq!(std::fs::read_dir(&root.0).unwrap().count(), 0);
        let meta = spill::engine::parse_owned(HYBRID).unwrap();
        let (good, good_task) = source(&meta, 0).await;
        let (good_url, good_tracker) = metadata_peer::tracker(&[good]).await;
        // Disjoint topics admit two executions; the first to validate info
        // must not become a second writer for an alias the other owns.
        let (silent_url, silent_tracker) = metadata_peer::tracker(&[]).await;
        let mut owner = TorrentOptions::new(
            TorrentSource::Magnet(magnet(&meta, "v2", &silent_url)),
            Destination::Create(root.0.clone()),
        );
        owner.settings = settings();
        let owner = session.admit(owner).unwrap();
        let newcomer_root = Temp::new();
        let mut newcomer = TorrentOptions::new(
            TorrentSource::Magnet(magnet(&meta, "v1", &good_url)),
            Destination::Create(newcomer_root.0.clone()),
        );
        newcomer.settings = settings();
        let newcomer = session.admit(newcomer).unwrap();
        assert!(newcomer.wait_metadata().await.is_err());
        let outcome = newcomer.outcome().await;
        assert!(outcome.cleanup_complete);
        assert_eq!(
            outcome.error.as_ref().unwrap().to_string(),
            "torrent already exists"
        );
        assert!(matches!(
            spill::engine::profile::AdmissionError::of(&newcomer.join().await.unwrap_err()),
            Some(spill::engine::profile::AdmissionError::Duplicate)
        ));
        assert_eq!(std::fs::read_dir(&newcomer_root.0).unwrap().count(), 0);
        assert!(!owner.snapshot().progress.info_validated);
        owner.stop().await.unwrap();
        session.shutdown().await.unwrap();
        for task in [
            stalled_task,
            tracker,
            good_task,
            good_tracker,
            silent_tracker,
        ] {
            task.abort();
        }
    })
    .await
    .expect("joined cancellation and learned alias collision");
}

#[tokio::test]
async fn magnet_promotion_ignores_stale_metadata_negotiations() {
    use tokio::io::AsyncReadExt;
    tokio::time::timeout(Duration::from_secs(30), async {
        let source_dir = Temp::new();
        let dest_dir = Temp::new();
        let payload = vec![42u8; 64 * 1024];
        std::fs::write(source_dir.0.join("x"), &payload).unwrap();
        let meta = spill::engine::parse_owned(&crate::payload::seed_metainfo("x", &payload, None))
            .unwrap();

        let seed = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: false,
                peer_encryption: PeerEncryption::Allowed,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut seed_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Adopt(source_dir.0.clone()),
        );
        seed_opts.settings = settings();
        let seed_handle = seed.admit(seed_opts).unwrap();
        seed_handle.wait_complete().await.unwrap();

        let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bootstrap = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, tracker) = metadata_peer::tracker(&[
            stalled.local_addr().unwrap(),
            bootstrap.local_addr().unwrap(),
        ])
        .await;
        let (stalled_ready, wait_stalled) = tokio::sync::oneshot::channel();
        let (release_stalled, wait_release) = tokio::sync::oneshot::channel();
        let stalled_task = tokio::spawn(async move {
            let (mut socket, _) = stalled.accept().await.unwrap();
            let mut hello = [0u8; 68];
            socket.read_exact(&mut hello).await.unwrap();
            let _ = stalled_ready.send(());
            let _ = wait_release.await;
            drop(socket);
        });
        let bootstrap_meta = meta.clone();
        let bootstrap_task = tokio::spawn(async move {
            wait_stalled.await.unwrap();
            metadata_peer::serve_full(bootstrap, bootstrap_meta, 4).await;
        });

        let leech = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: false,
                peer_encryption: PeerEncryption::Allowed,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut opts = TorrentOptions::new(
            TorrentSource::Magnet(magnet(&meta, "v1", &url)),
            Destination::Create(dest_dir.0.clone()),
        );
        opts.settings = settings();
        let handle = leech.admit(opts).unwrap();
        let resolved = handle.wait_metadata().await.unwrap();
        assert_eq!(resolved.info_hash(), meta.info_hash());
        // Close the metadata-phase peer only after promotion to the payload phase.
        let _ = release_stalled.send(());
        handle.add_peers(&[seed.local_addr()]).unwrap();
        handle.wait_complete().await.unwrap();
        assert_eq!(std::fs::read(dest_dir.0.join("x")).unwrap(), payload);

        leech.shutdown().await.unwrap();
        seed.shutdown().await.unwrap();
        stalled_task.abort();
        bootstrap_task.abort();
        tracker.abort();
    })
    .await
    .expect("magnet promotion must not panic when metadata-phase handshakes finish later");
}
