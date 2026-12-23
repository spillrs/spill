use crate::payload::{Temp, seed_metainfo};
use spill::engine::{
    profile::{BLOCK_LEN, Profile},
    session::{Limits, NetworkOptions, Session},
    torrent::{Destination, RunPolicy, TorrentOptions, TorrentSource},
};
use spill::protocol::magnet::Magnet;
use std::{io, time::Duration};

#[tokio::test]
async fn offline_v2_magnets_are_refused_without_reserving_payload() {
    let root = Temp::new();
    let session = Session::offline(Limits {
        torrents: 1,
        ..Default::default()
    });
    let magnet = Magnet::parse(
        &format!("magnet:?xt=urn:btmh:1220{}", "00".repeat(32)),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        session
            .inspect(magnet, Profile::default(), Default::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(std::fs::read_dir(&root.0).unwrap().count(), 0);
    let meta = spill::engine::parse_owned(&seed_metainfo("x", b"abc", None)).unwrap();
    std::fs::write(root.0.join("x"), b"abc").unwrap();
    let mut options = TorrentOptions::new(
        TorrentSource::Metainfo(meta),
        Destination::Adopt(root.0.clone()),
    );
    options.run = RunPolicy::Recheck;
    let handle = session.admit(options).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), handle.outcome())
        .await
        .unwrap();
    assert!(outcome.recheck_finished && outcome.full_complete && outcome.cleanup_complete);
    assert!(outcome.error.is_none());
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn padding_does_not_consume_the_data_file_admission_limit() {
    use sha1::{Digest, Sha1};
    use sha2::Sha256;
    use spill::protocol::metainfo::FileKind;
    tokio::time::timeout(Duration::from_secs(60), async {
        let root: [u8; 32] = Sha256::digest([0]).into();
        let padded_sha1 = Sha1::digest([0; 32768]);
        let tail_sha1 = Sha1::digest([0]);
        for hybrid in [false, true] {
            let mut bytes = b"d4:infod9:file treed".to_vec();
            for index in 0..50001 {
                bytes.extend_from_slice(
                    format!("5:{index:05}d0:d6:lengthi1e11:pieces root32:").as_bytes(),
                );
                bytes.extend_from_slice(&root);
                bytes.extend_from_slice(b"ee");
            }
            bytes.push(b'e');
            if hybrid {
                bytes.extend_from_slice(b"5:filesl");
                for index in 0..50001 {
                    bytes
                        .extend_from_slice(format!("d6:lengthi1e4:pathl5:{index:05}ee").as_bytes());
                    if index != 50000 {
                        bytes.extend_from_slice(b"d4:attr1:p6:lengthi32767e4:pathl4:.pad5:32767ee");
                    }
                }
                bytes.push(b'e');
            }
            bytes.extend_from_slice(b"12:meta versioni2e4:name4:many12:piece lengthi32768e");
            if hybrid {
                bytes.extend_from_slice(b"6:pieces1000020:");
                for _ in 0..50000 {
                    bytes.extend_from_slice(&padded_sha1);
                }
                bytes.extend_from_slice(&tail_sha1);
            }
            bytes.extend_from_slice(b"e12:piece layersdee");
            let meta = spill::engine::parse_owned(&bytes).unwrap();
            assert_eq!(meta.layout().files().len(), 100001);
            assert_eq!(
                meta.layout()
                    .files()
                    .iter()
                    .filter(|file| file.kind() == FileKind::Data)
                    .count(),
                50001
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (url, tracker) =
                crate::metadata_peer::tracker(&[listener.local_addr().unwrap()]).await;
            let source = tokio::spawn(crate::metadata_peer::serve_full(listener, meta.clone(), 0));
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
            let magnet = Magnet::parse(
                &format!(
                    "magnet:?xt=urn:btmh:1220{}&tr={url}",
                    meta.info_hash().v2().unwrap()
                ),
                Default::default(),
            )
            .unwrap();
            let handle = session
                .inspect(
                    magnet,
                    Profile::default(),
                    spill::engine::settings::TorrentSettings {
                        dht: false,
                        pex: false,
                        web_seeds: false,
                        ..Default::default()
                    },
                )
                .unwrap();
            let resolved = handle.wait_metadata().await.unwrap();
            assert_eq!(resolved.info_hash(), meta.info_hash());
            assert_eq!(resolved.layout().files().len(), 100001);
            assert!(handle.outcome().await.cleanup_complete);
            session.shutdown().await.unwrap();
            source.abort();
            tracker.abort();
        }
    })
    .await
    .expect("many-file magnet admission excludes padding");
}

#[tokio::test]
async fn an_unready_seed_does_not_hold_the_listener_handshake_slot() {
    use spill::protocol::peer::{HANDSHAKE_LEN, Handshake};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    tokio::time::timeout(Duration::from_secs(8), async {
        let root = Temp::new();
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                utp: false,
                ..Default::default()
            },
            Limits {
                pending_handshakes: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let options = |name| {
            std::fs::write(root.0.join(name), b"abc").unwrap();
            let meta = spill::engine::parse_owned(&seed_metainfo(name, b"abc", None)).unwrap();
            TorrentOptions::new(
                TorrentSource::Metainfo(meta),
                Destination::Adopt(root.0.clone()),
            )
        };
        let mut ready = session.admit(options("ready")).unwrap();
        while !ready.snapshot().progress.ready {
            assert!(ready.changed().await);
        }
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (release, waiting) = std::sync::mpsc::channel();
        let entered = std::sync::Mutex::new(Some(entered));
        let waiting = std::sync::Mutex::new(waiting);
        let mut slow = options("slow");
        slow.persistence.binding = Some(Box::new(move |_| {
            entered.lock().unwrap().take().unwrap().send(()).unwrap();
            waiting.lock().unwrap().recv().unwrap();
            Ok(())
        }));
        let slow = session.admit(slow).unwrap();
        entering.await.unwrap();
        let hello = |key, id| {
            Handshake {
                reserved: [0; 8],
                info_hash: key,
                peer_id: [id; 20],
            }
            .encode()
        };
        let mut queued = TcpStream::connect(session.local_addr()).await.unwrap();
        while session.network_status().await.pending_handshakes == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        queued
            .write_all(&hello(slow.info_hash().wire_key(), 81))
            .await
            .unwrap();
        while session.network_status().await.pending_handshakes != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mut live = TcpStream::connect(session.local_addr()).await.unwrap();
        live.write_all(&hello(ready.info_hash().wire_key(), 82))
            .await
            .unwrap();
        let mut reply = [0; HANDSHAKE_LEN];
        live.read_exact(&mut reply).await.unwrap();
        assert_eq!(
            Handshake::decode(&reply).unwrap().0.info_hash,
            ready.info_hash().wire_key()
        );
        release.send(()).unwrap();
        session.shutdown().await.unwrap();
    })
    .await
    .expect("an unready seed must not block other torrents' handshakes");
}

#[tokio::test]
async fn idle_torrents_share_one_live_peer_slot() {
    use spill::{
        engine::session::PeerEncryption,
        protocol::peer::{HANDSHAKE_LEN, Handshake},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    tokio::time::timeout(Duration::from_secs(10), async {
        let root = Temp::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                peer_encryption: PeerEncryption::Allowed,
                utp: false,
                ..Default::default()
            },
            Limits {
                torrents: 3,
                peers: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        std::fs::write(root.0.join("second"), b"def").unwrap();
        let admit = |name, payload, peers| {
            let meta = spill::engine::parse_owned(&seed_metainfo(name, payload, None)).unwrap();
            let mut options = TorrentOptions::new(
                TorrentSource::Metainfo(meta),
                Destination::Open(root.0.clone()),
            );
            options.settings.trackers = false;
            options.settings.pex = false;
            options.initial_peers = peers;
            session.admit(options).unwrap()
        };
        let mut first = admit("first", b"abc", vec![listener.local_addr().unwrap()]);
        let mut second = admit("second", b"def", vec![]);
        while !second.snapshot().progress.ready {
            assert!(second.changed().await);
        }
        let (mut outbound, _) = listener.accept().await.unwrap();
        drop(listener);
        let handshake = |key, id| {
            Handshake {
                reserved: [0; 8],
                info_hash: key,
                peer_id: [id; 20],
            }
            .encode()
        };
        let mut hello = [0; HANDSHAKE_LEN];
        outbound.read_exact(&mut hello).await.unwrap();
        let first_key = first.info_hash().wire_key();
        assert_eq!(Handshake::decode(&hello).unwrap().0.info_hash, first_key);
        outbound.write_all(&handshake(first_key, 81)).await.unwrap();
        while first.snapshot().progress.active_peers == 0 {
            assert!(first.changed().await);
        }

        let waiting = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut third = admit("third", b"ghi", vec![waiting.local_addr().unwrap()]);
        while !third.snapshot().progress.ready {
            assert!(third.changed().await);
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(600), waiting.accept())
                .await
                .is_err()
        );

        let second_key = second.info_hash().wire_key();
        let mut rejected = TcpStream::connect(session.local_addr()).await.unwrap();
        rejected
            .write_all(&handshake(second_key, 82))
            .await
            .unwrap();
        match rejected.read(&mut hello).await {
            Ok(0) => (),
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => (),
            result => panic!("second peer got through a full session: {result:?}"),
        }

        drop(outbound);
        while first.snapshot().progress.active_peers != 0 {
            assert!(first.changed().await);
        }
        let (_resumed, _) = waiting.accept().await.unwrap();
        third.stop().await.unwrap();
        let mut inbound = TcpStream::connect(session.local_addr()).await.unwrap();
        inbound.write_all(&handshake(second_key, 83)).await.unwrap();
        inbound.read_exact(&mut hello).await.unwrap();
        assert_eq!(Handshake::decode(&hello).unwrap().0.info_hash, second_key);
        session.shutdown().await.unwrap();
    })
    .await
    .expect("session peer budget test timed out");
}

#[tokio::test]
async fn invalid_profiles_do_not_panic_or_consume_admission() {
    let profile = Profile {
        peers: 1,
        write_queue_bytes: BLOCK_LEN as usize,
        upload_slots: Some(8),
    };
    let meta = spill::engine::parse_owned(&seed_metainfo("x", b"abc", None)).unwrap();
    let session = Session::offline(Limits {
        torrents: 1,
        peers: 1,
        payload_bytes: profile.write_queue_bytes,
        ..Default::default()
    });
    let online = Session::bind(
        NetworkOptions {
            listen: "127.0.0.1:0".parse().unwrap(),
            ..Default::default()
        },
        Limits::default(),
    )
    .await
    .unwrap();
    let root = Temp::new();
    let magnet = Magnet::parse(
        &format!("magnet:?xt=urn:btih:{}", meta.info_hash()),
        Default::default(),
    )
    .unwrap();
    for invalid in [
        Profile {
            peers: 0,
            ..profile
        },
        Profile {
            peers: 4097,
            ..profile
        },
        Profile {
            write_queue_bytes: BLOCK_LEN as usize - 1,
            ..profile
        },
        Profile {
            write_queue_bytes: 1024 * 1024 * 1024 + 1,
            ..profile
        },
        Profile {
            upload_slots: Some(0),
            ..profile
        },
        Profile {
            upload_slots: Some(4097),
            ..profile
        },
    ] {
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Open(root.0.clone()),
        );
        options.profile = invalid;
        options.run = RunPolicy::Recheck;
        let error = session.admit(options).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "invalid torrent resource limits");
        assert!(session.torrent(meta.info_hash()).is_none());
        let error = online
            .inspect(magnet.clone(), invalid, Default::default())
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "invalid torrent resource limits");
    }
    online.shutdown().await.unwrap();

    std::fs::write(root.0.join("x"), b"abc").unwrap();
    let mut options = TorrentOptions::new(
        TorrentSource::Metainfo(meta),
        Destination::Open(root.0.clone()),
    );
    options.profile = profile;
    options.run = RunPolicy::Recheck;
    let observer = session.admit(options).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), observer.outcome())
        .await
        .expect("recheck completion");
    assert!(outcome.recheck_finished && outcome.wanted_complete && outcome.full_complete);
    assert!(outcome.cleanup_complete && outcome.error.is_none());
    assert!(session.torrent(observer.info_hash()).is_none());
    assert!(std::sync::Arc::ptr_eq(&outcome, &observer.outcome().await));
    assert!(observer.snapshot().progress.completed);
    assert_eq!(std::fs::read(root.0.join("x")).unwrap(), b"abc");
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn completed_seed_does_not_queue_ordinary_contacts() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = Temp::new();
        std::fs::write(root.0.join("x"), b"abc").unwrap();
        let (url, tracker) = crate::metadata_peer::tracker(&[
            "127.0.0.1:41001".parse().unwrap(),
            "127.0.0.1:41002".parse().unwrap(),
        ])
        .await;
        let meta = spill::engine::parse_owned(&seed_metainfo("x", b"abc", Some(&url))).unwrap();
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
            Destination::Adopt(root.0.clone()),
        );
        options.diagnostics = true;
        options.settings.dht = false;
        options.settings.pex = false;
        options.settings.web_seeds = false;
        options
            .initial_peers
            .push("127.0.0.1:41003".parse().unwrap());
        let mut handle = session.admit(options).unwrap();
        loop {
            let snap = handle.snapshot();
            if snap.progress.completed
                && snap
                    .diagnostics
                    .as_ref()
                    .is_some_and(|d| d.trackers.iter().any(|t| t.state == "Success"))
            {
                assert_eq!(snap.diagnostics.as_ref().unwrap().pending_contacts, 0);
                break;
            }
            assert!(handle.changed().await);
        }
        assert_eq!(session.network_status().await.queued_contacts, 0);
        session.shutdown().await.unwrap();
        tracker.abort();
        assert!(tracker.await.unwrap_err().is_cancelled());
    })
    .await
    .expect("completed seed keeps contact queue empty");
}

#[tokio::test]
async fn empty_contact_queue_does_not_stall_shared_dial_turns() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = Temp::new();
        let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let blocker_addr = silent.local_addr().unwrap();
        let target = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target.local_addr().unwrap();
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: true,
                ..Default::default()
            },
            Limits {
                pending_dials: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let make = |name: &str, peer: Option<std::net::SocketAddr>| {
            let dir = root.0.join(name);
            std::fs::create_dir(&dir).unwrap();
            let meta = spill::engine::parse_owned(&seed_metainfo(name, b"abc", None)).unwrap();
            let mut options =
                TorrentOptions::new(TorrentSource::Metainfo(meta), Destination::Open(dir));
            options.settings.dht = false;
            options.settings.pex = false;
            options.settings.trackers = false;
            options.settings.web_seeds = false;
            if let Some(addr) = peer {
                options.initial_peers.push(addr);
            }
            options
        };
        // Occupy the single pending dial slot with a silent uTP endpoint.
        let blocker = session.admit(make("blocker", Some(blocker_addr))).unwrap();
        while session.network_status().await.pending_dials == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Admit an active download with an empty contact queue while pending_dials is full.
        let mut empty = session.admit(make("empty", None)).unwrap();
        while !empty.snapshot().progress.ready {
            assert!(empty.changed().await);
        }
        // Admit a real dialer behind it, then release the blocker and require a prompt dial.
        let _dialer = session.admit(make("dialer", Some(target_addr))).unwrap();
        while session.network_status().await.queued_contacts == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        blocker.stop().await.unwrap();
        let mut buf = [0; 256];
        let (_n, _) = tokio::time::timeout(Duration::from_millis(800), target.recv_from(&mut buf))
            .await
            .expect("empty contact queue must not hold up shared dial turns")
            .unwrap();
        session.shutdown().await.unwrap();
        drop(silent);
    })
    .await
    .expect("shared dial turn is not blocked by an empty contact queue");
}

#[tokio::test]
async fn idle_seed_suspends_periodic_reports_while_seeding_duration_advances() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = Temp::new();
        std::fs::write(root.0.join("x"), b"abc").unwrap();
        let meta = spill::engine::parse_owned(&seed_metainfo("x", b"abc", None)).unwrap();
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
            Destination::Adopt(root.0.clone()),
        );
        options.diagnostics = true;
        options.settings.dht = false;
        options.settings.pex = false;
        options.settings.trackers = false;
        options.settings.web_seeds = false;
        let mut handle = session.admit(options).unwrap();
        // Wait for completion, then let the post-completion diagnostics report flush.
        handle.wait_complete().await.unwrap();
        let completed_at = std::time::Instant::now();
        loop {
            let snap = handle.snapshot();
            if snap
                .diagnostics
                .as_ref()
                .and_then(|d| d.sampled_at)
                .is_some_and(|at| at >= completed_at)
            {
                break;
            }
            assert!(handle.changed().await);
        }
        let t0 = handle.snapshot().progress.seeding_duration;
        // Over a window longer than the 2-second report interval, no status
        // publications should occur while idle, yet seeding_duration advances.
        assert!(
            tokio::time::timeout(Duration::from_millis(2500), handle.changed())
                .await
                .is_err(),
            "idle 0-peer seed must not publish periodic 2-second reports"
        );
        let t1 = handle.snapshot().progress.seeding_duration;
        assert!(
            t1 >= t0 + Duration::from_secs(2),
            "seeding_duration must keep advancing while periodic ticks are suspended"
        );
        session.shutdown().await.unwrap();
    })
    .await
    .expect("idle seed suspends periodic reports");
}
