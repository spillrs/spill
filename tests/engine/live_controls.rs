use crate::{
    payload::{Temp, seed_metainfo},
    v2_peer as raw,
};
use sha1::{Digest, Sha1};
use spill::{
    engine::{
        Destination, FilePriority, Limits, NetworkOptions, PeerEncryption, Persistence, Profile,
        RecoveryState, RunPolicy, Session, TorrentOptions, TorrentSettings, TorrentSource,
        provisioning::DestinationBinding,
        selection::{file_verified_bytes, file_verified_bytes_from_map},
    },
    protocol::{bencode::Limits as BencodeLimits, magnet::Magnet, metainfo::Metainfo},
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
};

fn two_file_v1_metainfo(piece_len: usize, a: &[u8], b: &[u8], tracker: Option<&str>) -> Vec<u8> {
    let mut combined = Vec::with_capacity(a.len() + b.len());
    combined.extend_from_slice(a);
    combined.extend_from_slice(b);
    let mut hashes = Vec::new();
    for chunk in combined.chunks(piece_len) {
        hashes.extend_from_slice(&Sha1::digest(chunk));
    }
    let mut out = b"d".to_vec();
    if let Some(url) = tracker {
        out.extend_from_slice(format!("8:announce{}:{url}", url.len()).as_bytes());
    }
    out.extend_from_slice(
        format!(
            "4:infod5:filesld6:lengthi{}e4:pathl1:aeed6:lengthi{}e4:pathl1:beee4:name4:test12:piece lengthi{piece_len}e6:pieces{}:",
            a.len(),
            b.len(),
            hashes.len()
        )
        .as_bytes(),
    );
    out.extend_from_slice(&hashes);
    out.extend_from_slice(b"ee");
    out
}

#[test]
fn file_verified_bytes_handles_boundaries_and_empty_files() {
    // Piece length 16384; three files: 20000 bytes (pieces 0..=1), 0 bytes, 10000 bytes (piece 1).
    let pieces = vec![0u8; 40];
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"d4:infod5:filesl");
    bytes.extend_from_slice(b"d6:lengthi20000e4:pathl1:aee");
    bytes.extend_from_slice(b"d6:lengthi0e4:pathl5:emptyee");
    bytes.extend_from_slice(b"d6:lengthi10000e4:pathl1:bee");
    bytes.extend_from_slice(b"e4:name4:test12:piece lengthi16384e6:pieces40:");
    bytes.extend_from_slice(&pieces);
    bytes.extend_from_slice(b"ee");

    let meta = Metainfo::parse(&bytes, BencodeLimits::default()).unwrap();
    let layout = meta.layout();

    assert_eq!(
        file_verified_bytes(layout, &[0b1000_0000]),
        vec![16384, 0, 0]
    );
    assert_eq!(
        file_verified_bytes_from_map(layout, &[true, false]),
        vec![16384, 0, 0]
    );
    assert_eq!(
        file_verified_bytes(layout, &[0b0100_0000]),
        vec![3616, 0, 10000]
    );
    assert_eq!(
        file_verified_bytes_from_map(layout, &[false, true]),
        vec![3616, 0, 10000]
    );
    assert_eq!(
        file_verified_bytes(layout, &[0b1100_0000]),
        vec![20000, 0, 10000]
    );
    assert_eq!(
        file_verified_bytes_from_map(layout, &[true, true]),
        vec![20000, 0, 10000]
    );
}

#[tokio::test]
async fn engine_handle_add_peers_delivers_live_peers_and_rejects_private() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let seed_root = Temp::new();
        let payload = vec![0xA5u8; 64 * 1024];
        std::fs::write(seed_root.0.join("data"), &payload).unwrap();
        let metainfo = seed_metainfo("data", &payload, None);

        let seeder = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut seed_opts = TorrentOptions::new(
            TorrentSource::from_metainfo_bytes(&metainfo).unwrap(),
            Destination::Adopt(seed_root.0.clone()),
        );
        seed_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let seed_handle = seeder.admit(seed_opts).unwrap();
        seed_handle.wait_complete().await.unwrap();

        let leech_root = Temp::new();
        let leecher = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut leech_opts = TorrentOptions::new(
            TorrentSource::from_metainfo_bytes(&metainfo).unwrap(),
            Destination::Open(leech_root.0.clone()),
        );
        leech_opts.run = RunPolicy::UntilComplete;
        leech_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let leech_handle = leecher.admit(leech_opts).unwrap();
        leech_handle.add_peers(&[seeder.local_addr()]).unwrap();
        leech_handle.outcome().await.require_complete().unwrap();
        assert_eq!(std::fs::read(leech_root.0.join("data")).unwrap(), payload);

        let priv_root = Temp::new();
        let priv_src = Temp::new();
        std::fs::write(priv_src.0.join("secret"), b"secret").unwrap();
        let private_meta = spill::engine::create::create(
            &priv_src.0.join("secret"),
            &spill::engine::create::Options {
                private: true,
                announce: vec![vec!["http://127.0.0.1:1/announce".into()]],
                piece_length: 32 * 1024,
                ..Default::default()
            },
            &mut |_, _| Ok(()),
        )
        .unwrap()
        .metainfo;
        let mut priv_opts = TorrentOptions::new(
            TorrentSource::from_metainfo_bytes(&private_meta).unwrap(),
            Destination::Open(priv_root.0.clone()),
        );
        priv_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let priv_handle = leecher.admit(priv_opts).unwrap();
        let err = priv_handle.add_peers(&[seeder.local_addr()]).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

        leecher.shutdown().await.unwrap();
        seeder.shutdown().await.unwrap();
    })
    .await
    .expect("engine handle add_peers test");
}

#[tokio::test]
async fn engine_handle_set_file_priorities_updates_live_and_rejects_invalid() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let seed_root = Temp::new();
        std::fs::create_dir_all(seed_root.0.join("test")).unwrap();
        std::fs::write(seed_root.0.join("test/a"), b"aaaa").unwrap();
        std::fs::write(seed_root.0.join("test/b"), b"bbbb").unwrap();
        let bytes = two_file_v1_metainfo(4, b"aaaa", b"bbbb", None);
        let meta = spill::engine::parse_owned(&bytes).unwrap();

        let seeder = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut seed_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Adopt(seed_root.0.clone()),
        );
        seed_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let seed_handle = seeder.admit(seed_opts).unwrap();
        seed_handle.wait_complete().await.unwrap();

        let leech_root = Temp::new();
        let leecher = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Open(leech_root.0.clone()),
        );
        options.run = RunPolicy::Persistent;
        options.initial_peers = vec![seeder.local_addr()];
        options.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            file_priorities: vec![FilePriority::Normal, FilePriority::Skip],
            ..Default::default()
        };
        let mut handle = leecher.admit(options).unwrap();
        handle.wait_complete().await.unwrap();
        assert_eq!(handle.file_verified_bytes().unwrap(), vec![4, 0]);
        assert_eq!(
            handle.file_priorities().unwrap(),
            vec![FilePriority::Normal, FilePriority::Skip]
        );
        let err = handle
            .set_file_priorities(&[FilePriority::Normal])
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

        handle
            .set_file_priorities(&[FilePriority::Normal, FilePriority::High])
            .unwrap();
        handle.add_peers(&[seeder.local_addr()]).unwrap();
        loop {
            let p = handle.snapshot().progress;
            if p.completed && p.verified_bytes == 8 {
                break;
            }
            assert!(handle.changed().await);
        }
        assert_eq!(handle.file_verified_bytes().unwrap(), vec![4, 4]);
        assert_eq!(
            handle.file_priorities().unwrap(),
            vec![FilePriority::Normal, FilePriority::High]
        );
        handle.stop().await.unwrap();
        let err = handle
            .set_file_priorities(&[FilePriority::Normal, FilePriority::Normal])
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotConnected);
        leecher.shutdown().await.unwrap();
        seeder.shutdown().await.unwrap();
    })
    .await
    .expect("engine handle live set_file_priorities");
}

#[tokio::test]
async fn live_file_priorities_cancels_inflight_piece_requests_and_completes() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let root = Temp::new();
        let bytes = two_file_v1_metainfo(4, b"aaaa", b"bbbb", None);
        let meta = spill::engine::parse_owned(&bytes).unwrap();
        let key = meta.info_hash().wire_key();

        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();

        let session = Session::bind(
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
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Open(root.0.clone()),
        );
        options.run = RunPolicy::Persistent;
        options.initial_peers = vec![peer_addr];
        options.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let handle = session.admit(options).unwrap();

        let (mut socket, _) = peer_listener.accept().await.unwrap();
        raw::accept(&mut socket, key, 51).await;
        // Advertise both pieces (0 and 1) and unchoke.
        raw::send(&mut socket, 5, &[0b1100_0000]).await;
        raw::send(&mut socket, 1, &[]).await;

        // Serve piece 0 when requested, and hold piece 1's request in flight.
        let mut piece1_req: Option<[u8; 12]> = None;
        let mut piece0_verified = false;
        while piece1_req.is_none() || !piece0_verified {
            let frame = raw::read_frame(&mut socket).await.unwrap();
            if frame.is_empty() {
                continue;
            }
            match frame[0] {
                6 if frame.len() == 13 => {
                    let index = u32::from_be_bytes(frame[1..5].try_into().unwrap());
                    if index == 0 {
                        raw::send(&mut socket, 7, &[&frame[1..9], b"aaaa"].concat()).await;
                    } else if index == 1 {
                        piece1_req = Some(frame[1..13].try_into().unwrap());
                    }
                }
                4 if frame.len() == 5
                    && u32::from_be_bytes(frame[1..5].try_into().unwrap()) == 0 =>
                {
                    piece0_verified = true;
                }
                _ => {}
            }
        }
        let inflight = piece1_req.expect("piece 1 request in flight");
        assert!(!handle.snapshot().progress.completed);

        // Skip file b while piece 1 has an active in-flight request.
        handle
            .set_file_priorities(&[FilePriority::Normal, FilePriority::Skip])
            .unwrap();

        let mut saw_cancel = false;
        let mut saw_not_interested = false;
        while !saw_cancel || !saw_not_interested {
            let frame = raw::read_frame(&mut socket).await.unwrap();
            if frame.is_empty() {
                continue;
            }
            match frame[0] {
                8 if frame.len() == 13 && frame[1..13] == inflight => saw_cancel = true,
                3 => saw_not_interested = true,
                _ => {}
            }
        }
        handle.wait_complete().await.unwrap();
        assert_eq!(handle.file_verified_bytes().unwrap(), vec![4, 0]);
        assert_eq!(std::fs::read(root.0.join("test/a")).unwrap(), b"aaaa");
        // Peer connection remained open throughout the live cancellation and completion.
        assert!(
            tokio::time::timeout(Duration::from_millis(150), raw::read_frame(&mut socket))
                .await
                .is_err()
        );

        drop(socket);
        session.shutdown().await.unwrap();
    })
    .await
    .expect("live skip cancels in-flight piece requests");
}

#[tokio::test]
async fn fresh_and_selective_recovery_leave_unchecked_pieces_unverified() {
    // Both sparse pieces would pass a hash check. Only the first overlaps a.
    let bytes = two_file_v1_metainfo(4, &[0; 3], &[0; 5], None);
    let meta = spill::engine::parse_owned(&bytes).unwrap();
    let root = Temp::new();
    let session = Session::bind(NetworkOptions::default(), Limits::default())
        .await
        .unwrap();
    for (destination, run, expected) in [
        (
            Destination::Create(root.0.clone()),
            RunPolicy::Persistent,
            [false, false],
        ),
        (
            Destination::AdoptSelected(root.0.clone()),
            RunPolicy::Persistent,
            [true, false],
        ),
        (
            Destination::AdoptSelected(root.0.clone()),
            RunPolicy::Recheck,
            [true, true],
        ),
    ] {
        let mut options = TorrentOptions::new(TorrentSource::Metainfo(meta.clone()), destination);
        options.run = run;
        options.settings.file_priorities = vec![FilePriority::Normal, FilePriority::Skip];
        let mut handle = session.admit(options).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !handle.snapshot().progress.recovered {
                assert!(handle.changed().await);
            }
        })
        .await
        .unwrap();
        assert_eq!(&*handle.snapshot().progress.verified_piece_map, &expected);
        handle.request_stop();
        handle.join().await.unwrap();
    }
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn nested_partial_adoptions_conflict_in_either_order() {
    use std::os::unix::fs::PermissionsExt;

    let mut bytes = two_file_v1_metainfo(8, b"aaaa", b"bbbb", None);
    // The last file evicts the first from the large writer's handle cache.
    let offset = bytes.windows(5).position(|w| w == b"1:aee").unwrap() + 5;
    let empty = (0..511)
        .map(|i| format!("d6:lengthi0e4:pathl3:{i:03}ee"))
        .collect::<String>();
    bytes.splice(offset..offset, empty.bytes());
    let large = spill::engine::parse_owned(&bytes).unwrap();
    let single = spill::engine::parse_owned(&seed_metainfo("a", b"x", None)).unwrap();
    let mut bytes = two_file_v1_metainfo(2, b"x", b"y", None);
    let offset = bytes.windows(3).position(|w| w == b"1:a").unwrap();
    bytes.splice(offset..offset, b"4:test".iter().copied());
    let multi = spill::engine::parse_owned(&bytes).unwrap();
    let session = Session::bind(NetworkOptions::default(), Limits::default())
        .await
        .unwrap();
    for (small, small_output, large_output) in [(single, "test", ""), (multi, "", "test")] {
        let root = Temp::new();
        let downloads = root.0.join("downloads");
        let large_root = downloads.join(large_output);
        let small_root = downloads.join(small_output);
        let file = large_root.join("test/a");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"data").unwrap();
        std::fs::set_permissions(&root.0, std::fs::Permissions::from_mode(0o100)).unwrap();
        let mut small_binding = None;
        for large_first in [false, true] {
            let large_options = TorrentOptions::new(
                TorrentSource::Metainfo(large.clone()),
                Destination::AdoptPartial(large_root.clone()),
            );
            let small_options = TorrentOptions::new(
                TorrentSource::Metainfo(small.clone()),
                Destination::AdoptPartial(small_root.clone()),
            );
            let (first, mut second) = if large_first {
                (large_options, small_options)
            } else {
                (small_options, large_options)
            };
            let mut active = session.admit(first).unwrap();
            while !active.snapshot().progress.recovered {
                assert!(active.changed().await);
            }
            let before = std::fs::read(&file).unwrap();
            second.run = RunPolicy::Recheck;
            let blocked = session.admit(second).unwrap();
            assert_eq!(
                blocked.join().await.unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            assert!(blocked.recovery().is_none());
            if large_first {
                let err = spill::engine::provisioning::remove(
                    &small_root,
                    small_binding.as_ref().unwrap(),
                )
                .unwrap_err();
                assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
            } else {
                small_binding = Some(active.recovery().unwrap().binding);
            }
            assert_eq!(std::fs::read(&file).unwrap(), before);
            active.stop().await.unwrap();
        }
        std::fs::set_permissions(&root.0, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn adopt_partial_rejects_symlinks_hardlinks_and_locked_files_without_recording_binding() {
    let bytes = two_file_v1_metainfo(4, b"aaaa", b"bbbb", None);
    let meta = spill::engine::parse_owned(&bytes).unwrap();
    let session = Session::bind(
        NetworkOptions {
            allow_local_network: true,
            ..Default::default()
        },
        Limits::default(),
    )
    .await
    .unwrap();

    // 1) Symlink at payload path is rejected before binding.
    {
        let root = Temp::new();
        let downloads = root.0.join("downloads");
        std::fs::create_dir_all(downloads.join("test")).unwrap();
        let outside = root.0.join("outside.txt");
        std::fs::write(&outside, b"keep").unwrap();
        std::os::unix::fs::symlink(&outside, downloads.join("test/a")).unwrap();

        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::AdoptPartial(downloads.clone()),
        );
        options.run = RunPolicy::UntilComplete;
        let handle = session.admit(options).unwrap();
        let err = handle.join().await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(handle.recovery().is_none());
        assert_eq!(std::fs::read(&outside).unwrap(), b"keep");
        assert!(!downloads.join("test/b.part").exists());
    }

    // 2) Multiply linked (hard-linked) file is rejected before binding or resizing.
    {
        let root = Temp::new();
        let downloads = root.0.join("downloads");
        std::fs::create_dir_all(downloads.join("test")).unwrap();
        let outside = root.0.join("shared.txt");
        std::fs::write(&outside, b"original-length").unwrap();
        std::fs::hard_link(&outside, downloads.join("test/a")).unwrap();

        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::AdoptPartial(downloads.clone()),
        );
        options.run = RunPolicy::UntilComplete;
        let handle = session.admit(options).unwrap();
        let err = handle.join().await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(handle.recovery().is_none());
        assert_eq!(std::fs::read(&outside).unwrap(), b"original-length");
        assert!(!downloads.join("test/b.part").exists());
    }

    // 3) Exclusively locked existing file fails before recording binding.
    {
        let root = Temp::new();
        let downloads = root.0.join("downloads");
        std::fs::create_dir_all(downloads.join("test")).unwrap();
        let existing = downloads.join("test/a");
        std::fs::write(&existing, b"xx").unwrap();
        let held = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&existing)
            .unwrap();
        rustix::fs::flock(&held, rustix::fs::FlockOperation::NonBlockingLockExclusive).unwrap();

        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::AdoptPartial(downloads.clone()),
        );
        options.run = RunPolicy::UntilComplete;
        let handle = session.admit(options).unwrap();
        assert!(handle.join().await.is_err());
        assert!(
            handle.recovery().is_none(),
            "lock failure must occur before recording writable binding"
        );
        assert_eq!(std::fs::read(&existing).unwrap(), b"xx");
        assert!(!downloads.join("test/b.part").exists());
        drop(held);
    }

    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn engine_handle_set_tracker_tiers_adds_live_and_validates() {
    let tracker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", tracker.local_addr().unwrap());
    let (tx, mut rx) = mpsc::unbounded_channel();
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
    let torrent = seed_metainfo("x", b"abc", None);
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

    let err = handle
        .set_tracker_tiers(Some(vec![vec!["ftp://bad/announce".into()]]))
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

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

#[tokio::test]
async fn removing_slow_tracker_does_not_stall_peers_and_stop_retires_retained_trackers() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_url = format!("http://{}/announce", slow_listener.local_addr().unwrap());
        let fast_url = format!("http://{}/announce", fast_listener.local_addr().unwrap());
        let (tx, mut rx) = mpsc::unbounded_channel();

        // Slow tracker answers `started` immediately, then hangs forever on `stopped`.
        let slow_tx = tx.clone();
        let slow_task = tokio::spawn(async move {
            loop {
                let (socket, _) = slow_listener.accept().await.unwrap();
                let slow_tx = slow_tx.clone();
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    let mut line = String::new();
                    if socket.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let event = line
                        .split_whitespace()
                        .nth(1)
                        .and_then(|p| p.split_once('?'))
                        .and_then(|(_, q)| q.split('&').find_map(|p| p.strip_prefix("event=")))
                        .unwrap_or("none")
                        .to_owned();
                    loop {
                        line.clear();
                        if socket.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                    }
                    let _ = slow_tx.send(("slow", event.clone()));
                    if event == "stopped" {
                        std::future::pending::<()>().await;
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
                });
            }
        });

        let fast_tx = tx.clone();
        let fast_task = tokio::spawn(async move {
            loop {
                let (socket, _) = fast_listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                let event = line
                    .split_whitespace()
                    .nth(1)
                    .and_then(|p| p.split_once('?'))
                    .and_then(|(_, q)| q.split('&').find_map(|p| p.strip_prefix("event=")))
                    .unwrap_or("none")
                    .to_owned();
                loop {
                    line.clear();
                    if socket.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let _ = fast_tx.send(("fast", event));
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
        let torrent = seed_metainfo("x", b"abc", None);
        let meta = spill::engine::parse_owned(&torrent).unwrap();
        let key = meta.info_hash().wire_key();
        let session = Session::bind(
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
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Adopt(root.0.clone()),
        );
        options.run = RunPolicy::Persistent;
        options.diagnostics = true;
        options.settings.trackers = true;
        options.settings.pex = false;
        options.settings.announce_all_tiers = true;
        options.settings.tracker_tiers = Some(vec![vec![slow_url.clone()], vec![fast_url.clone()]]);
        let mut handle = session.admit(options).unwrap();
        handle.wait_complete().await.unwrap();

        let mut started = vec![rx.recv().await.unwrap(), rx.recv().await.unwrap()];
        started.sort();
        assert_eq!(
            started,
            [("fast", "started".into()), ("slow", "started".into())]
        );
        // Wait until the announcer has processed both `started` replies (registered = true).
        loop {
            if let Some(diag) = handle.snapshot().diagnostics
                && diag
                    .trackers
                    .iter()
                    .any(|t| t.url == slow_url && t.state == "Success")
                && diag
                    .trackers
                    .iter()
                    .any(|t| t.url == fast_url && t.state == "Success")
            {
                break;
            }
            assert!(handle.changed().await);
        }

        // Remove the slow tracker; its hung `stopped` announce must NOT stall peer service.
        handle.set_tracker_tiers(Some(vec![vec![fast_url]])).unwrap();
        assert_eq!(rx.recv().await.unwrap(), ("slow", "stopped".into()));

        // A peer must still be served well within 1s (far below the 5s tracker stop timeout).
        tokio::time::timeout(Duration::from_secs(1), async {
            let mut peer = TcpStream::connect(session.local_addr()).await.unwrap();
            raw::initiate(&mut peer, key, 61, false).await;
            raw::send(&mut peer, 2, &[]).await;
            raw::next(&mut peer, 1).await;
            raw::send(&mut peer, 6, &raw::request(0, 0, 3)).await;
            assert_eq!(&raw::next(&mut peer, 7).await[9..], b"abc");
        })
        .await
        .expect("removing a slow tracker must not stall peer I/O");

        // Stopping while `slow` is still hanging must still send `stopped` to retained `fast`.
        handle.request_stop();
        let fast_stopped = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if rx.recv().await.unwrap() == ("fast", "stopped".into()) {
                    break;
                }
            }
        })
        .await;
        assert!(
            fast_stopped.is_ok(),
            "retained tracker must still receive stopped when stopping during slow retirement"
        );
        handle.join().await.unwrap();
        session.shutdown().await.unwrap();
        slow_task.abort();
        fast_task.abort();
    })
    .await
    .expect("non-blocking tracker retirement and stop-safe cleanup");
}

#[tokio::test]
async fn reordering_tracker_tiers_mid_completion_routes_completed_to_unacknowledged_tier() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let a_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url_a = format!("http://{}/announce", a_listener.local_addr().unwrap());
        let url_b = format!("http://{}/announce", b_listener.local_addr().unwrap());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let b_allow_completed = Arc::new(AtomicBool::new(false));
        let a_completed_count = Arc::new(AtomicUsize::new(0));
        let b_completed_count = Arc::new(AtomicUsize::new(0));

        let tx_a = tx.clone();
        let a_comp = a_completed_count.clone();
        let task_a = tokio::spawn(async move {
            loop {
                let (socket, _) = a_listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                let event = line
                    .split_whitespace()
                    .nth(1)
                    .and_then(|p| p.split_once('?'))
                    .and_then(|(_, q)| q.split('&').find_map(|p| p.strip_prefix("event=")))
                    .unwrap_or("none")
                    .to_owned();
                loop {
                    line.clear();
                    if socket.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                if event == "completed" {
                    a_comp.fetch_add(1, Ordering::SeqCst);
                }
                let _ = tx_a.send(("a", event));
                let body = b"d8:intervali600e12:min intervali0e5:peers0:e";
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

        let tx_b = tx.clone();
        let b_allow = b_allow_completed.clone();
        let b_comp = b_completed_count.clone();
        let task_b = tokio::spawn(async move {
            loop {
                let (socket, _) = b_listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                let event = line
                    .split_whitespace()
                    .nth(1)
                    .and_then(|p| p.split_once('?'))
                    .and_then(|(_, q)| q.split('&').find_map(|p| p.strip_prefix("event=")))
                    .unwrap_or("none")
                    .to_owned();
                loop {
                    line.clear();
                    if socket.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let _ = tx_b.send(("b", event.clone()));
                if event == "started" {
                    // Hold B's `started` reply until the caller reorders tiers after A completes.
                    while !b_allow.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
                if event == "completed" {
                    b_comp.fetch_add(1, Ordering::SeqCst);
                }
                let body = b"d8:intervali600e12:min intervali0e5:peers0:e";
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
        let torrent = seed_metainfo("x", b"abc", None);
        let meta = spill::engine::parse_owned(&torrent).unwrap();
        let key = meta.info_hash().wire_key();
        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();
        let peer_task = tokio::spawn(async move {
            let (mut socket, _) = peer_listener.accept().await.unwrap();
            raw::accept(&mut socket, key, 72).await;
            raw::send(&mut socket, 5, &[0x80]).await;
            raw::send(&mut socket, 1, &[]).await;
            let req = raw::next(&mut socket, 6).await;
            raw::send(&mut socket, 7, &[&req[1..9], b"abc"].concat()).await;
            let _ = raw::next(&mut socket, 4).await;
        });

        let session = Session::bind(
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
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Open(root.0.clone()),
        );
        options.run = RunPolicy::UntilComplete;
        options.initial_peers = vec![peer_addr];
        options.settings.trackers = true;
        options.settings.pex = false;
        options.settings.announce_all_tiers = true;
        options.settings.tracker_tiers = Some(vec![vec![url_a.clone()], vec![url_b.clone()]]);
        let handle = session.admit(options).unwrap();

        // Wait for A to complete while B's initial `started` is still held in flight.
        loop {
            if rx.recv().await.unwrap() == ("a", "completed".into()) {
                break;
            }
        }
        assert_eq!(a_completed_count.load(Ordering::SeqCst), 1);
        assert_eq!(b_completed_count.load(Ordering::SeqCst), 0);

        // Swap tier order mid-completion: B moves to tier 0, A moves to tier 1.
        handle
            .set_tracker_tiers(Some(vec![vec![url_b], vec![url_a]]))
            .unwrap();
        // Release B's `started` reply so B can immediately announce `completed`.
        b_allow_completed.store(true, Ordering::SeqCst);

        handle.outcome().await.require_complete().unwrap();
        assert_eq!(
            b_completed_count.load(Ordering::SeqCst),
            1,
            "unacknowledged tracker B must receive completed after swapping tiers"
        );
        assert_eq!(
            a_completed_count.load(Ordering::SeqCst),
            1,
            "already-acknowledged tracker A must not receive a duplicate completed"
        );

        session.shutdown().await.unwrap();
        peer_task.abort();
        task_a.abort();
        task_b.abort();
    })
    .await
    .expect("reordering tracker tiers mid-completion routes completed accurately");
}

#[tokio::test]
async fn interrupted_adopt_partial_resumes_and_normal_recovery_stays_strict() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let bytes = two_file_v1_metainfo(4, b"aaaa", b"bbbb", None);
        let meta = spill::engine::parse_owned(&bytes).unwrap();

        let seed_root = Temp::new();
        std::fs::create_dir_all(seed_root.0.join("test")).unwrap();
        std::fs::write(seed_root.0.join("test/a"), b"aaaa").unwrap();
        std::fs::write(seed_root.0.join("test/b"), b"bbbb").unwrap();

        let seeder = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut seed_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Adopt(seed_root.0.clone()),
        );
        seed_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let seed_handle = seeder.admit(seed_opts).unwrap();
        seed_handle.wait_complete().await.unwrap();

        let leecher = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();

        let root = Temp::new();
        let downloads = root.0.join("downloads");
        std::fs::create_dir_all(downloads.join("test")).unwrap();
        std::fs::write(downloads.join("test/a"), b"xx").unwrap();

        // Simulate crash right after recording the writable adopt_partial binding
        // and before finish_adopt_partial resizes or creates payload files.
        let captured_pending: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let pending_sink = captured_pending.clone();
        let mut interrupted_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::AdoptPartial(downloads.clone()),
        );
        interrupted_opts.run = RunPolicy::UntilComplete;
        interrupted_opts.persistence = Persistence {
            binding: Some(Box::new(move |binding| {
                *pending_sink.lock().unwrap() = Some(serde_json::to_string(&binding).unwrap());
                Err(std::io::Error::other("simulated crash before resize"))
            })),
            ..Default::default()
        };
        let interrupted_handle = leecher.admit(interrupted_opts).unwrap();
        assert!(interrupted_handle.join().await.is_err());
        let pending_json = captured_pending
            .lock()
            .unwrap()
            .clone()
            .expect("pending binding must be recorded before resize");
        assert!(pending_json.contains("\"adopt_partial\":true"));
        assert_eq!(std::fs::read(downloads.join("test/a")).unwrap(), b"xx");
        assert!(!downloads.join("test/b").exists());
        assert!(!downloads.join("test/b.part").exists());

        // Restarting via ordinary Destination::Recover with the persisted pending binding
        // must finish adoption, finalize the binding, and download missing pieces.
        let pending_binding: DestinationBinding = serde_json::from_str(&pending_json).unwrap();
        let captured_final: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let final_sink = captured_final.clone();
        let mut resume_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Recover {
                root: downloads.clone(),
                state: RecoveryState {
                    binding: pending_binding.clone(),
                    resume: None,
                    completed_announces: Vec::new(),
                },
            },
        );
        resume_opts.run = RunPolicy::UntilComplete;
        resume_opts.initial_peers = vec![seeder.local_addr()];
        resume_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        resume_opts.persistence = Persistence {
            binding: Some(Box::new(move |binding| {
                *final_sink.lock().unwrap() = Some(serde_json::to_string(&binding).unwrap());
                Ok(())
            })),
            ..Default::default()
        };
        let resume_handle = leecher.admit(resume_opts).unwrap();
        resume_handle.outcome().await.require_complete().unwrap();
        assert_eq!(std::fs::read(downloads.join("test/a")).unwrap(), b"aaaa");
        assert_eq!(std::fs::read(downloads.join("test/b")).unwrap(), b"bbbb");

        let final_json = captured_final
            .lock()
            .unwrap()
            .clone()
            .expect("finalized binding must be persisted once adoption finishes");
        assert!(
            !final_json.contains("adopt_partial"),
            "finalized binding must clear adopt_partial flag: {final_json}"
        );
        let final_binding: DestinationBinding = serde_json::from_str(&final_json).unwrap();

        // Once finalized, normal recovery remains strict and rejects truncated files.
        std::fs::write(downloads.join("test/a"), b"xx").unwrap();
        let mut strict_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Recover {
                root: downloads.clone(),
                state: RecoveryState {
                    binding: final_binding,
                    resume: None,
                    completed_announces: Vec::new(),
                },
            },
        );
        strict_opts.run = RunPolicy::UntilComplete;
        let strict_handle = leecher.admit(strict_opts).unwrap();
        assert!(strict_handle.join().await.is_err());
        assert_eq!(std::fs::read(downloads.join("test/a")).unwrap(), b"xx");

        // Even with a pending binding, recovery after a resume checkpoint stays strict.
        let mut post_checkpoint_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Recover {
                root: downloads.clone(),
                state: RecoveryState {
                    binding: pending_binding,
                    resume: Some(vec![0]),
                    completed_announces: Vec::new(),
                },
            },
        );
        post_checkpoint_opts.run = RunPolicy::UntilComplete;
        let post_checkpoint_handle = leecher.admit(post_checkpoint_opts).unwrap();
        assert!(post_checkpoint_handle.join().await.is_err());
        assert_eq!(std::fs::read(downloads.join("test/a")).unwrap(), b"xx");

        leecher.shutdown().await.unwrap();
        seeder.shutdown().await.unwrap();
    })
    .await
    .expect("interrupted adopt_partial resumes and normal recovery stays strict");
}

#[tokio::test]
async fn removing_and_readding_tracker_serializes_stopped_before_started() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let release_stop = Arc::new(AtomicBool::new(false));
        let release_flag = release_stop.clone();

        let server = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let tx = tx.clone();
                let release_flag = release_flag.clone();
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    let mut line = String::new();
                    if socket.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let event = line
                        .split_whitespace()
                        .nth(1)
                        .and_then(|p| p.split_once('?'))
                        .and_then(|(_, q)| q.split('&').find_map(|p| p.strip_prefix("event=")))
                        .unwrap_or("none")
                        .to_owned();
                    loop {
                        line.clear();
                        if socket.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                    }
                    let _ = tx.send(event.clone());
                    if event == "stopped" {
                        while !release_flag.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                    let body = b"d8:intervali600e12:min intervali0e5:peers0:e";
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
                });
            }
        });

        let root = Temp::new();
        std::fs::write(root.0.join("x"), b"abc").unwrap();
        let torrent = seed_metainfo("x", b"abc", None);
        let meta = spill::engine::parse_owned(&torrent).unwrap();
        let key = meta.info_hash().wire_key();
        let session = Session::bind(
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
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Adopt(root.0.clone()),
        );
        options.run = RunPolicy::Persistent;
        options.diagnostics = true;
        options.settings.trackers = true;
        options.settings.pex = false;
        options.settings.tracker_tiers = Some(vec![vec![url.clone()]]);
        let mut handle = session.admit(options).unwrap();
        handle.wait_complete().await.unwrap();

        assert_eq!(rx.recv().await.unwrap(), "started");
        loop {
            if let Some(diag) = handle.snapshot().diagnostics
                && diag
                    .trackers
                    .iter()
                    .any(|t| t.url == url && t.state == "Success")
            {
                break;
            }
            assert!(handle.changed().await);
        }

        // Remove the tracker (triggers held `stopped`) and immediately re-add the same URL.
        handle.set_tracker_tiers(Some(vec![])).unwrap();
        assert_eq!(rx.recv().await.unwrap(), "stopped");
        handle.set_tracker_tiers(Some(vec![vec![url]])).unwrap();

        // Waiting for `stopped` to finish must not block peer I/O.
        tokio::time::timeout(Duration::from_secs(1), async {
            let mut peer = TcpStream::connect(session.local_addr()).await.unwrap();
            raw::initiate(&mut peer, key, 62, false).await;
            raw::send(&mut peer, 2, &[]).await;
            raw::next(&mut peer, 1).await;
            raw::send(&mut peer, 6, &raw::request(0, 0, 3)).await;
            assert_eq!(&raw::next(&mut peer, 7).await[9..], b"abc");
        })
        .await
        .expect("serializing tracker stop/start must not block peer I/O");

        // No `started` may fire while `stopped` for the same URL is still in flight.
        assert!(
            tokio::time::timeout(Duration::from_millis(250), rx.recv())
                .await
                .is_err(),
            "re-added tracker must wait for its in-flight stopped announce before sending started"
        );

        // Once `stopped` finishes, `started` must fire immediately.
        release_stop.store(true, Ordering::SeqCst);
        let next_event = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("started must fire once stopped finishes")
            .unwrap();
        assert_eq!(next_event, "started");

        handle.stop().await.unwrap();
        session.shutdown().await.unwrap();
        server.abort();
    })
    .await
    .expect("removing and re-adding tracker serializes stopped before started");
}

#[tokio::test]
async fn metadata_resolves_past_three_held_dials_and_releases_permits() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let seed_root = Temp::new();
        let payload = vec![0x5Au8; 32 * 1024];
        std::fs::write(seed_root.0.join("blob"), &payload).unwrap();
        let bytes = seed_metainfo("blob", &payload, None);
        let meta = spill::engine::parse_owned(&bytes).unwrap();

        let seeder = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut seed_opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Adopt(seed_root.0.clone()),
        );
        seed_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let seed_handle = seeder.admit(seed_opts).unwrap();
        seed_handle.wait_complete().await.unwrap();

        // Three silent UDP sockets hold uTP dials in flight for the full 3s uTP timeout.
        let mut held_sockets = Vec::new();
        let mut contacts = Vec::new();
        for _ in 0..3 {
            let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            contacts.push(udp.local_addr().unwrap());
            held_sockets.push(udp);
        }
        contacts.push(seeder.local_addr());
        let (tracker_url, tracker_task) = crate::metadata_peer::tracker(&contacts).await;

        let inspector = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: true,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let magnet = Magnet::parse(
            &format!(
                "magnet:?xt=urn:btih:{}&tr={tracker_url}",
                meta.info_hash().v1().unwrap()
            ),
            Default::default(),
        )
        .unwrap();
        let handle = inspector
            .inspect(
                magnet,
                Profile::default(),
                TorrentSettings {
                    dht: false,
                    pex: false,
                    web_seeds: false,
                    ..Default::default()
                },
            )
            .unwrap();

        // Must resolve well before the 3s uTP timeout on the three held dials expires.
        let resolved = tokio::time::timeout(Duration::from_millis(2000), handle.wait_metadata())
            .await
            .expect("metadata must dial past three held dials without waiting for 3s uTP timeouts")
            .unwrap();
        assert_eq!(resolved.info_hash(), meta.info_hash());
        assert!(handle.outcome().await.cleanup_complete);
        assert_eq!(
            inspector.network_status().await.pending_dials,
            0,
            "all pending dial permits must be returned after cleanup"
        );

        drop(held_sockets);
        tracker_task.abort();
        inspector.shutdown().await.unwrap();
        seeder.shutdown().await.unwrap();
    })
    .await
    .expect("metadata resolves past three held dials and releases permits");
}

#[tokio::test]
async fn metadata_disconnects_silent_post_handshake_peers_after_advertisement_deadline() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let seed_root = Temp::new();
        let payload = vec![0x33u8; 16 * 1024];
        std::fs::write(seed_root.0.join("sample"), &payload).unwrap();
        let bytes = seed_metainfo("sample", &payload, None);
        let meta = spill::engine::parse_owned(&bytes).unwrap();
        let key = meta.info_hash().wire_key();

        let seeder = Session::bind(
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
            Destination::Adopt(seed_root.0.clone()),
        );
        seed_opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let seed_handle = seeder.admit(seed_opts).unwrap();
        seed_handle.wait_complete().await.unwrap();

        // Three silent peers complete the BitTorrent handshake with extensions enabled,
        // send unrelated Choke frames periodically, and never advertise ut_metadata.
        let (accepted_tx, mut accepted_rx) = mpsc::unbounded_channel();
        let mut silent_addrs = Vec::new();
        let mut silent_tasks = Vec::new();
        for idx in 0u8..3 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            silent_addrs.push(listener.local_addr().unwrap());
            let tx = accepted_tx.clone();
            silent_tasks.push(tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                raw::accept(&mut socket, key, 80 + idx).await;
                let _ = tx.send(idx);
                // Keep sending unrelated Choke frames every 2s to prove they do not
                // reset the 10s advertisement deadline.
                let mut ticker = tokio::time::interval(Duration::from_secs(2));
                loop {
                    ticker.tick().await;
                    let frame = [0, 0, 0, 1, 0];
                    if socket.write_all(&frame).await.is_err() {
                        break;
                    }
                }
            }));
        }

        let dl_root = Temp::new();
        let leecher = Session::bind(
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
        let magnet = Magnet::parse(
            &format!("magnet:?xt=urn:btih:{}", meta.info_hash().v1().unwrap()),
            Default::default(),
        )
        .unwrap();
        let mut options = TorrentOptions::new(
            TorrentSource::Magnet(magnet),
            Destination::Open(dl_root.0.clone()),
        );
        options.run = RunPolicy::UntilComplete;
        options.diagnostics = true;
        options.initial_peers = silent_addrs;
        options.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let handle = leecher.admit(options).unwrap();

        // Wait for all 3 silent peers to occupy the 3 metadata peer slots.
        for _ in 0..3 {
            accepted_rx.recv().await.unwrap();
        }
        // Now supply the real seeder; it can only attach once a silent peer times out at 10s.
        handle.add_peers(&[seeder.local_addr()]).unwrap();

        let started = tokio::time::Instant::now();
        let resolved = tokio::time::timeout(Duration::from_secs(16), handle.wait_metadata())
            .await
            .expect("silent post-handshake peers must time out at 10s, well before 30s")
            .unwrap();
        assert_eq!(resolved.info_hash(), meta.info_hash());
        assert!(
            started.elapsed() >= Duration::from_secs(9),
            "should have waited for the 10s advertisement deadline, elapsed={:?}",
            started.elapsed()
        );
        assert_eq!(
            handle
                .snapshot()
                .diagnostics
                .and_then(|d| d.metadata_error.clone())
                .as_deref(),
            Some("metadata peer advertisement timeout")
        );
        handle.outcome().await.require_complete().unwrap();

        for task in silent_tasks {
            task.abort();
        }
        leecher.shutdown().await.unwrap();
        seeder.shutdown().await.unwrap();
    })
    .await
    .expect("silent post-handshake peers disconnect after 10s advertisement deadline");
}

#[tokio::test]
async fn bep31_retry_in_disables_never_and_honors_minute_delay() {
    tokio::time::timeout(Duration::from_secs(15), async {
        async fn serve_failure(
            status: &'static str,
            body: &'static [u8],
        ) -> (String, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/announce", listener.local_addr().unwrap());
            let task = tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut socket = BufReader::new(socket);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if socket.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                    }
                    let mut socket = socket.into_inner();
                    let _ = socket
                        .write_all(
                            format!(
                                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                    let _ = socket.write_all(body).await;
                }
            });
            (url, task)
        }

        let (never_200_url, never_200_task) = serve_failure(
            "200 OK",
            b"d14:failure reason12:unregistered8:intervali999999999999e8:retry in5:nevere",
        )
        .await;
        let (delay_503_url, delay_503_task) = serve_failure(
            "503 Service Unavailable",
            b"d14:failure reason10:overloaded8:retry in2:10e",
        )
        .await;
        let (zero_503_url, zero_503_task) = serve_failure(
            "503 Service Unavailable",
            b"d14:failure reason4:busy8:retry in1:0e",
        )
        .await;
        let (never_503_url, never_503_task) = serve_failure(
            "503 Service Unavailable",
            b"d14:failure reason4:gone8:retry in5:nevere",
        )
        .await;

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
        options.settings = TorrentSettings {
            trackers: true,
            tracker_tiers: Some(vec![
                vec![never_200_url.clone()],
                vec![delay_503_url.clone()],
                vec![zero_503_url.clone()],
                vec![never_503_url.clone()],
            ]),
            announce_all_tiers: true,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let mut handle = session.admit(options).unwrap();
        let statuses = loop {
            if let Some(diag) = &handle.snapshot().diagnostics {
                let found: Vec<_> = [&never_200_url, &delay_503_url, &zero_503_url, &never_503_url]
                    .into_iter()
                    .filter_map(|url| diag.trackers.iter().find(|t| &t.url == url).cloned())
                    .collect();
                if found.len() == 4 && found.iter().all(|t| t.failures >= 1) {
                    break found;
                }
            }
            assert!(handle.changed().await);
        };
        // HTTP 200 "never" with oversized secondary interval still disables the tracker.
        assert_eq!(statuses[0].next_announce_ms, None);
        assert_eq!(statuses[0].error.as_deref(), Some("unregistered"));
        // Non-200 positive minute retry in extends retry wait to ~10 minutes.
        let delay_ms = statuses[1].next_announce_ms.expect("scheduled 503 retry");
        assert!(
            (540_000..=610_000).contains(&delay_ms),
            "expected ~10m BEP 31 retry delay, got {delay_ms}ms"
        );
        // Non-200 zero-minute retry in is ignored, falling back to normal ~17s backoff.
        let zero_ms = statuses[2].next_announce_ms.expect("scheduled zero retry");
        assert!(
            zero_ms <= 25_000,
            "expected normal first-failure backoff for zero-minute retry in, got {zero_ms}ms"
        );
        // Non-200 "never" disables the tracker.
        assert_eq!(statuses[3].next_announce_ms, None);
        assert_eq!(statuses[3].error.as_deref(), Some("gone"));

        handle.stop().await.unwrap();
        session.shutdown().await.unwrap();
        for task in [never_200_task, delay_503_task, zero_503_task, never_503_task] {
            task.abort();
        }
    })
    .await
    .expect("BEP 31 retry in test");
}

#[tokio::test]
async fn sequential_and_first_last_piece_priority_order_and_live_toggle() {
    tokio::time::timeout(Duration::from_secs(20), async {
        // Unaligned file boundary mid-piece 3:
        // File A = 3 * 16KiB + 4KiB (pieces 0..=3, edges 0 & 3)
        // File B = 3 * 16KiB + 12KiB (pieces 3..=6, edges 3 & 6)
        let piece_len = 16 * 1024;
        let file_a: Vec<u8> = (0..3 * piece_len + 4096).map(|i| (i % 251) as u8).collect();
        let file_b: Vec<u8> = (0..3 * piece_len + 12288)
            .map(|i| ((i + 7) % 251) as u8)
            .collect();
        let mut combined = Vec::with_capacity(file_a.len() + file_b.len());
        combined.extend_from_slice(&file_a);
        combined.extend_from_slice(&file_b);
        let bytes = two_file_v1_metainfo(piece_len, &file_a, &file_b, None);
        let meta = spill::engine::parse_owned(&bytes).unwrap();
        let key = meta.info_hash().wire_key();

        let session = Session::bind(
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

        // 1) Admission-time sequential + prioritize_first_last with unaligned boundary piece 3:
        //    High file B (pieces 3..=6): edges [3, 6], middle [4, 5];
        //    Normal file A remaining (pieces 0..=2): edge [0], middle [1, 2].
        let root = Temp::new();
        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta.clone()),
            Destination::Open(root.0.clone()),
        );
        options.run = RunPolicy::Persistent;
        options.initial_peers = vec![peer_listener.local_addr().unwrap()];
        options.settings = TorrentSettings {
            file_priorities: vec![FilePriority::Normal, FilePriority::High],
            sequential: true,
            prioritize_first_last: true,
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let handle = session.admit(options).unwrap();
        let (mut socket, _) = peer_listener.accept().await.unwrap();
        raw::accept(&mut socket, key, 61).await;
        raw::send(&mut socket, 5, &[0xfe]).await;
        raw::send(&mut socket, 1, &[]).await;

        let mut requested = Vec::new();
        let mut blocks = 0usize;
        while blocks < 8 {
            let frame = raw::read_frame(&mut socket).await.unwrap();
            if frame.len() == 13 && frame[0] == 6 {
                let index = u32::from_be_bytes(frame[1..5].try_into().unwrap());
                let begin = u32::from_be_bytes(frame[5..9].try_into().unwrap()) as usize;
                let len = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
                if requested.last() != Some(&index) {
                    requested.push(index);
                }
                blocks += 1;
                let start = index as usize * piece_len + begin;
                raw::send(
                    &mut socket,
                    7,
                    &[&frame[1..9], &combined[start..start + len]].concat(),
                )
                .await;
            }
        }
        assert_eq!(requested, vec![3, 6, 4, 5, 0, 1, 2]);
        handle.wait_complete().await.unwrap();
        handle.stop().await.unwrap();
        assert_eq!(
            handle.set_sequential(false).unwrap_err().kind(),
            std::io::ErrorKind::NotConnected
        );
        assert_eq!(
            handle.set_prioritize_first_last(false).unwrap_err().kind(),
            std::io::ErrorKind::NotConnected
        );
        assert_eq!(
            handle.set_picking_policy(false, false).unwrap_err().kind(),
            std::io::ErrorKind::NotConnected
        );
        drop(socket);

        // 2) Live enabling of both sequential and prioritize_first_last:
        //    Download File A (pieces 0..=3, including 2-block boundary piece 3), then enable
        //    picking policy live and unskip File B; File B's last piece (6) must precede [4, 5].
        let root2 = Temp::new();
        let peer_listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Open(root2.0.clone()),
        );
        options.run = RunPolicy::Persistent;
        options.initial_peers = vec![peer_listener2.local_addr().unwrap()];
        options.settings = TorrentSettings {
            file_priorities: vec![FilePriority::Normal, FilePriority::Skip],
            sequential: false,
            prioritize_first_last: false,
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let handle = session.admit(options).unwrap();
        let (mut socket, _) = peer_listener2.accept().await.unwrap();
        raw::accept(&mut socket, key, 62).await;
        raw::send(&mut socket, 5, &[0xfe]).await;
        raw::send(&mut socket, 1, &[]).await;

        let mut served_a = 0usize;
        while served_a < 5 {
            let frame = raw::read_frame(&mut socket).await.unwrap();
            if frame.len() == 13 && frame[0] == 6 {
                let index = u32::from_be_bytes(frame[1..5].try_into().unwrap());
                let begin = u32::from_be_bytes(frame[5..9].try_into().unwrap()) as usize;
                let len = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
                assert!((0..4).contains(&index));
                served_a += 1;
                let start = index as usize * piece_len + begin;
                raw::send(
                    &mut socket,
                    7,
                    &[&frame[1..9], &combined[start..start + len]].concat(),
                )
                .await;
            }
        }
        handle.wait_complete().await.unwrap();
        handle.set_picking_policy(true, true).unwrap();
        handle
            .set_file_priorities(&[FilePriority::Normal, FilePriority::Normal])
            .unwrap();

        let mut requested_b = Vec::new();
        while requested_b.len() < 3 {
            let frame = raw::read_frame(&mut socket).await.unwrap();
            if frame.len() == 13 && frame[0] == 6 {
                let index = u32::from_be_bytes(frame[1..5].try_into().unwrap());
                let begin = u32::from_be_bytes(frame[5..9].try_into().unwrap()) as usize;
                let len = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
                requested_b.push(index);
                let start = index as usize * piece_len + begin;
                raw::send(
                    &mut socket,
                    7,
                    &[&frame[1..9], &combined[start..start + len]].concat(),
                )
                .await;
            }
        }
        assert_eq!(requested_b, vec![6, 4, 5]);
        handle.stop().await.unwrap();
        session.shutdown().await.unwrap();
    })
    .await
    .expect("sequential and first/last piece priority test");
}

#[tokio::test]
async fn configurable_upload_slots_enforces_cap_and_supports_unchoke_all() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let seed_root = Temp::new();
        let payload = vec![0x5Au8; 16 * 1024];
        std::fs::write(seed_root.0.join("data"), &payload).unwrap();
        let meta = spill::engine::parse_owned(&seed_metainfo("data", &payload, None)).unwrap();
        let key = meta.info_hash().wire_key();

        for (upload_slots, peer_count, expected_unchoked) in
            [(Some(1), 3usize, 1usize), (None, 10, 10)]
        {
            let seeder = Session::bind(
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
            let mut options = TorrentOptions::new(
                TorrentSource::Metainfo(meta.clone()),
                Destination::Adopt(seed_root.0.clone()),
            );
            options.diagnostics = true;
            options.profile = Profile {
                peers: 20,
                upload_slots,
                ..Profile::default()
            };
            options.settings = TorrentSettings {
                trackers: false,
                dht: false,
                pex: false,
                web_seeds: false,
                ..Default::default()
            };
            let mut handle = seeder.admit(options).unwrap();
            handle.wait_complete().await.unwrap();

            let mut peers = Vec::with_capacity(peer_count);
            for i in 0..peer_count {
                let mut peer = TcpStream::connect(seeder.local_addr()).await.unwrap();
                raw::initiate(&mut peer, key, (100 + i) as u8, false).await;
                // Consume initial bitfield/HaveAll, then signal Interested.
                let _ = raw::read_frame(&mut peer).await.unwrap();
                raw::send(&mut peer, 2, &[]).await;
                peers.push(peer);
            }

            let unchoked = loop {
                if let Some(diag) = &handle.snapshot().diagnostics
                    && diag.peers.len() == peer_count
                    && diag.peers.iter().all(|p| p.detail.remote_interested)
                {
                    let granted = diag.peers.iter().filter(|p| p.detail.upload_slot).count();
                    if granted == expected_unchoked {
                        break granted;
                    }
                }
                assert!(handle.changed().await);
            };
            assert_eq!(unchoked, expected_unchoked);

            // For UnchokeAll, also verify every peer receives an actual Unchoke frame.
            if upload_slots.is_none() {
                for peer in &mut peers {
                    raw::next(peer, 1).await;
                }
            }

            drop(peers);
            handle.stop().await.unwrap();
            seeder.shutdown().await.unwrap();
        }
    })
    .await
    .expect("configurable upload slots test");
}
