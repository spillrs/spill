use crate::common::{Daemon, DaemonConfig, WebSeed, metainfo, multifile_metainfo};
use crate::payload::Temp;
use serde_json::json;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[tokio::test]
async fn more_than_sixty_four_seeds_remain_reachable() {
    use crate::v2_peer as raw;
    use spill::engine::parse_owned;
    tokio::time::timeout(Duration::from_secs(20), async {
        let root = Temp::new();
        let downloads = root.0.join("downloads");
        std::fs::create_dir(&downloads).unwrap();
        let cfg = DaemonConfig {
            active_seeds: 65,
            session_peers: Some(4),
            ..Default::default()
        };
        let mut daemon = Daemon::start(&root.0, cfg).await;
        let mut keys = Vec::new();
        let mut ids = Vec::new();
        for index in 0..65 {
            let name = format!("seed-{index}");
            let bytes = crate::payload::seed_metainfo(&name, b"abc", None);
            std::fs::write(downloads.join(name), b"abc").unwrap();
            keys.push(parse_owned(&bytes).unwrap().info_hash().wire_key());
            let id = daemon.add(&bytes, None).await;
            daemon.state(&id, "seeding").await;
            ids.push(id);
        }
        daemon.stop().await;
        let mut daemon = Daemon::start_config(&root.0).await;
        daemon.state(&ids[64], "seeding").await;
        let health = daemon.call(json!({"op":"health"})).await;
        assert_eq!(health["running"], 65);
        for index in [64, 0] {
            let mut peer = tokio::net::TcpStream::connect(health["listen"].as_str().unwrap())
                .await
                .unwrap();
            raw::initiate(&mut peer, keys[index], 101, false).await;
            raw::send(&mut peer, 2, &[]).await;
            raw::next(&mut peer, 1).await;
            raw::send(&mut peer, 6, &raw::request(0, 0, 3)).await;
            assert_eq!(&raw::next(&mut peer, 7).await[9..], b"abc");
        }
        daemon.stop().await;
    })
    .await
    .expect("online seed inventory and peer reads");
}

#[tokio::test]
async fn temporary_destination_failure_retries_after_the_directory_is_restored() {
    use base64::{Engine, prelude::BASE64_STANDARD};
    tokio::time::timeout(Duration::from_secs(20), async {
        let root = Temp::new();
        let output = root.0.join("destination");
        std::fs::create_dir(&output).unwrap();
        let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
        let added = daemon.call(json!({"op":"add", "metainfo":BASE64_STANDARD.encode(metainfo(None)), "output_dir":output, "paused":true})).await;
        let id = added["id"].as_str().unwrap();
        std::fs::remove_dir(&output).unwrap();
        std::fs::write(&output, b"not a directory").unwrap();
        daemon.call(json!({"op":"resume", "id":id})).await;
        let failed = daemon.failed(id).await;
        assert_eq!(failed["state"], "retrying");
        assert_eq!(failed["intent"], "run");
        assert_eq!(failed["last_error"], "output is not a directory");
        assert!(failed["retry_at"].as_u64().unwrap() > 0);
        std::fs::remove_file(&output).unwrap();
        std::fs::create_dir(&output).unwrap();
        std::fs::write(output.join("x"), b"abc").unwrap();
        let seeded = loop {
            let row = daemon.call(json!({"op":"get", "id":id})).await;
            if row["state"] == "seeding" && row["last_error"].is_null() { break row; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(seeded["last_error"].is_null());
        assert_eq!(seeded["retry_at"], 0);
        daemon.stop().await;
    }).await.expect("transient filesystem failure retries without manual resume");
}

#[tokio::test]
async fn multi_block_download_and_parallel_recheck_preserve_piece_membership() {
    use sha1::{Digest, Sha1};
    let root = Temp::new();
    // Multiple pieces, each spanning several peer blocks, exercise queued write
    // batches and their hash barriers rather than just single-block transfers.
    const PIECE_LEN: usize = 128 * 1024;
    // Nine pieces exceed the four-job limit; full pieces span multiple hash
    // chunks and the final piece is short.
    let payload: Vec<u8> = (0..8 * PIECE_LEN + 37)
        .map(|i| ((i / 16384) ^ i) as u8)
        .collect();
    let mut source = WebSeed::files(&[("/payload", &payload)], false).await;
    source.url.push_str("payload");
    let mut bytes = format!(
        "d8:url-list{}:{}4:infod6:lengthi{}e4:name1:x12:piece lengthi{PIECE_LEN}e6:pieces{}:",
        source.url.len(),
        source.url,
        payload.len(),
        payload.len().div_ceil(PIECE_LEN) * 20,
    )
    .into_bytes();
    for piece in payload.chunks(PIECE_LEN) {
        bytes.extend_from_slice(&Sha1::digest(piece));
    }
    bytes.extend_from_slice(b"ee");
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    let id = daemon.add(&bytes, None).await;
    let row = daemon.state(&id, "seeding").await;
    assert_eq!(row["verified_bytes"], payload.len());
    // The merged bandwidth module must throttle both core request admission and
    // transport writes, including wakeups after the initial burst is exhausted.
    daemon
        .call(json!({"op":"set","id":id,"values":{"upload_limit":1048576}}))
        .await;
    daemon.state(&id, "seeding").await;
    // Exercise both the peer and writer readiness paths with simultaneous TCP
    // leechers and more blocks than one outbound queue can hold.
    let profile = spill::engine::profile::Profile {
        peers: 1,
        write_queue_bytes: 2 * spill::engine::profile::BLOCK_LEN as usize,
        ..Default::default()
    };
    let meta = spill::engine::parse_owned(&bytes).unwrap();
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .parse::<std::net::SocketAddr>()
        .unwrap();
    let started = tokio::time::Instant::now();
    let mut downloads = tokio::task::JoinSet::new();
    for diagnostics in [false, true] {
        let meta = meta.clone();
        downloads.spawn(async move {
            let output = Temp::new();
            let session = spill::engine::session::Session::bind(
                spill::engine::session::NetworkOptions {
                    listen: "127.0.0.1:0".parse().unwrap(),
                    allow_local_network: true,
                    ..Default::default()
                },
                spill::engine::session::Limits {
                    torrents: 1,
                    peers: 1,
                    payload_bytes: profile.write_queue_bytes,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            use spill::engine::torrent::{Destination, TorrentOptions, TorrentSource};
            let mut options = TorrentOptions::new(
                TorrentSource::Metainfo(meta),
                Destination::Open(output.0.clone()),
            );
            options.profile = profile;
            options.settings = spill::engine::settings::TorrentSettings {
                trackers: false,
                dht: false,
                pex: false,
                web_seeds: false,
                download_limit: 512 * 1024,
                ..Default::default()
            };
            options.initial_peers = vec![address];
            options.diagnostics = diagnostics;
            let mut observer = session.admit(options).unwrap();
            assert_eq!(observer.snapshot().diagnostics.is_some(), diagnostics);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !observer.snapshot().progress.completed {
                    assert!(
                        observer.changed().await,
                        "TCP torrent stopped before completion"
                    );
                }
            })
            .await
            .expect("TCP download progress");
            session.shutdown().await.unwrap();
            let snapshot = observer.snapshot();
            assert!(snapshot.progress.joined && snapshot.progress.completed);
            assert_eq!(
                snapshot.progress.verified_bytes,
                snapshot.progress.total_bytes
            );
            assert!(snapshot.progress.download_bytes_per_second.is_finite());
            assert!(snapshot.progress.upload_bytes_per_second.is_finite());
            assert_eq!(snapshot.diagnostics.is_some(), diagnostics);
            assert_eq!(&*snapshot.progress.verified_piece_map, &[true; 9]);
            std::fs::read(output.0.join("x")).unwrap()
        });
    }
    while let Some(download) = downloads.join_next().await {
        assert_eq!(download.unwrap(), payload);
    }
    assert!(
        started.elapsed() >= Duration::from_millis(500),
        "payload budgets must outlive the initial burst"
    );
    daemon.stop().await;
    assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), payload);
    let hits = source.hits.load(Ordering::Relaxed);
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    daemon.state(&id, "seeding").await;
    assert_eq!(source.hits.load(Ordering::Relaxed), hits);
    daemon.call(json!({"op":"pause","id":id})).await;
    daemon.state(&id, "paused").await;
    let mut damaged = payload.clone();
    damaged[PIECE_LEN + 17] ^= 0xff;
    *damaged.last_mut().unwrap() ^= 0xff;
    std::fs::write(root.0.join("downloads/x"), damaged).unwrap();
    daemon.call(json!({"op":"recheck","id":id})).await;
    let row = daemon.state(&id, "paused").await;
    assert_eq!(row["verified_bytes"], 7 * PIECE_LEN);
    assert_eq!(
        source.hits.load(Ordering::Relaxed),
        hits,
        "recheck must not download"
    );
    let db = rusqlite::Connection::open(root.0.join("state/catalog.sqlite")).unwrap();
    let resume: Vec<u8> = db
        .query_row("SELECT resume FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        spill::protocol::resume::resume_piece_map(&meta, &resume).unwrap(),
        [true, false, true, true, true, true, true, true, false]
    );
    daemon.call(json!({"op":"resume","id":id})).await;
    let row = daemon.state(&id, "seeding").await;
    assert_eq!(row["verified_bytes"], payload.len());
    daemon.stop().await;
    assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), payload);
}

#[tokio::test]
async fn recheck_completion_controls_download_and_seed_admission() {
    let root = Temp::new();
    let source = WebSeed::new().await;
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    let id = daemon.add(&metainfo(Some(&source.url)), None).await;
    daemon.state(&id, "seeding").await;
    daemon
        .call(json!({"op":"set","id":id,"values":{"web_seeds":false}}))
        .await;
    daemon.call(json!({"op":"pause","id":id})).await;
    std::fs::write(root.0.join("downloads/x"), b"xbc").unwrap();
    daemon.call(json!({"op":"recheck","id":id})).await;
    let row = daemon.state(&id, "paused").await;
    assert_eq!(row["verified_bytes"], 0);
    let db = rusqlite::Connection::open(root.0.join("state/catalog.sqlite")).unwrap();
    let complete: bool = db
        .query_row("SELECT complete FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert!(!complete);
    daemon.call(json!({"op":"resume","id":id})).await;
    daemon.state(&id, "downloading").await;
    daemon.call(json!({"op":"pause","id":id})).await;
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    daemon.call(json!({"op":"recheck","id":id})).await;
    let row = daemon.state(&id, "paused").await;
    assert_eq!(row["verified_bytes"], 3);
    let complete: bool = db
        .query_row("SELECT complete FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert!(complete);
    daemon.stop().await;

    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            active_downloads: 0,
            ..Default::default()
        },
    )
    .await;
    daemon.call(json!({"op":"resume","id":id})).await;
    daemon.state(&id, "seeding").await;
    daemon.stop().await;
}

#[tokio::test]
async fn directory_conflicts_are_rejected_without_claiming_payload_paths() {
    let root = Temp::new();
    let source = WebSeed::files(&[("/test/a", b"abc"), ("/test/b", b"def")], false).await;
    let bytes = multifile_metainfo(&source.url, &[("a", b"abc", false), ("b", b"def", false)]);
    for retry in [false, true] {
        let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
        let conflict = root.0.join("downloads/test/b.part");
        std::fs::create_dir_all(&conflict).unwrap();
        let id = daemon.add(&bytes, None).await;
        let row = daemon.failed(&id).await;
        let error = row["last_error"].as_str().unwrap();
        assert!(error.contains("payload test/b"), "{error}");
        assert!(error.contains("file already exists"), "{error}");
        assert!(!root.0.join("downloads/test/a.part").exists());
        daemon.stop().await;

        let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
        if retry {
            std::fs::remove_dir(&conflict).unwrap();
            daemon.call(json!({"op":"resume","id":id})).await;
            daemon.state(&id, "seeding").await;
            assert_eq!(
                std::fs::read(root.0.join("downloads/test/a")).unwrap(),
                b"abc"
            );
            assert_eq!(
                std::fs::read(root.0.join("downloads/test/b")).unwrap(),
                b"def"
            );
        }
        daemon
            .call(json!({"op":"remove","id":id,"delete_payload":true}))
            .await;
        if retry {
            assert!(!root.0.join("downloads/test").exists());
        } else {
            assert!(conflict.is_dir());
            std::fs::remove_dir_all(root.0.join("downloads/test")).unwrap();
        }
        assert_eq!(daemon.raw(json!({"op":"get","id":id})).await["code"], 3);
        daemon.stop().await;
    }
}

#[tokio::test]
async fn failed_add_does_not_claim_foreign_partial_files() {
    let root = Temp::new();
    let source = WebSeed::files(&[("/test/a", b"abc"), ("/test/b", b"def")], false).await;
    let bytes = multifile_metainfo(&source.url, &[("a", b"abc", false), ("b", b"def", false)]);
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    let foreign = root.0.join("downloads/test/a.part");
    std::fs::create_dir_all(foreign.parent().unwrap()).unwrap();
    let directory = std::fs::File::open(foreign.parent().unwrap()).unwrap();
    rustix::fs::flock(
        &directory,
        rustix::fs::FlockOperation::NonBlockingLockExclusive,
    )
    .unwrap();
    let blocked = daemon.add(&bytes, None).await;
    daemon.failed(&blocked).await;
    std::fs::write(&foreign, b"unrelated").unwrap();
    drop(directory);
    daemon
        .call(json!({"op":"remove","id":blocked,"delete_payload":true}))
        .await;
    assert_eq!(std::fs::read(&foreign).unwrap(), b"unrelated");
    let id = daemon.add(&bytes, None).await;
    let row = daemon.failed(&id).await;
    assert!(
        row["last_error"]
            .as_str()
            .unwrap()
            .contains("file already exists")
    );
    daemon
        .call(json!({"op":"remove","id":id,"delete_payload":true}))
        .await;
    assert_eq!(std::fs::read(&foreign).unwrap(), b"unrelated");
    assert!(!root.0.join("downloads/test/b.part").exists());
    assert_eq!(daemon.raw(json!({"op":"get","id":id})).await["code"], 3);
    daemon.stop().await;
}

#[tokio::test]
async fn payload_removal_preserves_unrelated_files_and_removes_catalog_entry() {
    let root = Temp::new();
    let source = WebSeed::files(&[("/test/a", b"abc")], false).await;
    let bytes = multifile_metainfo(&source.url, &[("a", b"abc", false)]);
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    let id = daemon.add(&bytes, None).await;
    daemon.state(&id, "seeding").await;
    let stray = root.0.join("downloads/test/keep");
    std::fs::write(&stray, b"unrelated").unwrap();
    daemon
        .call(json!({"op":"remove","id":id,"delete_payload":true}))
        .await;
    assert!(!root.0.join("downloads/test/a").exists());
    assert!(!root.0.join("downloads/test/a.part").exists());
    assert_eq!(std::fs::read(&stray).unwrap(), b"unrelated");
    assert_eq!(daemon.raw(json!({"op":"get","id":id})).await["code"], 3);
    assert!(
        daemon.call(json!({"op":"list"})).await["torrents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    daemon.stop().await;
}

#[tokio::test]
async fn adopt_partial_reuses_verified_files_repairs_truncated_and_fetches_missing() {
    use base64::{Engine, prelude::BASE64_STANDARD};
    let root = Temp::new();
    let source = WebSeed::files(
        &[
            ("/test/a", b"aaaa"),
            ("/test/b", b"bbbb"),
            ("/test/c", b"cccc"),
        ],
        false,
    )
    .await;
    let bytes = multifile_metainfo(
        &source.url,
        &[
            ("a", b"aaaa", false),
            ("b", b"bbbb", false),
            ("c", b"cccc", false),
        ],
    );
    let output = root.0.join("downloads");
    std::fs::create_dir_all(output.join("test")).unwrap();
    // File a is complete and valid; file b is truncated and corrupt; file c is missing.
    std::fs::write(output.join("test/a"), b"aaaa").unwrap();
    std::fs::write(output.join("test/b"), b"xx").unwrap();

    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    // remote + adopt_partial must be rejected.
    let bad = daemon
        .raw(json!({
            "op": "add",
            "metainfo": BASE64_STANDARD.encode(&bytes),
            "remote": true,
            "adopt_partial": true
        }))
        .await;
    assert_eq!(bad["code"], 2);

    // Add paused first, restart daemon, then resume to prove adopt_partial persists in catalog.
    let id = daemon
        .call(json!({
            "op": "add",
            "metainfo": BASE64_STANDARD.encode(&bytes),
            "output_dir": output,
            "adopt_partial": true,
            "paused": true
        }))
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    daemon.state(&id, "paused").await;
    daemon.stop().await;

    let mut daemon = Daemon::start_config(&root.0).await;
    daemon.call(json!({"op": "resume", "id": id})).await;
    let row = daemon.state(&id, "seeding").await;
    assert_eq!(row["verified_bytes"], 12);
    assert_eq!(std::fs::read(output.join("test/a")).unwrap(), b"aaaa");
    assert_eq!(std::fs::read(output.join("test/b")).unwrap(), b"bbbb");
    assert_eq!(std::fs::read(output.join("test/c")).unwrap(), b"cccc");
    // File a's piece (piece 0) was already valid on disk and must NOT have been fetched.
    {
        let requests = source.requests.lock().unwrap();
        assert!(
            !requests.iter().any(|(path, _, _)| path == "/test/a"),
            "already-verified file a should not be re-downloaded: {requests:?}"
        );
        assert!(requests.iter().any(|(path, _, _)| path == "/test/b"));
        assert!(requests.iter().any(|(path, _, _)| path == "/test/c"));
    }
    daemon.stop().await;
}

#[tokio::test]
async fn large_partial_reopens_files_across_download_verification_and_restart() {
    use base64::{Engine, prelude::BASE64_STANDARD};
    let root = Temp::new();
    let output = root.0.join("downloads");
    let dir = output.join("test");
    std::fs::create_dir_all(&dir).unwrap();
    let names: Vec<_> = (0..545).map(|i| format!("file-{i}")).collect();
    let mut files: Vec<_> = names
        .iter()
        .map(|name| (name.as_str(), &b"data"[..], false))
        .collect();
    files.extend([
        ("empty", &b""[..], false),
        ("truncate", &b""[..], false),
        ("partial", &b""[..], false),
    ]);
    std::fs::write(dir.join("truncate"), b"old").unwrap();
    std::fs::write(dir.join("partial.part"), b"").unwrap();
    for name in &names[1..544] {
        std::fs::write(dir.join(name), b"data").unwrap();
    }
    let source = WebSeed::files(
        &[("/test/file-0", b"data"), ("/test/file-544", b"data")],
        false,
    )
    .await;
    let bytes = multifile_metainfo(&source.url, &files);
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    let add = json!({
        "op":"add", "metainfo":BASE64_STANDARD.encode(&bytes),
        "output_dir":output, "adopt_partial":true
    });
    let shared = std::fs::File::open(&dir).unwrap();
    rustix::fs::flock(&shared, rustix::fs::FlockOperation::NonBlockingLockShared).unwrap();
    let blocked = daemon.call(add.clone()).await;
    daemon.failed(blocked["id"].as_str().unwrap()).await;
    drop(shared);
    let removed = daemon
        .call(json!({"op":"remove","id":blocked["id"],"delete_payload":true}))
        .await;
    assert_eq!(removed["deleted_payload"], false);
    let row = daemon.call(add).await;
    let id = row["id"].as_str().unwrap();
    daemon.state(id, "seeding").await;
    daemon.stop().await;
    let meta = spill::engine::parse_owned(&bytes).unwrap();
    spill::engine::provisioning::verify(&output, &meta).unwrap();
    std::fs::remove_file(dir.join("empty")).unwrap();
    assert!(spill::engine::provisioning::verify(&output, &meta).is_err());
    let mut daemon = Daemon::start_config(&root.0).await;
    daemon.state(id, "seeding").await;
    assert_eq!(std::fs::metadata(dir.join("empty")).unwrap().len(), 0);
    assert_eq!(source.requests.lock().unwrap().len(), 2);
    daemon
        .call(json!({"op":"remove","id":id,"delete_payload":true}))
        .await;
    assert!(!dir.exists());
    daemon.stop().await;
}

#[tokio::test]
async fn failed_adopt_partial_on_locked_file_grants_no_delete_authority() {
    use base64::{Engine, prelude::BASE64_STANDARD};
    let root = Temp::new();
    let output = root.0.join("downloads");
    std::fs::create_dir_all(output.join("test")).unwrap();
    let existing = output.join("test/a");
    std::fs::write(&existing, b"aaaa").unwrap();
    let bytes = multifile_metainfo(
        "http://127.0.0.1:1/",
        &[("a", b"aaaa", false), ("b", b"bbbb", false)],
    );
    // Hold an exclusive flock simulating another torrent/process owning the file.
    let held = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&existing)
        .unwrap();
    rustix::fs::flock(&held, rustix::fs::FlockOperation::NonBlockingLockExclusive).unwrap();

    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon
        .call(json!({
            "op": "add",
            "metainfo": BASE64_STANDARD.encode(&bytes),
            "output_dir": output,
            "adopt_partial": true
        }))
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    daemon.failed(&id).await;
    // Release the external lock before removing with delete_payload=true.
    drop(held);
    let removed = daemon
        .call(json!({"op": "remove", "id": id, "delete_payload": true}))
        .await;
    assert_eq!(removed["deleted_payload"], false);
    assert_eq!(
        std::fs::read(&existing).unwrap(),
        b"aaaa",
        "failed adopt_partial must never grant delete authority over an externally locked file"
    );
    daemon.stop().await;
}
