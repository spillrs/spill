use crate::{
    common::{BIN, Daemon, DaemonConfig},
    payload, v2_peer as raw,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use sha1::{Digest, Sha1};
use spill::engine::parse_owned;
use std::{
    env, fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{net::TcpStream, process::Command};

fn configure(root: &Path, prefix: &str) {
    let get = |key| env::var(key).unwrap();
    let endpoint = get("AWS_ENDPOINT_URL");
    assert_eq!(
        url::Url::parse(&endpoint).unwrap().host_str(),
        Some("127.0.0.1")
    );
    DaemonConfig::default().write(root);
    let config = root.join("config.toml");
    let text = fs::read_to_string(&config).unwrap();
    fs::write(config, format!("{text}\n[remote_storage]\nendpoint = {endpoint:?}\nregion = 'us-east-1'\nbucket = {:?}\nprefix = {prefix:?}\nguard = {:?}\npath_style = true\nca_bundle = {:?}\n", get("SPILL_TEST_S3_BUCKET"), if get("SPILL_TEST_S3_GUARD") == "etag" {"StableEtag"} else {"Version"}, get("AWS_CA_BUNDLE"))).unwrap();
}

#[tokio::test]
#[ignore = "requires pinned loopback AWS Emulator; run tests/interop/s3_emulator.py"]
async fn restore_and_seed_from_exported_catalog() {
    let journal = gate().join("requests");
    let original = payload::Temp::new();
    let prefix = format!("catalog-{}", env::var("SPILL_TEST_S3_GUARD").unwrap());
    configure(&original.0, &prefix);
    let mut daemon = Daemon::start_config(&original.0).await;
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();
    const BLOCK: usize = 16 * 1024;
    const PIECE: usize = 16 * 1024 * 1024;
    // Keep both guard runs below the emulator's 64 MiB bucket limit.
    const TAIL: usize = 13 * 1024 * 1024;
    let mut data = vec![b'x'; PIECE];
    data[..3].copy_from_slice(b"abc");
    let mut bytes = format!(
        "d4:infod6:lengthi{}e4:name11:remote-test12:piece lengthi{PIECE}e6:pieces40:",
        PIECE + TAIL
    )
    .into_bytes();
    bytes.extend_from_slice(&Sha1::digest(&data));
    let other = vec![b'y'; TAIL];
    bytes.extend_from_slice(&Sha1::digest(&other));
    bytes.extend_from_slice(b"ee");
    let torrent = original.0.join("test.torrent");
    fs::write(&torrent, &bytes).unwrap();
    let key = parse_owned(&bytes).unwrap().info_hash().wire_key();
    let output = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["--json", "add", "--remote"])
        .arg(torrent)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let response: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let id = response["id"].as_str().unwrap();
    let mut seed = TcpStream::connect(address).await.unwrap();
    raw::initiate(&mut seed, key, 10, false).await;
    raw::send(&mut seed, 5, &[0x40]).await;
    raw::send(&mut seed, 1, &[]).await;
    for _ in 0..TAIL / BLOCK {
        send_block(&mut seed, 1, &other).await;
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate().join("held").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The next piece must finish while the proxy still holds piece 1's PUT.
        raw::send(&mut seed, 4, &0u32.to_be_bytes()).await;
        for _ in 0..PIECE / BLOCK {
            send_block(&mut seed, 0, &data).await;
        }
        assert_eq!(raw::next(&mut seed, 4).await, [4, 0, 0, 0, 0]);
    })
    .await
    .expect("second piece should complete before the first PUT is released");
    fs::write(gate().join("release"), []).unwrap();
    let row = daemon.state(id, "seeding").await;
    assert_eq!(row["remote"], true);
    assert_s3(&daemon, id, "put", 2, (PIECE + TAIL) as u64, 0).await;
    let files = daemon.call(json!({"op":"files","id":id})).await;
    assert_eq!(files["destination"]["kind"], "s3");
    assert_eq!(
        files["destination"]["bucket"],
        env::var("SPILL_TEST_S3_BUCKET").unwrap()
    );
    assert_eq!(files["destination"]["prefix"], prefix);
    assert!(files["files"][0]["final_path"].is_null());
    assert!(!original.0.join("downloads").exists());
    assert_eq!(daemon.raw(json!({"op":"recheck","id":id})).await["code"], 2);
    assert_eq!(
        daemon
            .raw(json!({"op":"remove","id":id,"delete_payload":true}))
            .await["code"],
        2
    );

    let restored = payload::Temp::new();
    let snapshot = restored.0.join("snapshot.sqlite");
    let export = || {
        let mut cmd = Command::new(BIN);
        cmd.arg("--socket")
            .arg(&daemon.socket)
            .arg("export-catalog")
            .arg(&snapshot);
        cmd
    };
    assert!(export().status().await.unwrap().success());
    assert!(!export().output().await.unwrap().status.success());
    drop(seed);
    daemon.stop().await;
    drop(original);
    configure(&restored.0, &prefix);
    let restore = || {
        let mut cmd = Command::new(BIN);
        cmd.arg("restore-catalog")
            .arg(&snapshot)
            .arg("--state-dir")
            .arg(restored.0.join("state"));
        cmd
    };
    assert!(restore().status().await.unwrap().success());
    assert!(!restore().output().await.unwrap().status.success());
    let before = fs::read(&journal).unwrap();
    let mut daemon = Daemon::start_config(&restored.0).await;
    let row = daemon.state(id, "seeding").await;
    assert_eq!(row["verified_bytes"], (PIECE + TAIL) as u64);
    assert_eq!(row["transfer"]["storage"]["s3"]["put"]["requests"], 0);
    assert_eq!(row["transfer"]["storage"]["s3"]["get"]["requests"], 0);
    assert_eq!(
        before,
        fs::read(&journal).unwrap(),
        "restore must not issue object requests"
    );
    let health = daemon.call(json!({"op":"health"})).await;
    let mut peer = TcpStream::connect(health["listen"].as_str().unwrap())
        .await
        .unwrap();
    raw::initiate(&mut peer, key, 11, false).await;
    raw::send(&mut peer, 2, &[]).await;
    raw::next(&mut peer, 1).await;
    fs::write(gate().join("retry-get"), []).unwrap();
    raw::send(&mut peer, 6, &raw::request(0, 1, 2)).await;
    let block = raw::next(&mut peer, 7).await;
    assert_eq!(&block[9..], b"bc");
    assert_eq!(
        &fs::read(&journal).unwrap()[before.len()..],
        b"GET bytes=1-2\nGET bytes=1-2\n"
    );
    assert_s3(&daemon, id, "get", 2, 2, 1).await;
    // Extract without --config, reading endpoint/bucket/prefix/guard directly from the snapshot.
    let extracted = restored.0.join("extracted");
    let extract_out = Command::new(BIN)
        .args(["--json", "extract", &id[..12], "--catalog"])
        .arg(&snapshot)
        .arg("--output")
        .arg(&extracted)
        .args(["--region", "us-east-1", "--path-style", "--ca-bundle"])
        .arg(env::var("AWS_CA_BUNDLE").unwrap())
        .output()
        .await
        .unwrap();
    assert!(
        extract_out.status.success(),
        "{}",
        String::from_utf8_lossy(&extract_out.stderr)
    );
    let extract_json: serde_json::Value = serde_json::from_slice(&extract_out.stdout).unwrap();
    assert_eq!(extract_json["id"], id);
    assert_eq!(extract_json["pieces"], 2);
    assert_eq!(extract_json["total_bytes"], (PIECE + TAIL) as u64);
    let extracted_bytes = fs::read(extracted.join("remote-test")).unwrap();
    assert_eq!(extracted_bytes.len(), PIECE + TAIL);
    assert_eq!(&extracted_bytes[..PIECE], data.as_slice());
    assert_eq!(&extracted_bytes[PIECE..], other.as_slice());
    // Refuses to overwrite existing extracted files (also exercises --config path).
    let again = Command::new(BIN)
        .args(["extract", &id[..12], "--config"])
        .arg(restored.0.join("config.toml"))
        .arg("--catalog")
        .arg(&snapshot)
        .arg("--output")
        .arg(&extracted)
        .output()
        .await
        .unwrap();
    assert!(!again.status.success());
    daemon.call(json!({"op":"remove","id":id})).await;
    daemon.stop().await;
    let db = rusqlite::Connection::open(restored.0.join("state/catalog.sqlite")).unwrap();
    let pieces: i64 = db
        .query_row("SELECT count(*) FROM remote_piece", [], |row| row.get(0))
        .unwrap();
    assert_eq!(pieces, 0);
}

async fn assert_s3(
    daemon: &Daemon,
    id: &str,
    method: &str,
    requests: u64,
    bytes: u64,
    retries: u64,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            let stats = &row["transfer"]["storage"]["s3"][method];
            if stats["requests"].as_u64().is_some_and(|n| n >= requests) {
                assert_eq!(stats["requests"], requests);
                assert_eq!(stats["bytes"], bytes);
                assert_eq!(stats["retries"], retries);
                let max = stats["latency_max_us"].as_u64().unwrap();
                assert!(max > 0 && stats["latency_total_us"].as_u64().unwrap() >= max);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("S3 telemetry sample");
}

#[tokio::test]
#[ignore = "requires pinned loopback AWS Emulator; run tests/interop/s3_emulator.py"]
async fn crash_replays_only_uncheckpointed_put() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let root = payload::Temp::new();
        configure(&root.0, "crash");
        let gate = gate();
        let journal = gate.join("requests");
        let mut bytes = b"d4:infod6:lengthi6e4:name5:crash12:piece lengthi3e6:pieces40:".to_vec();
        bytes.extend_from_slice(&Sha1::digest(b"abc"));
        bytes.extend_from_slice(&Sha1::digest(b"def"));
        bytes.extend_from_slice(b"ee");
        let key = parse_owned(&bytes).unwrap().info_hash().wire_key();
        let mut daemon = Daemon::start_config(&root.0).await;
        let row = daemon
            .call(json!({"op":"add", "metainfo":STANDARD.encode(bytes), "remote":true}))
            .await;
        let id = row["id"].as_str().unwrap();
        let mut seed = peer(&daemon, key, 20).await;
        send_piece(&mut seed, 0x80, 0, b"abc").await;
        assert_eq!(raw::next(&mut seed, 4).await, [4, 0, 0, 0, 0]);
        daemon.call(json!({"op":"pause", "id":id})).await;
        drop(seed);
        daemon.call(json!({"op":"resume", "id":id})).await;
        let mut seed = peer(&daemon, key, 20).await;
        assert_eq!(raw::next(&mut seed, 5).await, [5, 0x80]);
        send_piece(&mut seed, 0x40, 1, b"def").await;
        while !gate.join("held").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The proxy has seen upstream success, but spill cannot have seen it.
        daemon.child.kill().await.unwrap();
        drop(seed);
        fs::write(gate.join("release"), []).unwrap();
        let before = fs::read(&journal).unwrap();
        let mut daemon = Daemon::start_config(&root.0).await;
        let mut client = peer(&daemon, key, 21).await;
        assert_eq!(raw::next(&mut client, 5).await, [5, 0x80]);
        assert_eq!(before, fs::read(&journal).unwrap());
        assert_block(&mut client, 0, b"abc").await;
        let mut seed = peer(&daemon, key, 20).await;
        send_piece(&mut seed, 0xc0, 1, b"def").await;
        daemon.state(id, "seeding").await;
        assert_eq!(
            &fs::read(&journal).unwrap()[before.len()..],
            b"GET bytes=0-2\nPUT \n"
        );

        // Seeding is published after the completion checkpoint; kill without drain.
        daemon.child.kill().await.unwrap();
        let before = fs::read(&journal).unwrap();
        let mut daemon = Daemon::start_config(&root.0).await;
        daemon.state(id, "seeding").await;
        let mut client = peer(&daemon, key, 21).await;
        assert_eq!(raw::next(&mut client, 5).await, [5, 0xc0]);
        assert_eq!(before, fs::read(&journal).unwrap());
        assert_block(&mut client, 1, b"def").await;
        assert_eq!(
            &fs::read(&journal).unwrap()[before.len()..],
            b"GET bytes=0-2\n"
        );
        daemon.stop().await;
    })
    .await
    .expect("crash replay scenario");
}

#[tokio::test]
#[ignore = "requires pinned loopback AWS Emulator; run tests/interop/s3_emulator.py"]
async fn v2_and_hybrid_proofs_after_restart() {
    use crate::metadata_peer;
    use spill::protocol::peer::hash::HashRequest;
    use tokio::net::TcpListener;

    tokio::time::timeout(Duration::from_secs(25), async {
        let journal = gate().join("requests");
        fs::write(gate().join("release"), []).unwrap();
        for (prefix, fixture) in [
            ("v2", include_bytes!("../protocol/fixtures/v2.torrent").as_slice()),
            ("hybrid", include_bytes!("../protocol/fixtures/libtorrent-hybrid.torrent").as_slice()),
        ] {
            let root = payload::Temp::new();
            configure(&root.0, prefix);
            let meta = parse_owned(fixture).unwrap();
            let identity = meta.info_hash();
            let topic = identity.v1().map_or_else(|| format!("btmh:1220{}", identity.v2().unwrap()), |v1| format!("btih:{v1}"));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (tracker_url, tracker) = metadata_peer::tracker(&[listener.local_addr().unwrap()]).await;
            let source = tokio::spawn(metadata_peer::serve_full(listener, meta.clone(), if prefix == "hybrid" { 7 } else { 0 }));
            let mut daemon = Daemon::start_config(&root.0).await;
            let start = fs::read(&journal).map_or(0, |bytes| bytes.len());
            let added = daemon.call(json!({"op":"add", "magnet":format!("magnet:?xt=urn:{topic}&tr={tracker_url}"), "remote":true, "settings":{"trackers":true}})).await;
            let id = added["id"].as_str().unwrap();
            loop {
                let row = daemon.state(id, "seeding").await;
                if row["layers_pending"] == false { break; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            daemon.stop().await;
            source.abort();
            tracker.abort();
            let before = fs::read(&journal).unwrap();
            let writes = std::str::from_utf8(&before[start..]).unwrap();
            assert!(!writes.is_empty() && writes.lines().all(|line| line == "PUT "));
            {
                let db = rusqlite::Connection::open(root.0.join("state/catalog.sqlite")).unwrap();
                let stored: Vec<u8> = db.query_row("SELECT metainfo FROM torrents WHERE id=?1", [id], |row| row.get(0)).unwrap();
                assert!(!parse_owned(&stored).unwrap().layers_pending());
                let retained: i64 = db.query_row("SELECT count(*) FROM remote_piece WHERE temporary_root IS NOT NULL", [], |row| row.get(0)).unwrap();
                assert_eq!(retained, 0);
            }
            let mut daemon = Daemon::start_config(&root.0).await;
            daemon.state(id, "seeding").await;
            assert_eq!(fs::read(&journal).unwrap(), before);
            let mut client = peer(&daemon, identity.v2().unwrap().wire_key(), 21).await;
            raw::send(&mut client, 2, &[]).await;
            raw::next(&mut client, 1).await;
            let piece_length = meta.layout().piece_length();
            let file = meta.layout().files().iter().find(|file| file.pieces_root().is_some() && file.length() > u64::from(piece_length)).unwrap();
            let request = HashRequest { pieces_root: file.pieces_root().unwrap(), base_layer: 0, index: 0, length: 2, proof_layers: (file.length().div_ceil(16384).next_power_of_two().ilog2() - 1) };
            let header = [request.pieces_root.as_slice(), [request.base_layer, request.index, request.length, request.proof_layers].map(u32::to_be_bytes).as_flattened()].concat();
            raw::send(&mut client, 21, &header).await;
            let response = raw::next(&mut client, 22).await;
            assert_eq!(&response[1..49], &header);
            request.verify(file.length(), 512, &response[49..]).unwrap();
            assert_eq!(&fs::read(&journal).unwrap()[before.len()..], format!("GET bytes=0-{}\n", piece_length - 1).as_bytes());
            assert_s3(&daemon, id, "get", 1, piece_length.into(), 0).await;
            assert_s3(&daemon, id, "proof_get", 1, piece_length.into(), 0).await;
            daemon.stop().await;
        }
    }).await.expect("remote v2 and hybrid proofs");
}

#[tokio::test]
#[ignore = "requires the S3 emulator benchmark harness"]
async fn benchmark_upload_reads() {
    const BLOCK: usize = 16 * 1024;
    const BLOCKS: usize = 128;
    const PIECE: usize = BLOCK * BLOCKS;
    let root = payload::Temp::new();
    let window: usize = env::var("SPILL_BENCH_WINDOW").unwrap().parse().unwrap();
    let trace = env::var("SPILL_BENCH_TRACE").unwrap();
    let duplex = trace == "duplex";
    if window == 0 {
        DaemonConfig::default().write(&root.0);
    } else {
        configure(&root.0, "bench");
    }
    let config = root.0.join("config.toml");
    let mut text = fs::read_to_string(&config)
        .unwrap()
        .replace("write_queue_bytes = 32768", "write_queue_bytes = 1048576");
    if window != 0 {
        text.push_str(&format!("read_window = {window}\n"));
    }
    fs::write(config, text).unwrap();
    let contents = [vec![b'a'; PIECE], vec![b'b'; PIECE]];
    let mut meta = format!(
        "d4:infod6:lengthi{}e4:name5:bench12:piece lengthi{PIECE}e6:pieces{}:",
        if duplex { PIECE * 2 } else { PIECE },
        if duplex { 40 } else { 20 }
    )
    .into_bytes();
    for bytes in contents.iter().take(if duplex { 2 } else { 1 }) {
        meta.extend_from_slice(&Sha1::digest(bytes));
    }
    meta.extend_from_slice(b"ee");
    let key = parse_owned(&meta).unwrap().info_hash().wire_key();
    let mut daemon = Daemon::start_config(&root.0).await;
    let added = daemon
        .call(json!({"op":"add", "metainfo":STANDARD.encode(meta), "remote":window != 0}))
        .await;
    let id = added["id"].as_str().unwrap();
    let mut source = peer(&daemon, key, 10).await;
    raw::send(&mut source, 5, &[0x80]).await;
    raw::send(&mut source, 1, &[]).await;
    for _ in 0..BLOCKS {
        send_block(&mut source, 0, &contents[0]).await;
    }
    assert_eq!(raw::next(&mut source, 4).await, [4, 0, 0, 0, 0]);
    let mut client = peer(&daemon, key, 11).await;
    raw::send(&mut client, 2, &[]).await;
    raw::next(&mut client, 1).await;
    let downloading = duplex.then(|| {
        tokio::spawn(async move {
            raw::send(&mut source, 4, &1u32.to_be_bytes()).await;
            for _ in 0..BLOCKS {
                tokio::time::sleep(Duration::from_millis(8)).await;
                send_block(&mut source, 1, &contents[1]).await;
            }
        })
    });
    let demand = if trace == "sparse" { 16 } else { BLOCKS };
    let batch = if trace == "sparse" { 1 } else { 32 };
    let start = std::time::Instant::now();
    let mut delays = Vec::new();
    for first in (0..demand).step_by(batch) {
        let mut sent = Vec::new();
        for block in first..first + batch {
            sent.push(std::time::Instant::now());
            raw::send(
                &mut client,
                6,
                &raw::request(0, (block * BLOCK) as u32, BLOCK as u32),
            )
            .await;
        }
        for (i, sent) in sent.into_iter().enumerate() {
            let body = raw::next(&mut client, 7).await;
            delays.push(sent.elapsed());
            assert_eq!(
                &body[1..9],
                &raw::request(0, ((first + i) * BLOCK) as u32, BLOCK as u32)[..8]
            );
            assert_eq!(body.len(), BLOCK + 9);
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    delays.sort_unstable();
    let status = daemon.call(json!({"op":"get","id":id})).await;
    let peak_rss_kib = fs::read_to_string(format!("/proc/{}/status", daemon.child.id().unwrap()))
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("VmHWM:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        });
    println!(
        "{}",
        json!({"trace":trace,"window":window,"seconds":elapsed,
        "useful_bytes":demand*BLOCK,"mib_per_second":(demand*BLOCK) as f64 / 1048576.0 / elapsed,
        "p95_block_ms":delays[(demand * 95).div_ceil(100) - 1].as_secs_f64()*1000.0,
        "peak_rss_kib":peak_rss_kib,"writer_free_slots_at_end":status["transfer"]["writer_free_slots"],
        "downloaded_during_trace":status["transfer"]["downloaded_bytes"].as_u64().unwrap() - PIECE as u64})
    );
    if let Some(downloading) = downloading {
        downloading.abort();
    }
    daemon.stop().await;
}

async fn send_block(peer: &mut TcpStream, expected: usize, data: &[u8]) {
    let request = raw::next(peer, 6).await;
    let index = u32::from_be_bytes(request[1..5].try_into().unwrap()) as usize;
    let begin = u32::from_be_bytes(request[5..9].try_into().unwrap()) as usize;
    let length = u32::from_be_bytes(request[9..13].try_into().unwrap()) as usize;
    assert_eq!(index, expected);
    raw::send(
        peer,
        7,
        &[&request[1..9], &data[begin..begin + length]].concat(),
    )
    .await;
}

fn gate() -> PathBuf {
    env::var_os("SPILL_TEST_S3_GATE").unwrap().into()
}

#[tokio::test]
async fn remote_config_validation_and_catalog_export_restore() {
    let root = payload::Temp::new();
    DaemonConfig::default().write(&root.0);
    let base = fs::read_to_string(root.0.join("config.toml")).unwrap();

    // Non-HTTPS endpoint rejected by --check.
    let bad = root.0.join("bad-remote.toml");
    fs::write(
        &bad,
        format!("{base}\n[remote_storage]\nendpoint = \"http://127.0.0.1:4566\"\nregion = \"us-east-1\"\nbucket = \"b\"\nprefix = \"p\"\nguard = \"StableEtag\"\npath_style = true\n"),
    )
    .unwrap();
    let check = Command::new(BIN)
        .args(["serve", "--config"])
        .arg(&bad)
        .arg("--check")
        .output()
        .await
        .unwrap();
    assert_eq!(check.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&check.stderr).contains("HTTPS"));

    // Invalid read_cache_bytes rejected by --check.
    let bad_cache = root.0.join("bad-cache.toml");
    fs::write(
        &bad_cache,
        format!("{base}\n[remote_storage]\nendpoint = \"https://127.0.0.1:4566\"\nregion = \"us-east-1\"\nbucket = \"b\"\nprefix = \"p\"\nguard = \"StableEtag\"\npath_style = true\nread_cache_bytes = 65536\n"),
    )
    .unwrap();
    let check = Command::new(BIN)
        .args(["serve", "--config"])
        .arg(&bad_cache)
        .arg("--check")
        .output()
        .await
        .unwrap();
    assert_eq!(check.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&check.stderr).contains("read_cache_bytes"));

    // Valid remote config passes --check even without runtime credentials.
    let good = root.0.join("good-remote.toml");
    fs::write(
        &good,
        format!("{base}\n[remote_storage]\nendpoint = \"https://127.0.0.1:4566\"\nregion = \"us-east-1\"\nbucket = \"b\"\nprefix = \"p\"\nguard = \"StableEtag\"\npath_style = true\nread_cache_bytes = 134217728\n"),
    )
    .unwrap();
    let check = Command::new(BIN)
        .args(["serve", "--config"])
        .arg(&good)
        .arg("--check")
        .output()
        .await
        .unwrap();
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );

    // Without [remote_storage], add --remote fails cleanly; export/restore round-trips local catalog.
    let mut daemon = Daemon::start_config(&root.0).await;
    let torrent = payload::seed_metainfo("x", b"abc", None);
    let rejected = daemon
        .raw(json!({"op":"add","metainfo":STANDARD.encode(&torrent),"remote":true}))
        .await;
    assert_eq!(rejected["code"], 2);
    assert!(
        rejected["error"]
            .as_str()
            .unwrap()
            .contains("not configured")
    );

    fs::create_dir_all(root.0.join("downloads")).unwrap();
    fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let id = daemon.add(&torrent, None).await;
    daemon.state(&id, "seeding").await;

    let snapshot = root.0.join("backup.sqlite");
    let export = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .arg("export-catalog")
        .arg(&snapshot)
        .output()
        .await
        .unwrap();
    assert!(
        export.status.success(),
        "{}",
        String::from_utf8_lossy(&export.stderr)
    );
    daemon.stop().await;

    let restored = payload::Temp::new();
    let restore = Command::new(BIN)
        .arg("restore-catalog")
        .arg(&snapshot)
        .arg("--state-dir")
        .arg(restored.0.join("state"))
        .output()
        .await
        .unwrap();
    assert!(
        restore.status.success(),
        "{}",
        String::from_utf8_lossy(&restore.stderr)
    );
    assert!(restored.0.join("state/catalog.sqlite").exists());
}

async fn peer(daemon: &Daemon, key: [u8; 20], identity: u8) -> TcpStream {
    let health = daemon.call(json!({"op":"health"})).await;
    let mut peer = TcpStream::connect(health["listen"].as_str().unwrap())
        .await
        .unwrap();
    raw::initiate(&mut peer, key, identity, false).await;
    peer
}

async fn send_piece(peer: &mut TcpStream, bitmap: u8, index: u32, data: &[u8]) {
    raw::send(peer, 5, &[bitmap]).await;
    raw::send(peer, 1, &[]).await;
    let request = raw::next(peer, 6).await;
    assert_eq!(request[1..], raw::request(index, 0, data.len() as u32));
    raw::send(peer, 7, &[&request[1..9], data].concat()).await;
}

async fn assert_block(peer: &mut TcpStream, index: u32, data: &[u8]) {
    raw::send(peer, 2, &[]).await;
    raw::next(peer, 1).await;
    raw::send(peer, 6, &raw::request(index, 0, data.len() as u32)).await;
    let frame = raw::next(peer, 7).await;
    assert_eq!(&frame[1..5], &index.to_be_bytes());
    assert_eq!(&frame[9..], data);
}
