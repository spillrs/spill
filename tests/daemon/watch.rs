use crate::common::{BIN, Daemon, DaemonConfig};
use crate::payload::{Temp, seed_metainfo};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn watch_dir_ingests_torrents_marks_duplicates_and_rejects_invalid_and_symlinks() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = Temp::new();
        let watch_dir = root.0.join("watch");
        std::fs::create_dir_all(&watch_dir).unwrap();

        let downloads = root.0.join("downloads");
        std::fs::create_dir_all(&downloads).unwrap();
        let payload = b"watch-dir-verified-payload";
        std::fs::write(downloads.join("item"), payload).unwrap();
        let valid_meta = seed_metainfo("item", payload, None);

        let external = root.0.join("external.torrent");
        std::fs::write(&external, seed_metainfo("other", b"other-payload", None)).unwrap();
        std::os::unix::fs::symlink(&external, watch_dir.join("linked.torrent")).unwrap();
        std::fs::write(watch_dir.join(".hidden.torrent"), &valid_meta).unwrap();

        DaemonConfig {
            active_downloads: 4,
            active_seeds: 4,
            ..DaemonConfig::default()
        }
        .write(&root.0);
        let config_path = root.0.join("config.toml");
        let existing = std::fs::read_to_string(&config_path).unwrap();
        std::fs::write(
            &config_path,
            format!("watch_dir = {}\n{existing}", json!(watch_dir)),
        )
        .unwrap();

        let mut daemon = Daemon::start_config(&root.0).await;

        // Drop a valid torrent and a corrupt torrent.
        std::fs::write(watch_dir.join("one.torrent"), &valid_meta).unwrap();
        std::fs::write(watch_dir.join("broken.torrent"), b"not-valid-bencode").unwrap();

        // Wait for valid torrent to be ingested and marked .added.
        let added_marker = watch_dir.join("one.torrent.added");
        loop {
            if added_marker.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!watch_dir.join("one.torrent").exists());
        let list = daemon.call(json!({"op":"list"})).await;
        let torrents = list["torrents"].as_array().unwrap();
        assert_eq!(torrents.len(), 1);
        let id = torrents[0]["id"].as_str().unwrap().to_owned();
        daemon.state(&id, "seeding").await;

        // Drop the same torrent again: duplicate should mark without clobbering .added.
        std::fs::write(watch_dir.join("one.torrent"), &valid_meta).unwrap();
        let dup_marker = watch_dir.join("one.torrent.added.1");
        loop {
            if dup_marker.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(added_marker.exists());

        // Corrupt torrent fails after two scans with unchanged size/mtime.
        let failed_marker = watch_dir.join("broken.torrent.failed");
        loop {
            if failed_marker.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!watch_dir.join("broken.torrent").exists());

        // Symlink and hidden file were never ingested or renamed.
        assert!(watch_dir.join("linked.torrent").symlink_metadata().is_ok());
        assert!(watch_dir.join(".hidden.torrent").exists());
        let list = daemon.call(json!({"op":"list"})).await;
        assert_eq!(list["torrents"].as_array().unwrap().len(), 1);

        daemon.stop().await;
    })
    .await
    .expect("watch_dir ingestion test");
}

#[test]
fn relative_watch_dir_is_rejected_by_config_check() {
    let root = Temp::new();
    let config = root.0.join("bad.toml");
    std::fs::write(
        &config,
        format!(
            "state_dir = {}\ndownload_dir = {}\ncontrol_socket = {}\nwatch_dir = \"relative/watch\"\n",
            json!(root.0.join("state")),
            json!(root.0.join("downloads")),
            json!(root.0.join("control.sock")),
        ),
    )
    .unwrap();
    let out = std::process::Command::new(BIN)
        .args(["serve", "--config"])
        .arg(&config)
        .arg("--check")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("watch_dir must be an absolute path"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn watch_dir_recovers_leftover_claims_without_clobbering_replacements() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = Temp::new();
        let watch_dir = root.0.join("watch");
        std::fs::create_dir_all(&watch_dir).unwrap();

        let downloads = root.0.join("downloads");
        std::fs::create_dir_all(&downloads).unwrap();

        let payloads = [
            ("item-a", b"leftover-claim-payload".as_slice()),
            ("item-b", b"replacement-payload".as_slice()),
            ("item-c", b"fresh-payload".as_slice()),
            ("item-d", b"numbered-claim-payload".as_slice()),
        ];
        for (name, bytes) in payloads {
            std::fs::write(downloads.join(name), bytes).unwrap();
        }
        let claim_meta = seed_metainfo("item-a", payloads[0].1, None);
        let replacement_meta = seed_metainfo("item-b", payloads[1].1, None);
        let fresh_meta = seed_metainfo("item-c", payloads[2].1, None);
        let numbered_claim_meta = seed_metainfo("item-d", payloads[3].1, None);

        // Simulate an interrupted daemon that left behind claim files alongside a
        // replacement at the original filename, a fresh torrent, and an unrelated hidden file.
        std::fs::write(watch_dir.join(".dup.torrent.spill-claim"), &claim_meta).unwrap();
        std::fs::write(watch_dir.join("dup.torrent"), &replacement_meta).unwrap();
        std::fs::write(watch_dir.join("fresh.torrent"), &fresh_meta).unwrap();
        std::fs::write(
            watch_dir.join(".numbered.torrent.spill-claim.1"),
            &numbered_claim_meta,
        )
        .unwrap();
        std::fs::write(watch_dir.join(".unrelated-hidden.torrent"), &fresh_meta).unwrap();

        DaemonConfig {
            active_downloads: 4,
            active_seeds: 4,
            ..DaemonConfig::default()
        }
        .write(&root.0);
        let config_path = root.0.join("config.toml");
        let existing = std::fs::read_to_string(&config_path).unwrap();
        std::fs::write(
            &config_path,
            format!("watch_dir = {}\n{existing}", json!(watch_dir)),
        )
        .unwrap();

        let mut daemon = Daemon::start_config(&root.0).await;

        let expected_markers = [
            watch_dir.join("dup.torrent.added"),
            watch_dir.join("dup.torrent.added.1"),
            watch_dir.join("fresh.torrent.added"),
            watch_dir.join("numbered.torrent.added"),
        ];
        loop {
            if expected_markers.iter().all(|path| path.exists()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        assert!(!watch_dir.join(".dup.torrent.spill-claim").exists());
        assert!(!watch_dir.join("dup.torrent").exists());
        assert!(!watch_dir.join("fresh.torrent").exists());
        assert!(!watch_dir.join(".numbered.torrent.spill-claim.1").exists());
        assert!(watch_dir.join(".unrelated-hidden.torrent").exists());

        let list = daemon.call(json!({"op":"list"})).await;
        let torrents = list["torrents"].as_array().unwrap();
        assert_eq!(torrents.len(), 4);
        let mut names: Vec<&str> = torrents
            .iter()
            .map(|entry| entry["name"].as_str().unwrap())
            .collect();
        names.sort_unstable();
        assert_eq!(names, ["item-a", "item-b", "item-c", "item-d"]);
        for entry in torrents {
            daemon.state(entry["id"].as_str().unwrap(), "seeding").await;
        }

        daemon.stop().await;
    })
    .await
    .expect("watch_dir claim recovery test");
}

#[tokio::test]
async fn watch_dir_handles_max_length_and_utf8_torrent_filenames() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = Temp::new();
        let watch_dir = root.0.join("watch");
        std::fs::create_dir_all(&watch_dir).unwrap();

        let downloads = root.0.join("downloads");
        std::fs::create_dir_all(&downloads).unwrap();
        std::fs::write(downloads.join("max-ascii"), b"ascii-255-payload").unwrap();
        std::fs::write(downloads.join("max-utf8"), b"utf8-252-payload").unwrap();
        let ascii_meta = seed_metainfo("max-ascii", b"ascii-255-payload", None);
        let utf8_meta = seed_metainfo("max-utf8", b"utf8-252-payload", None);

        // Exact 255-byte ASCII name and 252-byte multi-byte UTF-8 name (61 * 4 + 8 = 252).
        let long_ascii = format!("{}.torrent", "a".repeat(247));
        assert_eq!(long_ascii.len(), 255);
        let long_utf8 = format!("{}.torrent", "🦀".repeat(61));
        assert_eq!(long_utf8.len(), 252);

        std::fs::write(watch_dir.join(&long_ascii), &ascii_meta).unwrap();
        std::fs::write(watch_dir.join(&long_utf8), &utf8_meta).unwrap();

        DaemonConfig {
            active_downloads: 2,
            active_seeds: 2,
            ..DaemonConfig::default()
        }
        .write(&root.0);
        let config_path = root.0.join("config.toml");
        let existing = std::fs::read_to_string(&config_path).unwrap();
        std::fs::write(
            &config_path,
            format!("watch_dir = {}\n{existing}", json!(watch_dir)),
        )
        .unwrap();

        let mut daemon = Daemon::start_config(&root.0).await;

        loop {
            let list = daemon.call(json!({"op":"list"})).await;
            if list["torrents"].as_array().unwrap().len() == 2
                && !watch_dir.join(&long_ascii).exists()
                && !watch_dir.join(&long_utf8).exists()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let entries: Vec<String> = std::fs::read_dir(&watch_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(entries.len(), 2, "entries: {entries:?}");
        for name in &entries {
            assert!(name.len() <= 255, "marker exceeds 255 bytes: {name}");
            assert!(
                name.ends_with(".torrent.added"),
                "unexpected marker name: {name}"
            );
        }

        let list = daemon.call(json!({"op":"list"})).await;
        for entry in list["torrents"].as_array().unwrap() {
            daemon.state(entry["id"].as_str().unwrap(), "seeding").await;
        }

        daemon.stop().await;
    })
    .await
    .expect("watch_dir max-length filename test");
}
