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

        DaemonConfig::default().write(&root.0);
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
