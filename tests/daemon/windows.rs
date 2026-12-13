use crate::common::{BIN, Daemon, DaemonConfig, WebSeed, control_endpoint};
use crate::payload::{Temp, seed_metainfo};
use serde_json::json;
use std::{fs, time::Duration};
use tokio::process::Command;

#[tokio::test]
async fn windows_daemon_rejects_duplicate_state_and_control_instances() {
    let root = Temp::new();
    let other = Temp::new();
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    DaemonConfig::default().write(&other.0);
    for (state, endpoint, expected) in [
        (&root.0, control_endpoint(&other.0), "already locked"),
        (&other.0, daemon.socket.clone(), "preclaimed"),
    ] {
        let output = tokio::time::timeout(
            Duration::from_secs(5),
            Command::new(BIN)
                .arg("--socket")
                .arg(endpoint)
                .args(["serve", "--config"])
                .arg(state.join("config.toml"))
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output.status.code(), Some(1));
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{error}");
    }
    let health = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["--json", "health"])
        .output()
        .await
        .unwrap();
    assert!(health.status.success(), "{health:?}");
    daemon.stop().await;
}

#[tokio::test]
async fn windows_catalog_reserves_case_and_partial_aliases_across_root_spellings() {
    let root = Temp::new();
    let seed = WebSeed::new().await;
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    let bytes = crate::common::metainfo(Some(&seed.url));
    let owner = daemon.add(&bytes, None).await;
    daemon.state(&owner, "seeding").await;
    daemon.call(json!({"op":"pause","id":owner})).await;
    daemon.state(&owner, "paused").await;
    let downloads = root.0.join("downloads");
    fs::remove_file(downloads.join("x")).unwrap();
    let verbatim = fs::canonicalize(&downloads).unwrap();
    for name in ["X", "X.PART"] {
        let alias = daemon
            .add(&seed_metainfo(name, b"xyz", None), Some(&verbatim))
            .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = daemon.call(json!({"op":"get","id":alias})).await;
                if let Some(error) = row["last_error"].as_str() {
                    assert!(error.contains("already owned by another torrent"), "{row}");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    assert!(fs::read_dir(downloads).unwrap().next().is_none());
    daemon.stop().await;
}
