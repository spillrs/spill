use crate::common::{BIN, Daemon, DaemonConfig, WebSeed, metainfo};
use crate::payload::Temp;
use serde_json::Value;
use std::time::Duration;
use tokio::process::Command;

#[tokio::test]
async fn client_commands_are_top_level_without_a_ctl_alias() {
    async fn client(daemon: &Daemon, args: &[&str]) -> Value {
        let output = Command::new(BIN)
            .arg("--socket")
            .arg(&daemon.socket)
            .arg("--json")
            .args(args)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            output.stdout.iter().filter(|&&b| b == b'\n').count(),
            1,
            "{args:?}: expected single-line JSON"
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    let root = Temp::new();
    let source = WebSeed::new().await;
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    {
        use serde_json::json;
        let output = root.0.join("unsupported");
        for topic in [
            format!("urn:btmh:1120{}", "00".repeat(32)),
            format!("urn:btmh:1220{}", "00".repeat(31)),
        ] {
            let response = daemon.raw(json!({"op":"add", "magnet":format!("magnet:?xt={topic}"), "output_dir":output})).await;
            assert_ne!(response["code"], 0, "{response}");
        }
        assert!(
            client(&daemon, &["list"]).await["torrents"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert!(!output.exists());
    }
    let torrent = root.0.join("x.torrent");
    std::fs::write(&torrent, metainfo(Some(&source.url))).unwrap();
    let added = client(
        &daemon,
        &[
            "add",
            torrent.to_str().unwrap(),
            "--paused",
            "--set",
            "web_seeds=false",
        ],
    )
    .await;
    let id = added["id"].as_str().unwrap();
    let paused = daemon.state(id, "paused").await;
    assert_eq!(paused["settings"]["web_seeds"], false);
    assert!(!root.0.join("downloads/x").exists());
    client(&daemon, &["set", id, "web_seeds=true"]).await;
    client(&daemon, &["resume", id]).await;
    daemon.state(id, "seeding").await;

    assert_eq!(client(&daemon, &["get", id]).await["verified_bytes"], 3);
    let details = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["get", id])
        .output()
        .await
        .unwrap();
    assert!(details.status.success());
    let details_text = String::from_utf8(details.stdout).unwrap();
    assert!(
        serde_json::from_str::<Value>(&details_text).is_err(),
        "{details_text}"
    );
    assert!(details_text.contains(id), "{details_text}");
    assert!(details_text.contains("seeding"), "{details_text}");
    let details = client(&daemon, &["get", id]).await;
    assert_eq!(details["id"], id);
    assert_eq!(details["state"], "seeding");
    assert_eq!(details["verified_bytes"], 3);
    assert!(details["settings"].is_object());
    assert!(details["transfer"].is_object());
    let settings = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["set", id, "upload_limit=123"])
        .output()
        .await
        .unwrap();
    assert!(settings.status.success());
    assert!(
        String::from_utf8(settings.stdout)
            .unwrap()
            .contains("upload_limit=123")
    );
    assert_eq!(
        client(&daemon, &["files", id]).await["files"][0]["path"],
        "x"
    );
    let exported_json = client(&daemon, &["export", id]).await;
    assert_eq!(exported_json["id"], id);
    let exported_raw = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["export", id])
        .output()
        .await
        .unwrap();
    assert!(exported_raw.status.success());
    assert_eq!(exported_raw.stdout, std::fs::read(&torrent).unwrap());
    let exported_file = root.0.join("exported.torrent");
    let write_out = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["export", id, "-o"])
        .arg(&exported_file)
        .output()
        .await
        .unwrap();
    assert!(write_out.status.success());
    assert_eq!(
        std::fs::read(&exported_file).unwrap(),
        std::fs::read(&torrent).unwrap()
    );
    let overwrite = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["export", id, "-o"])
        .arg(&exported_file)
        .output()
        .await
        .unwrap();
    assert!(!overwrite.status.success());
    for command in ["list", "status"] {
        assert_eq!(client(&daemon, &[command]).await["torrents"][0]["id"], id);
    }
    let health = client(&daemon, &["health"]).await;
    assert_eq!(health["pid"], daemon.child.id().unwrap());
    assert_eq!(health["logging"]["file_enabled"], true);
    assert_eq!(health["logging"]["events_dropped"], 0);
    assert_eq!(health["logging"]["write_failed"], false);
    let network = &health["network"];
    for (used, limit) in [
        ("pending_dials", "pending_dials_limit"),
        ("pending_handshakes", "pending_handshakes_limit"),
        ("utp_connections", "utp_connections_limit"),
    ] {
        assert!(network[used].as_u64().unwrap() <= network[limit].as_u64().unwrap());
    }
    assert!(network["queued_contacts"].is_u64());
    assert_eq!(network["pending_handshakes_per_ip_limit"], 2);
    let output = Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .arg("health")
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(serde_json::from_str::<Value>(&text).is_err(), "{text}");
    assert!(text.contains(health["listen"].as_str().unwrap()), "{text}");
    for (command, state) in [
        ("pause", "paused"),
        ("recheck", "paused"),
        ("resume", "seeding"),
    ] {
        client(&daemon, &[command, id]).await;
        daemon.state(id, state).await;
    }
    client(&daemon, &["remove", id]).await;
    assert!(
        client(&daemon, &["list"]).await["torrents"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let rejected = Command::new(BIN)
        .args(["ctl", "list"])
        .output()
        .await
        .unwrap();
    assert_eq!(rejected.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("unrecognized subcommand 'ctl'"));

    assert_eq!(client(&daemon, &["shutdown"]).await["stopping"], true);
    assert!(
        tokio::time::timeout(Duration::from_secs(4), daemon.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn version_flags_and_color_control() {
    let mut outputs = Vec::new();
    for flag in ["-V", "--version"] {
        let out = Command::new(BIN).arg(flag).output().await.unwrap();
        assert!(
            out.status.success(),
            "{flag}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(
            text.starts_with(concat!("spill ", env!("CARGO_PKG_VERSION"), " (")),
            "{flag}: unexpected version output: {text:?}"
        );
        assert!(text.trim_end().ends_with(')'), "{flag}: {text:?}");
        outputs.push(text);
    }
    assert_eq!(outputs[0], outputs[1]);

    let colored = Command::new(BIN)
        .args(["--color=always", "--help"])
        .output()
        .await
        .unwrap();
    assert!(colored.status.success());
    assert!(String::from_utf8(colored.stdout).unwrap().contains("\x1b["));

    let plain = Command::new(BIN)
        .env("CLICOLOR_FORCE", "1")
        .args(["--color=never", "--help"])
        .output()
        .await
        .unwrap();
    assert!(plain.status.success());
    assert!(!String::from_utf8(plain.stdout).unwrap().contains("\x1b["));

    let check_json = Command::new(BIN)
        .env("SPILL_SOCKET", "/tmp/spill-env-ignored.sock")
        .args(["--color=always", "--json", "serve", "--check"])
        .output()
        .await
        .unwrap();
    assert!(check_json.status.success());
    let json_text = String::from_utf8(check_json.stdout).unwrap();
    assert!(!json_text.contains("\x1b["));
    let checked: Value = serde_json::from_str(&json_text).unwrap();
    assert_eq!(checked["valid"], true);
    assert_ne!(checked["control_socket"], "/tmp/spill-env-ignored.sock");

    let completions = Command::new(BIN)
        .args(["generate-shell-completion", "bash"])
        .output()
        .await
        .unwrap();
    assert!(completions.status.success());
    let script = String::from_utf8(completions.stdout).unwrap();
    assert!(script.contains("spill"), "{script}");

    let missing_daemon = Command::new(BIN)
        .args(["--socket", "/tmp/spill-definitely-missing.sock", "health"])
        .output()
        .await
        .unwrap();
    assert_eq!(missing_daemon.status.code(), Some(4));
    let stderr = String::from_utf8(missing_daemon.stderr).unwrap();
    assert!(stderr.contains("error: daemon unavailable:"), "{stderr}");
    assert!(
        stderr.contains("hint: Start the daemon with `spill serve`"),
        "{stderr}"
    );
}
