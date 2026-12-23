#[cfg(target_os = "macos")]
use crate::common::multifile_metainfo;
use crate::common::{BIN, Daemon, DaemonConfig, WebSeed, metainfo};
use crate::payload::{Temp, seed_metainfo};
use std::{os::unix::fs::PermissionsExt, time::Duration};

#[tokio::test]
async fn invalid_configuration_is_rejected_before_runtime_start() {
    let root = Temp::new();
    let config = root.0.join("invalid.toml");
    let base = format!(
        r#"state_dir = {}
download_dir = {}
control_socket = {}
listen = "127.0.0.1:0"
"#,
        serde_json::json!(root.0.join("state")),
        serde_json::json!(root.0.join("downloads")),
        serde_json::json!(root.0.join("control.sock")),
    );
    for (invalid, message) in [
        (
            "active_downloads = 0\nactive_seeds = 0",
            "nonzero active cap",
        ),
        (
            r#"port_mapping_gateway = "https://192.168.1.1/root.xml""#,
            "http URL",
        ),
        (
            r#"port_mapping_gateway = "http://239.255.255.250/root.xml""#,
            "unicast host",
        ),
        (
            r#"port_mapping_gateway = "http://0.0.0.0/root.xml""#,
            "unicast host",
        ),
        (
            r#"port_mapping_gateway = "localhost""#,
            "invalid socket address",
        ),
        (r#"port_mapping_gateway = "127.0.0.1:0""#, "nonzero port"),
        (r#"port_mapping_gateway = "::1""#, "IPv4"),
        ("[defaults]\nseed_ratio = -1.0", "seed_ratio"),
        ("[defaults]\nseed_time = 315360001", "seed_time"),
        (r#"dht_bootstrap = ["missing-port"]"#, "invalid DHT routers"),
        (
            r#"dht_bootstrap = ["[ff02::1]:6881"]"#,
            "invalid DHT routers",
        ),
        (
            r#"dht_bootstrap = ["[fe80::1%2]:6881"]"#,
            "invalid DHT routers",
        ),
        ("peers = 0", "invalid torrent resource limits"),
        (
            "session_peers = 0",
            "session_peers must be between 1 and 262144",
        ),
        (
            "session_peers = 262145",
            "session_peers must be between 1 and 262144",
        ),
        ("write_queue_bytes = 0", "invalid torrent resource limits"),
        ("upload_slots = 4097", "invalid torrent resource limits"),
    ] {
        std::fs::write(&config, format!("{base}{invalid}\n")).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            tokio::process::Command::new(BIN)
                .arg("serve")
                .arg("--config")
                .arg(&config)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("invalid config must not start a runtime")
        .unwrap();
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert_eq!(result.status.code(), Some(2), "{invalid}: {stderr}");
        assert!(
            stderr.contains(message),
            "{invalid}: expected {message:?}, got {stderr}"
        );
        assert!(!root.0.join("control.sock").exists(), "{invalid}");
    }
}

#[tokio::test]
async fn platform_default_paths_work_for_daemon_and_cli() {
    let root = Temp::new();
    // Keep Darwin's default socket path within sockaddr_un's pathname limit.
    let home = Temp(std::path::Path::new("/tmp").join(root.0.file_name().unwrap()));
    std::fs::create_dir_all(home.0.join("Downloads")).unwrap();
    std::fs::write(home.0.join("Downloads/x"), b"abc").unwrap();
    let runtime = root.0.join("runtime");
    std::fs::create_dir_all(&runtime).unwrap();
    #[cfg(target_os = "macos")]
    let state = home.0.join("Library/Application Support/spill");
    #[cfg(not(target_os = "macos"))]
    let state = home.0.join(".local/state/spill");
    #[cfg(target_os = "macos")]
    let socket = state.join("spill.sock");
    #[cfg(not(target_os = "macos"))]
    let socket = runtime.join("spill.sock");
    let config = root.0.join("defaults.toml");
    std::fs::write(
        &config,
        "listen=\"127.0.0.1:0\"\nweb_listen=\"\"\nport_mapping=false\ndht_bootstrap=[]\n\
         session_download_limit=12345\nsession_upload_limit=0\ndefaults = {\n\
         dht=false,\ntrackers=false,\npex=false,\nweb_seeds=false,\n}\n",
    )
    .unwrap();
    let child = tokio::process::Command::new(BIN)
        .args(["serve", "--config"])
        .arg(config)
        .env("HOME", &home.0)
        .env("XDG_RUNTIME_DIR", &runtime)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut daemon = Daemon { child, socket };
    daemon.wait_ready().await;
    let id = daemon.add(&seed_metainfo("x", b"abc", None), None).await;
    daemon.state(&id, "seeding").await;
    assert!(state.join("catalog.sqlite").exists());
    let health = daemon.call(serde_json::json!({"op":"health"})).await;
    let listen: std::net::SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
    assert_ne!(listen.port(), 0);
    assert_eq!(health["advertised_port"], listen.port());
    assert_eq!(health["admission_closed"], false);
    let bandwidth = serde_json::json!({"download_limit":12345,"upload_limit":0});
    assert_eq!(health["bandwidth"], bandwidth);
    let status = daemon.call(serde_json::json!({"op":"status"})).await;
    assert_eq!(status["health"]["bandwidth"], bandwidth);
    let output = tokio::process::Command::new(BIN)
        .args(["--json", "get", &id])
        .env("HOME", &home.0)
        .env("XDG_RUNTIME_DIR", runtime)
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let row: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(row["id"], id);
    daemon.stop().await;

    // Verify built-in defaults and serve CLI overrides (including relative paths without HOME).
    let defaults = tokio::process::Command::new(BIN)
        .args(["--json", "serve", "--check"])
        .env("HOME", &home.0)
        .output()
        .await
        .unwrap();
    assert!(defaults.status.success(), "{defaults:?}");
    let defaults: serde_json::Value = serde_json::from_slice(&defaults.stdout).unwrap();
    assert_eq!(defaults["listen"], "[::]:6881");
    assert_eq!(defaults["web_listen"], "127.0.0.1:8080");
    assert_eq!(defaults["active_downloads"], 8);
    assert_eq!(defaults["active_seeds"], 256);

    let init = tokio::process::Command::new(BIN)
        .args(["config", "init", "--output", "-"])
        .output()
        .await
        .unwrap();
    assert!(init.status.success(), "{init:?}");
    let init_config = root.0.join("init.toml");
    std::fs::write(&init_config, &init.stdout).unwrap();
    let checked = tokio::process::Command::new(BIN)
        .args([
            "--json",
            "serve",
            "--config",
            init_config.to_str().unwrap(),
            "--check",
        ])
        .env("HOME", &home.0)
        .output()
        .await
        .unwrap();
    assert!(checked.status.success(), "{checked:?}");
    let checked: serde_json::Value = serde_json::from_slice(&checked.stdout).unwrap();
    assert_eq!(checked["listen"], "[::]:6881");

    let overridden = tokio::process::Command::new(BIN)
        .args([
            "--json",
            "--socket",
            "alt.sock",
            "serve",
            "--check",
            "--no-web",
            "--listen",
            "127.0.0.1:0",
            "--download-dir",
            "dl",
            "--state-dir",
            "st",
            "--active-downloads",
            "2",
            "--active-seeds",
            "500",
        ])
        .current_dir(&root.0)
        .env_remove("HOME")
        .output()
        .await
        .unwrap();
    assert!(overridden.status.success(), "{overridden:?}");
    let overridden: serde_json::Value = serde_json::from_slice(&overridden.stdout).unwrap();
    assert_eq!(overridden["web_listen"], serde_json::Value::Null);
    assert_eq!(overridden["listen"], "127.0.0.1:0");
    // getcwd resolves the /var symlink in Darwin's TMPDIR.
    let cwd = root.0.canonicalize().unwrap();
    assert_eq!(overridden["download_dir"], cwd.join("dl").to_str().unwrap());
    assert_eq!(overridden["state_dir"], cwd.join("st").to_str().unwrap());
    assert_eq!(
        overridden["control_socket"],
        cwd.join("alt.sock").to_str().unwrap()
    );
    assert_eq!(overridden["active_downloads"], 2);
    assert_eq!(overridden["active_seeds"], 500);
}

#[tokio::test]
async fn omitted_listen_falls_back_to_ipv4_on_ipv6_port_conflict_while_explicit_fails() {
    use serde_json::json;

    // Only run the conflict scenario if port 6881 is free on this host.
    let Ok(v4_probe) = tokio::net::UdpSocket::bind("0.0.0.0:6881").await else {
        return;
    };
    let Ok(v4_tcp_probe) = tokio::net::TcpListener::bind("0.0.0.0:6881").await else {
        return;
    };
    drop((v4_probe, v4_tcp_probe));
    let Ok(_v6_blocker) = tokio::net::UdpSocket::bind("[::1]:6881").await else {
        return;
    };

    // 1. Omitted `listen` falls back from [::]:6881 to 0.0.0.0:6881.
    let root = Temp::new();
    let config = root.0.join("omitted.toml");
    let socket = root.0.join("omitted.sock");
    let state = root.0.join("state");
    let downloads = root.0.join("downloads");
    std::fs::write(
        &config,
        format!(
            "state_dir = {:?}\ndownload_dir = {:?}\ncontrol_socket = {:?}\nweb_listen = \"\"\nport_mapping = false\ndht_bootstrap = []\n",
            state.to_str().unwrap(),
            downloads.to_str().unwrap(),
            socket.to_str().unwrap(),
        ),
    )
    .unwrap();
    let child = tokio::process::Command::new(BIN)
        .args(["serve", "--config"])
        .arg(&config)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut daemon = Daemon { child, socket };
    daemon.wait_ready().await;
    let health = daemon.call(json!({"op":"health"})).await;
    assert_eq!(health["listen"], "0.0.0.0:6881", "{health}");
    daemon.stop().await;

    // 2. Explicit `listen = "[::]:6881"` stays strict and fails to start.
    let strict_root = Temp::new();
    let strict_config = strict_root.0.join("explicit.toml");
    let strict_socket = strict_root.0.join("explicit.sock");
    std::fs::write(
        &strict_config,
        format!(
            "state_dir = {:?}\ndownload_dir = {:?}\ncontrol_socket = {:?}\nlisten = \"[::]:6881\"\nweb_listen = \"\"\nport_mapping = false\ndht_bootstrap = []\n",
            strict_root.0.join("state").to_str().unwrap(),
            strict_root.0.join("downloads").to_str().unwrap(),
            strict_socket.to_str().unwrap(),
        ),
    )
    .unwrap();
    let output = tokio::process::Command::new(BIN)
        .args(["serve", "--config", strict_config.to_str().unwrap()])
        .output()
        .await
        .unwrap();
    assert!(
        !output.status.success(),
        "explicit [::]:6881 should fail when [::1]:6881 is occupied"
    );
}

#[tokio::test]
async fn live_bandwidth_caps_preserve_omitted_values_and_reset_on_restart() {
    use serde_json::{Value, json};

    let root = Temp::new();
    DaemonConfig::default().write(&root.0);
    let path = root.0.join("config.toml");
    let config = format!(
        "session_download_limit = 12345\nsession_upload_limit = 67890\n{}",
        std::fs::read_to_string(&path).unwrap()
    );
    std::fs::write(&path, &config).unwrap();
    let mut daemon = Daemon::start_config(&root.0).await;

    let output = tokio::process::Command::new(BIN)
        .arg("--socket")
        .arg(&daemon.socket)
        .args(["--json", "set-bandwidth", "--upload", "0"])
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let live = json!({"download_limit":12345,"upload_limit":0});
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        live
    );
    assert_eq!(daemon.raw(json!({"op":"set_bandwidth"})).await["code"], 2);
    assert_eq!(daemon.call(json!({"op":"health"})).await["bandwidth"], live);
    daemon.stop().await;
    assert_eq!(std::fs::read_to_string(&path).unwrap(), config);

    let mut daemon = Daemon::start_config(&root.0).await;
    assert_eq!(
        daemon.call(json!({"op":"health"})).await["bandwidth"],
        json!({"download_limit":12345,"upload_limit":67890})
    );
    daemon.stop().await;
}

#[tokio::test]
async fn daemon_respects_inherited_umask_for_payloads_while_keeping_private_socket_and_state() {
    let root = Temp::new();
    let source = WebSeed::new().await;
    DaemonConfig::default().write(&root.0);
    let child = tokio::process::Command::new("/bin/sh")
        .args([
            "-c",
            "umask 0002 && exec \"$@\"",
            "spill",
            BIN,
            "serve",
            "--config",
        ])
        .arg(root.0.join("config.toml"))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut daemon = Daemon {
        child,
        socket: root.0.join("control.sock"),
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !daemon.socket.exists() {
            assert!(daemon.child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Personal sockets stay 0600 and state_dir stays 0700 even under umask 0002,
    // while downloaded payloads inherit the process umask (0664).
    assert_eq!(
        std::fs::metadata(&daemon.socket)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(root.0.join("state"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    let id = daemon.add(&metainfo(Some(&source.url)), None).await;
    daemon.state(&id, "seeding").await;
    assert_eq!(
        std::fs::metadata(root.0.join("downloads/x"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o664
    );
    daemon.stop().await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn macos_raises_file_limit_for_many_payload_files() {
    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    daemon.stop().await;
    let child = tokio::process::Command::new("/bin/sh")
        .args([
            "-c",
            "ulimit -S -n 256 && exec \"$@\"",
            "spill",
            BIN,
            "serve",
            "--config",
        ])
        .arg(root.0.join("config.toml"))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut daemon = Daemon {
        child,
        socket: root.0.join("control.sock"),
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !daemon.socket.exists() {
            assert!(daemon.child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    std::fs::create_dir_all(root.0.join("downloads/test")).unwrap();
    let names: Vec<_> = (0..300).map(|n| format!("file{n}")).collect();
    for name in &names {
        std::fs::write(root.0.join("downloads/test").join(name), b"abc").unwrap();
    }
    let files: Vec<_> = names
        .iter()
        .map(|name| (name.as_str(), b"abc".as_slice(), false))
        .collect();
    let bytes = multifile_metainfo("http://127.0.0.1:1/", &files);
    let id = daemon.add(&bytes, None).await;
    let row = daemon.state(&id, "seeding").await;
    assert_eq!(row["verified_bytes"], 900);
    daemon.stop().await;
}
