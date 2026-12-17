use crate::common::{Daemon, DaemonConfig, WebSeed, http, metainfo};
use crate::payload::Temp;
use base64::{Engine, prelude::BASE64_STANDARD};
use serde_json::json;
use std::{io::Write, net::SocketAddr, sync::atomic::Ordering, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn http_with_headers(
    connect: SocketAddr,
    method: &str,
    path: &str,
    host: &str,
    origin: Option<&str>,
    token: Option<&str>,
    body: &[u8],
) -> String {
    let mut stream = tokio::net::TcpStream::connect(connect).await.unwrap();
    let origin = origin
        .map(|o| format!("Origin: {o}\r\n"))
        .unwrap_or_default();
    let token = token
        .map(|t| format!("X-Spill-Token: {t}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{origin}{token}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    String::from_utf8(bytes).unwrap()
}

#[tokio::test]
async fn web_smoke_dispatches_in_process_with_csrf_protection() {
    let root = Temp::new();
    let source = WebSeed::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_listen: Some(address),
            ..Default::default()
        },
    )
    .await;
    let index = http(address, "GET", "/", None, b"").await;
    assert!(index.starts_with("HTTP/1.1 200"));
    assert!(index.contains("Selected torrent details"));
    assert!(index.contains("id=\"daemon-button\""));
    assert!(index.contains("id=\"daemon-dialog\""));
    assert!(index.contains("id=\"open-session-limits\""));
    assert!(index.contains("id=\"limits-form\""));
    assert!(index.contains("data-sort=\"downloaded_bytes\""));
    assert!(index.contains("data-sort=\"uploaded_bytes\""));
    for asset in ["/app.js", "/details.js", "/logs.js"] {
        let response = http(address, "GET", asset, None, b"").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{asset}: {response}");
        assert!(response.contains("text/javascript"));
    }
    let style = http(address, "GET", "/style.css", None, b"").await;
    assert!(style.starts_with("HTTP/1.1 200"));
    assert!(style.contains("text/css"));
    assert!(style.contains("--paper:#f3f6fa"));
    assert!(style.contains("ui-monospace"));
    let logo = http(address, "GET", "/logo.svg", None, b"").await;
    assert!(logo.starts_with("HTTP/1.1 200"));
    assert!(logo.contains("image/svg+xml"));
    let token = index
        .split("const token='")
        .nth(1)
        .unwrap()
        .split('\'')
        .next()
        .unwrap();
    let rebind = http_with_headers(
        address,
        "GET",
        "/",
        &format!("evil.example:{}", address.port()),
        None,
        None,
        b"",
    )
    .await;
    assert!(rebind.starts_with("HTTP/1.1 403"), "{rebind}");
    let denied = http(address, "POST", "/api", None, b"{\"op\":\"shutdown\"}").await;
    assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
    let denied = http(address, "POST", "/api/logs", None, b"{}").await;
    assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
    let bytes = metainfo(Some(&source.url));
    let denied = http(address, "POST", "/api/upload", None, &bytes).await;
    assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
    let bad_method = http(address, "GET", "/api", None, b"").await;
    assert!(bad_method.starts_with("HTTP/1.1 405"), "{bad_method}");
    assert!(
        daemon.call(json!({"op":"list"})).await["torrents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let output = root.0.join("web output");
    let query = format!(
        "output_dir={}",
        output.to_str().unwrap().replace(' ', "%20")
    );
    let uploaded = http(
        address,
        "POST",
        &format!("/api/upload?{query}"),
        Some(token),
        &bytes,
    )
    .await;
    assert!(uploaded.starts_with("HTTP/1.1 200"), "{uploaded}");
    let result: serde_json::Value =
        serde_json::from_str(uploaded.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(result["code"], 0, "{result}");
    let id = result["data"]["id"].as_str().unwrap().to_owned();
    daemon.state(&id, "seeding").await;
    assert_eq!(std::fs::read(output.join("x")).unwrap(), b"abc");
    let response = http(
        address,
        "POST",
        "/api",
        Some(token),
        json!({"op":"set","id":id,"values":{"upload_limit":321}})
            .to_string()
            .as_bytes(),
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 200"));
    assert!(response.contains("321"));
    assert_eq!(
        daemon.call(json!({"op":"get","id":id})).await["settings"]["upload_limit"],
        321
    );
    let caps = b"{\"op\":\"set_bandwidth\",\"upload_limit\":1048576}";
    let denied = http(address, "POST", "/api", None, caps).await;
    assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
    let saved = http(address, "POST", "/api", Some(token), caps).await;
    let response: serde_json::Value =
        serde_json::from_str(saved.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    let expected = json!({"download_limit":0,"upload_limit":1048576});
    assert_eq!(response["code"], 0, "{saved}");
    assert_eq!(response["data"], expected);
    let status = http(address, "POST", "/api", Some(token), b"{\"op\":\"status\"}").await;
    let response: serde_json::Value =
        serde_json::from_str(status.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(response["data"]["health"]["bandwidth"], expected);
    let health = http(address, "POST", "/api", Some(token), b"{\"op\":\"health\"}").await;
    assert!(health.contains(&daemon.child.id().unwrap().to_string()));
    let response: serde_json::Value =
        serde_json::from_str(health.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(response["data"]["version"], env!("CARGO_PKG_VERSION"));
    let mut log = std::fs::OpenOptions::new()
        .append(true)
        .open(root.0.join("state/debug.log"))
        .unwrap();
    writeln!(
        log,
        "old-web-log-marker\n{}\n<recent-web-log-marker>",
        "x".repeat(70 * 1024)
    )
    .unwrap();
    let logs = http(address, "POST", "/api/logs", Some(token), b"{}").await;
    assert!(logs.starts_with("HTTP/1.1 200"));
    assert!(logs.contains("cache-control: no-store"));
    let response: serde_json::Value =
        serde_json::from_str(logs.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(response["code"], 0);
    assert_eq!(response["data"]["enabled"], true);
    assert_eq!(response["data"]["truncated"], true);
    let text = response["data"]["text"].as_str().unwrap();
    assert!(text.len() <= 64 * 1024);
    assert!(text.contains("<recent-web-log-marker>"));
    assert!(!text.contains("old-web-log-marker"));
    daemon.stop().await;
}

#[tokio::test]
async fn web_add_applies_defaults_and_paused_policy_before_starting_on_ipv6() {
    let root = Temp::new();
    let source = WebSeed::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::1]:0".parse().unwrap(),
            web_listen: Some(address),
            pex: true,
            upload_limit: 321,
            active_downloads: 4,
            active_seeds: 16,
            peers: None,
            write_queue_bytes: None,
            ..Default::default()
        },
    )
    .await;
    let index = http(address, "GET", "/", None, b"").await;
    let defaults: serde_json::Value = serde_json::from_str(
        index
            .split("const addDefaults=")
            .nth(1)
            .unwrap()
            .split(';')
            .next()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(defaults["settings"]["dht"], false);
    assert_eq!(defaults["settings"]["pex"], true);
    assert_eq!(defaults["settings"]["upload_limit"], 321);
    let token = index
        .split("const token='")
        .nth(1)
        .unwrap()
        .split('\'')
        .next()
        .unwrap();
    let bytes = metainfo(Some(&source.url));
    for settings in [
        json!({"unknown":false}),
        json!({"seed_ratio":-1}),
        json!({"file_priorities":["normal","skip"]}),
    ] {
        let response = http(
            address,
            "POST",
            "/api",
            Some(token),
            json!({
                "op":"add", "metainfo":BASE64_STANDARD.encode(&bytes), "settings":settings
            })
            .to_string()
            .as_bytes(),
        )
        .await;
        let result: serde_json::Value =
            serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(result["code"], 2, "{result}");
        assert!(
            daemon.call(json!({"op":"list"})).await["torrents"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert!(!root.0.join("downloads").exists());
    }
    let settings = json!({"trackers":false,"dht":true,"pex":false,"web_seeds":false}).to_string();
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("paused", "true")
        .append_pair("settings", &settings)
        .finish();
    let uploaded = http(
        address,
        "POST",
        &format!("/api/upload?{query}"),
        Some(token),
        &bytes,
    )
    .await;
    let added: serde_json::Value =
        serde_json::from_str(uploaded.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(added["code"], 0, "{added}");
    let id = added["data"]["id"].as_str().unwrap();
    let row = daemon.state(id, "paused").await;
    assert_eq!(row["settings"]["web_seeds"], false);
    assert_eq!(row["settings"]["dht"], true);
    assert_eq!(row["settings"]["pex"], false);
    assert_eq!(row["settings"]["upload_limit"], 321);
    assert!(!root.0.join("downloads/x").exists());
    assert_eq!(daemon.call(json!({"op":"health"})).await["running"], 0);
    daemon.call(json!({"op":"resume","id":id})).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(source.hits.load(Ordering::Relaxed), 0);
    daemon
        .call(json!({"op":"set","id":id,"values":{"web_seeds":true}}))
        .await;
    daemon.state(id, "seeding").await;
    assert_eq!(source.hits.load(Ordering::Relaxed), 1);
    daemon.stop().await;
}

#[tokio::test]
async fn web_non_loopback_bind_allows_remote_hosts_while_keeping_csrf_and_token_checks() {
    let root = Temp::new();
    let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let bind: SocketAddr = format!("0.0.0.0:{port}").parse().unwrap();
    let connect: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_listen: Some(bind),
            ..Default::default()
        },
    )
    .await;
    let host = format!("nas.tailnet.ts.net:{port}");
    let index = http_with_headers(connect, "GET", "/", &host, None, None, b"").await;
    assert!(index.starts_with("HTTP/1.1 200"), "{index}");
    let token = index
        .split("const token='")
        .nth(1)
        .unwrap()
        .split('\'')
        .next()
        .unwrap();

    // Missing token is still 401.
    let no_token = http_with_headers(
        connect,
        "POST",
        "/api",
        &host,
        Some(&format!("http://{host}")),
        None,
        b"{\"op\":\"health\"}",
    )
    .await;
    assert!(no_token.starts_with("HTTP/1.1 401"), "{no_token}");

    // Cross-origin POST is still 403 even with a valid token.
    let cross_origin = http_with_headers(
        connect,
        "POST",
        "/api",
        &host,
        Some("https://evil.example"),
        Some(token),
        b"{\"op\":\"health\"}",
    )
    .await;
    assert!(cross_origin.starts_with("HTTP/1.1 403"), "{cross_origin}");

    // Same-origin HTTP and HTTPS (e.g. behind a reverse proxy) succeed.
    for scheme in ["http", "https"] {
        let ok = http_with_headers(
            connect,
            "POST",
            "/api",
            &host,
            Some(&format!("{scheme}://{host}")),
            Some(token),
            b"{\"op\":\"health\"}",
        )
        .await;
        assert!(ok.starts_with("HTTP/1.1 200"), "{scheme}: {ok}");
        assert!(ok.contains("\"code\":0"), "{scheme}: {ok}");
    }
    daemon.stop().await;
}
