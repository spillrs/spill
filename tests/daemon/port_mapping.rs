use crate::common::{Daemon, DaemonConfig, WebSeed, metainfo, peer_frame, raw_peer};
use crate::payload::{Temp, seed_metainfo};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::time::Duration;

async fn mapping_daemon(root: &std::path::Path, gateway: &str, enabled: bool) -> Daemon {
    Daemon::start(
        root,
        DaemonConfig {
            port_mapping: enabled,
            port_mapping_gateway: Some(gateway.to_owned()),
            trackers: true,
            peers: None,
            write_queue_bytes: None,
            active_downloads: 4,
            active_seeds: 16,
            ..Default::default()
        },
    )
    .await
}

#[tokio::test]
async fn nat_pmp_maps_renews_advertises_and_deletes_on_shutdown() {
    use axum::{Router, extract::RawQuery, routing::get};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let gateway = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let gateway_address = gateway.local_addr().unwrap();
    let granted = std::sync::Arc::new(std::sync::atomic::AtomicU16::new(0));
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Vec<u8>>::new()));
    let responder = tokio::spawn({
        let granted = granted.clone();
        let requests = requests.clone();
        async move {
            let mut bytes = [0; 64];
            loop {
                let (n, source) = gateway.recv_from(&mut bytes).await.unwrap();
                let request = &bytes[..n];
                requests.lock().unwrap().push(request.to_vec());
                assert_eq!(request[0], 0);
                let mut response = vec![0, request[1] + 128, 0, 0, 0, 0, 0, 1];
                if request[1] == 0 {
                    assert_eq!(n, 2);
                    response.extend_from_slice(&[203, 0, 113, 7]);
                } else {
                    assert_eq!(n, 12);
                    assert!(matches!(request[1], 1 | 2));
                    let external = granted.load(Ordering::Relaxed);
                    response.extend_from_slice(&request[4..6]);
                    let external = if external == 0 {
                        u16::from_be_bytes([request[6], request[7]])
                    } else {
                        external
                    };
                    response.extend_from_slice(&external.to_be_bytes());
                    let lifetime = u32::from_be_bytes(request[8..12].try_into().unwrap());
                    assert!(matches!(lifetime, 0 | 7200));
                    response.extend_from_slice(
                        &(if lifetime == 0 { 0u32 } else { 2u32 }).to_be_bytes(),
                    );
                }
                gateway.send_to(&response, source).await.unwrap();
            }
        }
    });
    let mut daemon = mapping_daemon(&root.0, &gateway_address.to_string(), true).await;
    let health = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let health = daemon.call(json!({"op":"health"})).await;
            if health["port_mapping"]["protocol"] == "nat-pmp" {
                break health;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let address: std::net::SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
    assert_eq!(health["advertised_port"], address.port());
    assert_eq!(health["port_mapping"]["external_tcp_port"], address.port());
    assert_eq!(health["port_mapping"]["external_udp_port"], address.port());
    assert_eq!(health["port_mapping"]["external_ip"], "203.0.113.7");
    assert!(health["port_mapping"]["next_renewal"].is_u64());

    let tracker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", tracker.local_addr().unwrap());
    let (announces, mut received) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new().route(
        "/announce",
        get(move |RawQuery(query): RawQuery| {
            let announces = announces.clone();
            async move {
                let params: std::collections::HashMap<_, _> =
                    url::form_urlencoded::parse(query.as_ref().unwrap().as_bytes())
                        .into_owned()
                        .collect();
                announces
                    .send((
                        params["port"].parse::<u16>().unwrap(),
                        params.get("event").cloned().unwrap_or_default(),
                    ))
                    .unwrap();
                b"d8:intervali300e12:min intervali2e5:peers0:e".to_vec()
            }
        }),
    );
    let tracker_task = tokio::spawn(async move { axum::serve(tracker, app).await.unwrap() });
    let bytes = seed_metainfo("x", b"abc", Some(&url));
    let hash = spill::protocol::metainfo::Metainfo::parse(&bytes, Default::default())
        .unwrap()
        .info_hash()
        .wire_key();
    let id = daemon.add(&bytes, None).await;
    daemon.state(&id, "seeding").await;
    let started = std::time::Instant::now();
    let first = tokio::time::timeout(Duration::from_secs(5), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, (address.port(), "started".to_owned()));
    let external = if address.port() == 54321 {
        54322
    } else {
        54321
    };
    granted.store(external, Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let health = daemon.call(json!({"op":"health"})).await;
            if health["advertised_port"] == external {
                assert_eq!(health["port_mapping"]["external_tcp_port"], external);
                assert_eq!(health["port_mapping"]["external_udp_port"], external);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let mut peer = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut reserved = [0; 8];
    reserved[5] = 0x10;
    peer.write_all(
        &spill::protocol::peer::Handshake {
            reserved,
            info_hash: hash,
            peer_id: [42; 20],
        }
        .encode(),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut handshake = [0; 68];
        peer.read_exact(&mut handshake).await.unwrap();
        loop {
            let frame = peer_frame(&mut peer).await;
            if frame[4..].starts_with(&[20, 0]) {
                let hello = spill::protocol::bencode::decode(&frame[6..], Default::default()).unwrap();
                assert!(matches!(hello.get(b"p").unwrap().value(), spill::protocol::bencode::Value::Integer(p) if *p == i64::from(external)));
                break;
            }
        }
    }).await.unwrap();
    daemon.call(json!({"op":"reannounce","id":id})).await;
    let next = tokio::time::timeout(Duration::from_secs(5), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next, (external, String::new()));
    assert!(started.elapsed() >= Duration::from_secs(1));
    drop(peer);
    daemon.stop().await;
    let requests = requests.lock().unwrap();
    for opcode in [1, 2] {
        assert!(
            requests
                .iter()
                .any(|r| r[1] == opcode && r[8..12] == 7200u32.to_be_bytes())
        );
        assert!(
            requests
                .iter()
                .any(|r| r[1] == opcode && r[8..12] == [0; 4] && r[6..8] == [0; 2])
        );
    }
    for request in requests.iter().filter(|r| r[1] != 0) {
        assert_eq!(request[4..6], address.port().to_be_bytes());
        if request[8..12] != [0; 4] {
            if request[1] == 2 {
                assert_eq!(request[6..8], address.port().to_be_bytes());
            } else {
                assert!(
                    request[6..8] == address.port().to_be_bytes()
                        || request[6..8] == external.to_be_bytes()
                );
            }
        }
    }
    assert!(
        requests
            .iter()
            .any(|r| r[1] == 1 && r[6..8] == external.to_be_bytes())
    );
    responder.abort();
    tracker_task.abort();
}

#[tokio::test]
async fn upnp_maps_leases_falls_back_to_permanent_and_deletes_on_shutdown() {
    use axum::{
        Router,
        http::{HeaderMap, StatusCode},
        routing::{get, post},
    };
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    for fault in [None, Some(725), Some(718)] {
        let root = Temp::new();
        let requests = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let first_add = Arc::new(AtomicBool::new(true));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let gateway = format!("{origin}/rootDesc.xml");
        let (base, control) = match fault {
            None => (
                format!("<URLBase>{origin}/descriptions/</URLBase>"),
                "../ctl".to_owned(),
            ),
            Some(725) => (String::new(), "/ctl".to_owned()),
            _ => (String::new(), format!("{origin}/ctl")),
        };
        let description = format!(
            "<?xml version=\"1.0\"?><root>{base}<device><serviceList><service><serviceType>urn:schemas-upnp-org:service:WANIPConnection:2</serviceType><controlURL>{control}</controlURL></service></serviceList></device></root>"
        );
        let router = Router::new().route("/rootDesc.xml", get(move || {
            let description = description.clone();
            async move { description }
        })).route("/ctl", post({
            let requests = requests.clone();
            move |headers: HeaderMap, body: String| {
                let requests = requests.clone();
                let first_add = first_add.clone();
                async move {
                    assert!(headers["content-type"].to_str().unwrap().starts_with("text/xml"));
                    let header = headers["soapaction"].to_str().unwrap();
                    let action = header.strip_prefix('"').unwrap().strip_suffix('"').unwrap()
                        .strip_prefix("urn:schemas-upnp-org:service:WANIPConnection:2#").unwrap();
                    assert!(body.contains(&format!("<u:{action} xmlns:u=\"urn:schemas-upnp-org:service:WANIPConnection:2\">")));
                    requests.lock().unwrap().push((action.to_owned(), body));
                    let error = if action == "AddPortMapping" {
                        match fault {
                            Some(725) if first_add.swap(false, Ordering::Relaxed) => Some(725),
                            Some(718) => Some(718),
                            _ => None,
                        }
                    } else { None };
                    let (status, reply) = if let Some(code) = error {
                        (StatusCode::INTERNAL_SERVER_ERROR, format!("<s:Fault><faultcode>s:Client</faultcode><detail><UPnPError xmlns=\"urn:schemas-upnp-org:control-1-0\"><errorCode>{code}</errorCode></UPnPError></detail></s:Fault>"))
                    } else {
                        let fields = match action {
                            "GetExternalIPAddress" => "<NewExternalIPAddress>203.0.113.8</NewExternalIPAddress>",
                            "AddPortMapping" | "DeletePortMapping" => "",
                            _ => panic!("unexpected action {action}"),
                        };
                        (StatusCode::OK, format!("<u:{action}Response xmlns:u=\"urn:schemas-upnp-org:service:WANIPConnection:2\">{fields}</u:{action}Response>"))
                    };
                    (status, [("content-type", "text/xml")], format!("<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body>{reply}</s:Body></s:Envelope>"))
                }
            }
        }));
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let source = WebSeed::new().await;
        let mut daemon = mapping_daemon(&root.0, &gateway, true).await;
        let id = daemon.add(&metainfo(Some(&source.url)), None).await;
        daemon.state(&id, "seeding").await;
        assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), b"abc");
        let health = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let health = daemon.call(json!({"op":"health"})).await;
                if health["port_mapping"]["protocol"] == "upnp"
                    || health["port_mapping"]["last_error"].is_string()
                {
                    break health;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let address: std::net::SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
        let mapping = &health["port_mapping"];
        assert_eq!(health["advertised_port"], address.port());
        if fault == Some(718) {
            assert!(
                mapping["last_error"]
                    .as_str()
                    .unwrap()
                    .contains("UPnP error 718"),
                "{health}"
            );
            assert!(mapping["protocol"].is_null());
        } else {
            assert_eq!(mapping["protocol"], "upnp");
            assert_eq!(mapping["external_ip"], "203.0.113.8");
            assert_eq!(mapping["external_tcp_port"], address.port());
            assert_eq!(mapping["external_udp_port"], address.port());
            assert!(mapping["last_error"].is_null());
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            assert!((now + 3590..=now + 3600).contains(&mapping["next_renewal"].as_u64().unwrap()));
        }
        daemon.stop().await;
        let requests = requests.lock().unwrap();
        let adds: Vec<_> = requests
            .iter()
            .filter(|(action, _)| action == "AddPortMapping")
            .collect();
        assert_eq!(
            adds.len(),
            if fault == Some(718) {
                1
            } else if fault == Some(725) {
                3
            } else {
                2
            }
        );
        for (n, (_, body)) in adds.iter().enumerate() {
            for (key, value) in [
                ("NewRemoteHost", "".to_owned()),
                ("NewExternalPort", address.port().to_string()),
                ("NewInternalPort", address.port().to_string()),
                ("NewInternalClient", "127.0.0.1".into()),
                ("NewEnabled", "1".into()),
                ("NewPortMappingDescription", "spill".into()),
                (
                    "NewLeaseDuration",
                    if fault == Some(725) && n != 0 {
                        "0"
                    } else {
                        "7200"
                    }
                    .into(),
                ),
            ] {
                assert!(body.contains(&format!("<{key}>{value}</{key}>")), "{body}");
            }
        }
        let deletes: Vec<_> = requests
            .iter()
            .filter(|(action, _)| action == "DeletePortMapping")
            .collect();
        if fault == Some(718) {
            assert!(deletes.is_empty());
        } else {
            assert_eq!(deletes.len(), 2);
            for protocol in ["TCP", "UDP"] {
                assert!(adds.iter().any(|(_, body)| {
                    body.contains(&format!("<NewProtocol>{protocol}</NewProtocol>"))
                }));
                assert!(deletes.iter().any(|(_, body)| {
                    body.contains(&format!("<NewProtocol>{protocol}</NewProtocol>"))
                        && body.contains(&format!(
                            "<NewExternalPort>{}</NewExternalPort>",
                            address.port()
                        ))
                        && body.contains("<NewRemoteHost></NewRemoteHost>")
                }));
            }
        }
        server.abort();
    }
}

#[tokio::test]
async fn port_mapping_failure_is_nonfatal_and_disabled_sends_nothing() {
    for enabled in [true, false] {
        let root = Temp::new();
        let gateway = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let source = WebSeed::new().await;
        let mut daemon =
            mapping_daemon(&root.0, &gateway.local_addr().unwrap().to_string(), enabled).await;
        let id = daemon.add(&metainfo(Some(&source.url)), None).await;
        daemon.state(&id, "seeding").await;
        assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), b"abc");
        let health = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let health = daemon.call(json!({"op":"health"})).await;
                if !enabled || health["port_mapping"]["last_error"].is_string() {
                    break health;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let address: std::net::SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
        assert_eq!(health["advertised_port"], address.port());
        assert_eq!(health["port_mapping"]["enabled"], enabled);
        assert!(health["port_mapping"]["protocol"].is_null());
        let mut bytes = [0; 64];
        let received =
            tokio::time::timeout(Duration::from_millis(500), gateway.recv_from(&mut bytes)).await;
        assert_eq!(received.is_ok(), enabled);
        let hash = spill::protocol::metainfo::Metainfo::parse(
            &metainfo(Some(&source.url)),
            Default::default(),
        )
        .unwrap()
        .info_hash()
        .wire_key();
        let mut peer = raw_peer(&address.to_string(), hash, 43).await;
        use tokio::io::AsyncWriteExt;
        peer.write_all(&[0, 0, 0, 1, 2]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if peer_frame(&mut peer).await == [0, 0, 0, 1, 1] {
                    break;
                }
            }
            peer.write_all(&[0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3])
                .await
                .unwrap();
            loop {
                let frame = peer_frame(&mut peer).await;
                if frame.get(4) == Some(&7) {
                    assert_eq!(&frame[13..], b"abc");
                    break;
                }
            }
        })
        .await
        .unwrap();
        drop(peer);
        daemon.stop().await;
    }
}

#[tokio::test]
async fn dual_stack_listener_maps_ipv4_ports_and_ipv6_only_skips_mapping() {
    use axum::{
        Router,
        http::{HeaderMap, StatusCode},
        routing::{get, post},
    };
    use std::sync::{Arc, Mutex};

    // Part A: Dual-stack [::]:0 maps via NAT-PMP and deletes on shutdown.
    let root = Temp::new();
    let gateway = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let gateway_address = gateway.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let responder = tokio::spawn({
        let requests = requests.clone();
        async move {
            let mut bytes = [0; 64];
            loop {
                let (n, source) = gateway.recv_from(&mut bytes).await.unwrap();
                let request = &bytes[..n];
                requests.lock().unwrap().push(request.to_vec());
                let mut response = vec![0, request[1] + 128, 0, 0, 0, 0, 0, 1];
                if request[1] == 0 {
                    response.extend_from_slice(&[203, 0, 113, 9]);
                } else {
                    response.extend_from_slice(&request[4..6]);
                    response.extend_from_slice(&request[6..8]);
                    let lifetime = u32::from_be_bytes(request[8..12].try_into().unwrap());
                    response.extend_from_slice(
                        &(if lifetime == 0 { 0u32 } else { 7200u32 }).to_be_bytes(),
                    );
                }
                gateway.send_to(&response, source).await.unwrap();
            }
        }
    });
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            port_mapping: true,
            port_mapping_gateway: Some(gateway_address.to_string()),
            ..Default::default()
        },
    )
    .await;
    let health = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let health = daemon.call(json!({"op":"health"})).await;
            if health["port_mapping"]["protocol"] == "nat-pmp" {
                break health;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let address: std::net::SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
    assert!(
        address.is_ipv6() && address.ip().is_unspecified(),
        "{address}"
    );
    assert_eq!(health["advertised_port"], address.port());
    assert_eq!(health["port_mapping"]["external_tcp_port"], address.port());
    assert_eq!(health["port_mapping"]["external_udp_port"], address.port());
    assert_eq!(health["port_mapping"]["external_ip"], "203.0.113.9");
    daemon.stop().await;
    {
        let requests = requests.lock().unwrap();
        for opcode in [1, 2] {
            assert!(
                requests
                    .iter()
                    .any(|r| r[1] == opcode && r[8..12] == [0; 4] && r[6..8] == [0; 2])
            );
        }
    }
    responder.abort();

    // Part B: Dual-stack [::]:0 maps via UPnP with a concrete IPv4 NewInternalClient.
    let root = Temp::new();
    let upnp_requests = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let description = format!(
        "<?xml version=\"1.0\"?><root><device><serviceList><service><serviceType>urn:schemas-upnp-org:service:WANIPConnection:2</serviceType><controlURL>{origin}/ctl</controlURL></service></serviceList></device></root>"
    );
    let router = Router::new()
        .route(
            "/rootDesc.xml",
            get(move || {
                let description = description.clone();
                async move { description }
            }),
        )
        .route(
            "/ctl",
            post({
                let upnp_requests = upnp_requests.clone();
                move |headers: HeaderMap, body: String| {
                    let upnp_requests = upnp_requests.clone();
                    async move {
                        let action = headers["soapaction"]
                            .to_str()
                            .unwrap()
                            .trim_matches('"')
                            .strip_prefix("urn:schemas-upnp-org:service:WANIPConnection:2#")
                            .unwrap()
                            .to_owned();
                        upnp_requests.lock().unwrap().push((action.clone(), body));
                        let fields = match action.as_str() {
                            "GetExternalIPAddress" => {
                                "<NewExternalIPAddress>203.0.113.10</NewExternalIPAddress>"
                            }
                            _ => "",
                        };
                        (
                            StatusCode::OK,
                            [("content-type", "text/xml")],
                            format!(
                                "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body><u:{action}Response xmlns:u=\"urn:schemas-upnp-org:service:WANIPConnection:2\">{fields}</u:{action}Response></s:Body></s:Envelope>"
                            ),
                        )
                    }
                }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            port_mapping: true,
            port_mapping_gateway: Some(format!("{origin}/rootDesc.xml")),
            ..Default::default()
        },
    )
    .await;
    let health = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let health = daemon.call(json!({"op":"health"})).await;
            if health["port_mapping"]["protocol"] == "upnp" {
                break health;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let address: std::net::SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
    assert_eq!(health["port_mapping"]["external_ip"], "203.0.113.10");
    assert_eq!(health["port_mapping"]["external_tcp_port"], address.port());
    assert_eq!(health["port_mapping"]["external_udp_port"], address.port());
    daemon.stop().await;
    {
        let upnp_requests = upnp_requests.lock().unwrap();
        let adds: Vec<_> = upnp_requests
            .iter()
            .filter(|(action, _)| action == "AddPortMapping")
            .collect();
        assert_eq!(adds.len(), 2);
        for (_, body) in adds {
            assert!(
                body.contains("<NewInternalClient>127.0.0.1</NewInternalClient>"),
                "{body}"
            );
        }
        assert_eq!(
            upnp_requests
                .iter()
                .filter(|(action, _)| action == "DeletePortMapping")
                .count(),
            2
        );
    }
    server.abort();

    // Part C: Specific IPv6-only listener skips IPv4 port mapping without sending packets.
    let root = Temp::new();
    let quiet_gateway = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::1]:0".parse().unwrap(),
            port_mapping: true,
            port_mapping_gateway: Some(quiet_gateway.local_addr().unwrap().to_string()),
            ..Default::default()
        },
    )
    .await;
    let health = daemon.call(json!({"op":"health"})).await;
    assert_eq!(health["port_mapping"]["enabled"], true);
    assert!(health["port_mapping"]["protocol"].is_null());
    assert!(
        health["port_mapping"]["last_error"]
            .as_str()
            .unwrap()
            .contains("IPv4 or dual-stack"),
        "{health}"
    );
    let mut buf = [0; 64];
    assert!(
        tokio::time::timeout(
            Duration::from_millis(300),
            quiet_gateway.recv_from(&mut buf)
        )
        .await
        .is_err()
    );
    daemon.stop().await;
}

#[tokio::test]
async fn dual_stack_nat_pmp_remapped_port_stays_ipv4_only() {
    use spill::protocol::{
        compact::{PeersV4, PeersV6},
        dht::krpc,
        tracker::udp,
    };
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();

    // NAT-PMP gateway always grants an external port distinct from the local listen port.
    let gateway = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let gateway_address = gateway.local_addr().unwrap();
    let responder = tokio::spawn(async move {
        let mut bytes = [0; 64];
        loop {
            let (n, source) = gateway.recv_from(&mut bytes).await.unwrap();
            let request = &bytes[..n];
            let mut response = vec![0, request[1] + 128, 0, 0, 0, 0, 0, 1];
            if request[1] == 0 {
                response.extend_from_slice(&[203, 0, 113, 11]);
            } else {
                let internal = u16::from_be_bytes([request[4], request[5]]);
                let external: u16 = if internal == 54321 { 54322 } else { 54321 };
                response.extend_from_slice(&request[4..6]);
                response.extend_from_slice(&external.to_be_bytes());
                let lifetime = u32::from_be_bytes(request[8..12].try_into().unwrap());
                response
                    .extend_from_slice(&(if lifetime == 0 { 0u32 } else { 7200u32 }).to_be_bytes());
            }
            gateway.send_to(&response, source).await.unwrap();
        }
    });

    // IPv4 and IPv6 UDP trackers that record the announced port.
    let v4_socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let v6_socket = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
    let v4_url = format!("udp://{}/announce", v4_socket.local_addr().unwrap());
    let v6_url = format!("udp://{}/announce", v6_socket.local_addr().unwrap());
    let (v4_tx, v4_rx) = tokio::sync::oneshot::channel();
    let (v6_tx, v6_rx) = tokio::sync::oneshot::channel();
    let spawn_udp_tracker =
        |socket: tokio::net::UdpSocket, is_v6: bool, tx: tokio::sync::oneshot::Sender<u16>| {
            tokio::spawn(async move {
                let codec = udp::Limits {
                    max_packet_len: 65507,
                    max_peers: 200,
                };
                let mut bytes = [0; 4096];
                let mut tx = Some(tx);
                loop {
                    let (len, source) = socket.recv_from(&mut bytes).await.unwrap();
                    let request = udp::Request::decode(&bytes[..len], codec).unwrap();
                    let kind = match request.kind {
                        udp::RequestKind::Connect { .. } => udp::ResponseKind::Connect {
                            connection_id: 77,
                            extensions: &[],
                        },
                        udp::RequestKind::Announce { announce, .. } => {
                            if let Some(tx) = tx.take() {
                                let _ = tx.send(announce.port);
                            }
                            let peers = if is_v6 {
                                udp::Peers::V6(PeersV6::parse(&[], 0).unwrap())
                            } else {
                                udp::Peers::V4(PeersV4::parse(&[], 0).unwrap())
                            };
                            udp::ResponseKind::Announce {
                                interval: 30,
                                seeders: 1,
                                leechers: 0,
                                peers,
                            }
                        }
                        _ => panic!("unexpected tracker request"),
                    };
                    let reply = udp::Response {
                        transaction_id: request.transaction_id,
                        kind,
                    }
                    .encode(codec)
                    .unwrap();
                    socket.send_to(&reply, source).await.unwrap();
                }
            })
        };
    let v4_tracker = spawn_udp_tracker(v4_socket, false, v4_tx);
    let v6_tracker = spawn_udp_tracker(v6_socket, true, v6_tx);

    // IPv6 DHT bootstrap router refers to an IPv6 DHT routing node that records announce_peer.
    let dht_router_v6 = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
    let dht_router_addr = dht_router_v6.local_addr().unwrap();
    let dht_node_v6 = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
    let dht_node_addr = dht_node_v6.local_addr().unwrap();
    let node_id = [0x42u8; 20];
    let mut compact_node6 = Vec::with_capacity(38);
    compact_node6.extend_from_slice(&node_id);
    compact_node6.extend_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
    compact_node6.extend_from_slice(&dht_node_addr.port().to_be_bytes());
    let dht_router_task = tokio::spawn(async move {
        let mut bytes = [0; 4096];
        let router_id = [0x41u8; 20];
        loop {
            let (len, source) = dht_router_v6.recv_from(&mut bytes).await.unwrap();
            let message = krpc::Message::parse(
                &bytes[..len],
                spill::protocol::bencode::Limits::default(),
                128,
                200,
            )
            .unwrap();
            let tid = message.transaction_id();
            let mut out = b"d1:rd2:id20:".to_vec();
            out.extend_from_slice(&router_id);
            out.extend_from_slice(b"6:nodes638:");
            out.extend_from_slice(&compact_node6);
            out.extend_from_slice(b"e1:t");
            out.extend_from_slice(format!("{}:", tid.len()).as_bytes());
            out.extend_from_slice(tid);
            out.extend_from_slice(b"1:y1:re");
            dht_router_v6.send_to(&out, source).await.unwrap();
        }
    });
    let (dht_port_tx, dht_port_rx) = tokio::sync::oneshot::channel();
    let dht_task = tokio::spawn(async move {
        let mut bytes = [0; 4096];
        let mut tx = Some(dht_port_tx);
        loop {
            let (len, source) = dht_node_v6.recv_from(&mut bytes).await.unwrap();
            let message = krpc::Message::parse(
                &bytes[..len],
                spill::protocol::bencode::Limits::default(),
                128,
                200,
            )
            .unwrap();
            let krpc::Kind::Query { query, .. } = message.kind() else {
                continue;
            };
            let tid = message.transaction_id();
            let reply = match query {
                krpc::Query::Ping | krpc::Query::FindNode { .. } => {
                    let mut out = b"d1:rd2:id20:".to_vec();
                    out.extend_from_slice(&node_id);
                    out.extend_from_slice(b"6:nodes60:e1:t");
                    out.extend_from_slice(format!("{}:", tid.len()).as_bytes());
                    out.extend_from_slice(tid);
                    out.extend_from_slice(b"1:y1:re");
                    out
                }
                krpc::Query::GetPeers { .. } => {
                    let mut out = b"d1:rd2:id20:".to_vec();
                    out.extend_from_slice(&node_id);
                    out.extend_from_slice(b"6:nodes60:5:token4:tok1e1:t");
                    out.extend_from_slice(format!("{}:", tid.len()).as_bytes());
                    out.extend_from_slice(tid);
                    out.extend_from_slice(b"1:y1:re");
                    out
                }
                krpc::Query::AnnouncePeer { port, .. } => {
                    if let Some(p) = port
                        && let Some(tx) = tx.take()
                    {
                        let _ = tx.send(p);
                    }
                    let mut out = b"d1:rd2:id20:".to_vec();
                    out.extend_from_slice(&node_id);
                    out.extend_from_slice(b"e1:t");
                    out.extend_from_slice(format!("{}:", tid.len()).as_bytes());
                    out.extend_from_slice(tid);
                    out.extend_from_slice(b"1:y1:re");
                    out
                }
                krpc::Query::Get { .. } | krpc::Query::Put { .. } | krpc::Query::Unknown { .. } => {
                    continue;
                }
            };
            dht_node_v6.send_to(&reply, source).await.unwrap();
        }
    });

    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            port_mapping: true,
            port_mapping_gateway: Some(gateway_address.to_string()),
            dht: true,
            dht_bootstrap: vec![dht_router_addr.to_string()],
            trackers: true,
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let health = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let health = daemon.call(json!({"op":"health"})).await;
            if health["port_mapping"]["protocol"] == "nat-pmp" {
                break health;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let listen: SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
    let local_port = listen.port();
    let external_port = if local_port == 54321 { 54322 } else { 54321 };
    assert_eq!(health["advertised_port"], external_port);

    // Build metainfo with both IPv4 and IPv6 trackers (separate tiers so both announce).
    let base = seed_metainfo("x", b"abc", Some(&v4_url));
    let mut torrent_bytes = format!(
        "d8:announce{}:{v4_url}13:announce-listll{}:{v4_url}el{}:{v6_url}ee4:info",
        v4_url.len(),
        v4_url.len(),
        v6_url.len(),
    )
    .into_bytes();
    let info_pos = base
        .windows(6)
        .position(|w| w == b"4:info")
        .expect("info dict");
    torrent_bytes.extend_from_slice(&base[info_pos + 6..]);
    let hash = spill::protocol::metainfo::Metainfo::parse(&torrent_bytes, Default::default())
        .unwrap()
        .info_hash()
        .wire_key();
    let id = daemon.add(&torrent_bytes, None).await;
    daemon
        .call(json!({"op":"set","id":id,"values":{"announce_all_tiers":true}}))
        .await;
    daemon.state(&id, "seeding").await;

    // 1. UDP trackers: IPv4 gets external_port, IPv6 gets local_port.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), v4_rx)
            .await
            .unwrap()
            .unwrap(),
        external_port
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), v6_rx)
            .await
            .unwrap()
            .unwrap(),
        local_port
    );

    // 2. IPv6 DHT announce_peer advertises local_port, not external_port.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), dht_port_rx)
            .await
            .unwrap()
            .unwrap(),
        local_port
    );

    // 3. BEP-10 extended handshake: IPv4 peer gets external_port, IPv6 peer gets local_port.
    for (target, expected_port, peer_byte) in [
        (
            SocketAddr::from(([127, 0, 0, 1], local_port)),
            external_port,
            51u8,
        ),
        (
            SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, local_port)),
            local_port,
            52u8,
        ),
    ] {
        let mut peer = tokio::net::TcpStream::connect(target).await.unwrap();
        let mut reserved = [0; 8];
        reserved[5] = 0x10;
        peer.write_all(
            &spill::protocol::peer::Handshake {
                reserved,
                info_hash: hash,
                peer_id: [peer_byte; 20],
            }
            .encode(),
        )
        .await
        .unwrap();
        let advertised = tokio::time::timeout(Duration::from_secs(5), async {
            let mut handshake = [0; 68];
            peer.read_exact(&mut handshake).await.unwrap();
            loop {
                let frame = peer_frame(&mut peer).await;
                if frame[4..].starts_with(&[20, 0]) {
                    let hello =
                        spill::protocol::bencode::decode(&frame[6..], Default::default()).unwrap();
                    let spill::protocol::bencode::Value::Integer(p) =
                        hello.get(b"p").unwrap().value()
                    else {
                        panic!("missing p in extended handshake");
                    };
                    break *p as u16;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(advertised, expected_port, "peer target {target}");
    }

    daemon.stop().await;
    responder.abort();
    v4_tracker.abort();
    v6_tracker.abort();
    dht_router_task.abort();
    dht_task.abort();
}

#[tokio::test]
async fn dual_stack_nat_pmp_hostname_http_trackers_match_connection_family() {
    use axum::{Router, extract::RawQuery, routing::get};
    use std::net::SocketAddr;

    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();

    // NAT-PMP gateway grants an external IPv4 port distinct from the local listen port.
    let gateway = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let gateway_address = gateway.local_addr().unwrap();
    let responder = tokio::spawn(async move {
        let mut bytes = [0; 64];
        loop {
            let (n, source) = gateway.recv_from(&mut bytes).await.unwrap();
            let request = &bytes[..n];
            let mut response = vec![0, request[1] + 128, 0, 0, 0, 0, 0, 1];
            if request[1] == 0 {
                response.extend_from_slice(&[203, 0, 113, 12]);
            } else {
                let internal = u16::from_be_bytes([request[4], request[5]]);
                let external: u16 = if internal == 54321 { 54322 } else { 54321 };
                response.extend_from_slice(&request[4..6]);
                response.extend_from_slice(&external.to_be_bytes());
                let lifetime = u32::from_be_bytes(request[8..12].try_into().unwrap());
                response
                    .extend_from_slice(&(if lifetime == 0 { 0u32 } else { 7200u32 }).to_be_bytes());
            }
            gateway.send_to(&response, source).await.unwrap();
        }
    });

    // Three HTTP trackers: IPv6-only via `localhost`, IPv4-only via `localhost`,
    // and IPv4-only via an IPv4-mapped IPv6 literal (`[::ffff:127.0.0.1]`).
    let v6_listener = tokio::net::TcpListener::bind("[::1]:0").await.unwrap();
    let v4_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mapped_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let v6_url = format!(
        "http://localhost:{}/announce",
        v6_listener.local_addr().unwrap().port()
    );
    let v4_url = format!(
        "http://localhost:{}/announce",
        v4_listener.local_addr().unwrap().port()
    );
    let mapped_url = format!(
        "http://[::ffff:127.0.0.1]:{}/announce",
        mapped_listener.local_addr().unwrap().port()
    );
    let (v6_tx, mut v6_rx) = tokio::sync::mpsc::unbounded_channel();
    let (v4_tx, mut v4_rx) = tokio::sync::mpsc::unbounded_channel();
    let (mapped_tx, mut mapped_rx) = tokio::sync::mpsc::unbounded_channel();
    let spawn_http_tracker =
        |listener: tokio::net::TcpListener, tx: tokio::sync::mpsc::UnboundedSender<u16>| {
            let app = Router::new().route(
                "/announce",
                get(move |RawQuery(query): RawQuery| {
                    let tx = tx.clone();
                    async move {
                        let params: std::collections::HashMap<_, _> =
                            url::form_urlencoded::parse(query.as_ref().unwrap().as_bytes())
                                .into_owned()
                                .collect();
                        let _ = tx.send(params["port"].parse::<u16>().unwrap());
                        b"d8:intervali300e5:peers0:e".to_vec()
                    }
                }),
            );
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() })
        };
    let v6_task = spawn_http_tracker(v6_listener, v6_tx);
    let v4_task = spawn_http_tracker(v4_listener, v4_tx);
    let mapped_task = spawn_http_tracker(mapped_listener, mapped_tx);

    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            port_mapping: true,
            port_mapping_gateway: Some(gateway_address.to_string()),
            trackers: true,
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let health = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let health = daemon.call(json!({"op":"health"})).await;
            if health["port_mapping"]["protocol"] == "nat-pmp" {
                break health;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let listen: SocketAddr = health["listen"].as_str().unwrap().parse().unwrap();
    let local_port = listen.port();
    let external_port = if local_port == 54321 { 54322 } else { 54321 };
    assert_eq!(health["advertised_port"], external_port);

    let base = seed_metainfo("x", b"abc", Some(&v6_url));
    let mut torrent_bytes = format!(
        "d8:announce{}:{v6_url}13:announce-listll{}:{v6_url}el{}:{v4_url}el{}:{mapped_url}ee4:info",
        v6_url.len(),
        v6_url.len(),
        v4_url.len(),
        mapped_url.len(),
    )
    .into_bytes();
    let info_pos = base
        .windows(6)
        .position(|w| w == b"4:info")
        .expect("info dict");
    torrent_bytes.extend_from_slice(&base[info_pos + 6..]);
    let id = daemon.add(&torrent_bytes, None).await;
    daemon
        .call(json!({"op":"set","id":id,"values":{"announce_all_tiers":true}}))
        .await;
    daemon.state(&id, "seeding").await;

    // Hostname tracker connected over IPv6 must receive local_port, not external_port.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), v6_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        local_port
    );
    // Hostname tracker connected over IPv4 must receive the NAT-PMP external_port.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), v4_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        external_port
    );
    // IPv4-mapped IPv6 literal (`[::ffff:127.0.0.1]`) connects over IPv4 and gets external_port.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), mapped_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        external_port
    );

    daemon.stop().await;
    responder.abort();
    v6_task.abort();
    v4_task.abort();
    mapped_task.abort();
}
