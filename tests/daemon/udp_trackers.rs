use crate::common::{Daemon, DaemonConfig};
use crate::payload::{Temp, seed_metainfo};
use serde_json::json;
use sha1::Digest;
use std::time::Duration;

#[tokio::test]
async fn dht_and_udp_tracker_share_the_listen_port() {
    use spill::protocol::{compact::PeersV4, tracker::udp};
    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let url = format!("udp://{}/announce", socket.local_addr().unwrap());
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            trackers: true,
            dht: true,
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let address: std::net::SocketAddr = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let (sent, received) = tokio::sync::oneshot::channel();
    let tracker = tokio::spawn(async move {
        let codec = udp::Limits {
            max_packet_len: 65507,
            max_peers: 200,
        };
        let mut bytes = [0; 4096];
        let mut sent = Some(sent);
        loop {
            let (len, source) = socket.recv_from(&mut bytes).await.unwrap();
            assert_eq!(source, address);
            let request = udp::Request::decode(&bytes[..len], codec).unwrap();
            let kind = match request.kind {
                udp::RequestKind::Connect { .. } => udp::ResponseKind::Connect {
                    connection_id: 17,
                    extensions: &[],
                },
                udp::RequestKind::Announce { .. } => udp::ResponseKind::Announce {
                    interval: 30,
                    seeders: 1,
                    leechers: 0,
                    peers: udp::Peers::V4(PeersV4::parse(&[], 0).unwrap()),
                },
                _ => panic!("unexpected tracker request"),
            };
            let reply = udp::Response {
                transaction_id: request.transaction_id,
                kind,
            }
            .encode(codec)
            .unwrap();
            socket.send_to(&reply, source).await.unwrap();
            if matches!(request.kind, udp::RequestKind::Announce { .. })
                && let Some(sent) = sent.take()
            {
                sent.send(()).unwrap();
            }
        }
    });
    let id = daemon
        .add(&seed_metainfo("x", b"abc", Some(&url)), None)
        .await;
    tokio::time::timeout(Duration::from_secs(5), received)
        .await
        .unwrap()
        .unwrap();
    daemon.state(&id, "seeding").await;
    let ping = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    ping.send_to(
        b"d1:ad2:id20:abcdefghijklmnopqrste1:q4:ping1:t2:aa1:y1:qe",
        address,
    )
    .await
    .unwrap();
    let mut bytes = [0; 4096];
    let (len, source) = tokio::time::timeout(Duration::from_secs(5), ping.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source, address);
    let reply = spill::protocol::dht::krpc::Message::parse(
        &bytes[..len],
        spill::protocol::bencode::Limits::default(),
        128,
        200,
    )
    .unwrap();
    assert_eq!(reply.transaction_id(), b"aa");
    assert!(matches!(
        reply.kind(),
        spill::protocol::dht::krpc::Kind::Response { .. }
    ));
    daemon.stop().await;
    tracker.abort();
}

#[tokio::test]
async fn dual_stack_listener_announces_to_an_ipv4_udp_tracker() {
    use spill::protocol::{compact::PeersV4, tracker::udp};
    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            trackers: true,
            pex: true,
            web_seeds: false,
            active_downloads: 4,
            active_seeds: 16,
            peers: None,
            write_queue_bytes: None,
            ..Default::default()
        },
    )
    .await;
    let address: std::net::SocketAddr = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(address.is_ipv6());
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let url = format!("udp://{}/announce", socket.local_addr().unwrap());
    let tracker = tokio::spawn(async move {
        let codec = udp::Limits {
            max_packet_len: 65507,
            max_peers: 200,
        };
        let mut bytes = [0; 4096];
        loop {
            let (length, source) = socket.recv_from(&mut bytes).await.unwrap();
            assert_eq!(source.port(), address.port());
            let request = udp::Request::decode(&bytes[..length], codec).unwrap();
            let kind = match request.kind {
                udp::RequestKind::Connect { .. } => udp::ResponseKind::Connect {
                    connection_id: 17,
                    extensions: &[],
                },
                udp::RequestKind::Announce { .. } => udp::ResponseKind::Announce {
                    interval: 30,
                    seeders: 1,
                    leechers: 0,
                    peers: udp::Peers::V4(PeersV4::parse(&[], 0).unwrap()),
                },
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
    });
    let id = daemon
        .add(&seed_metainfo("x", b"abc", Some(&url)), None)
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = daemon.call(json!({"op":"get", "id":id})).await;
            assert!(row["last_error"].is_null(), "{row}");
            if row["transfer"]["trackers"][0]["state"] == "Success" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    daemon.state(&id, "seeding").await;
    daemon.stop().await;
    tracker.abort();
    assert!(tracker.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn udp_trackers_are_independent_and_back_off_failed_announces() {
    use spill::protocol::{compact::PeersV4, tracker::udp};
    use tokio::net::UdpSocket;
    async fn tracker(
        socket: UdpSocket,
        drop_first: bool,
        sent: tokio::sync::mpsc::UnboundedSender<bool>,
    ) {
        let codec = udp::Limits {
            max_packet_len: 65507,
            max_peers: 200,
        };
        let mut dropped = false;
        let mut bytes = [0; 4096];
        loop {
            let (len, source) = socket.recv_from(&mut bytes).await.unwrap();
            let request = udp::Request::decode(&bytes[..len], codec).unwrap();
            if drop_first && !dropped {
                dropped = true;
                sent.send(false).unwrap();
                continue;
            }
            let kind = match request.kind {
                udp::RequestKind::Connect { .. } => udp::ResponseKind::Connect {
                    connection_id: 17,
                    extensions: &[],
                },
                udp::RequestKind::Announce { announce, .. } => {
                    if announce.event == udp::EVENT_STARTED {
                        sent.send(true).unwrap();
                    }
                    udp::ResponseKind::Announce {
                        interval: 30,
                        seeders: 1,
                        leechers: 0,
                        peers: udp::Peers::V4(PeersV4::parse(&[], 0).unwrap()),
                    }
                }
                _ => panic!("unexpected request"),
            };
            let reply = udp::Response {
                transaction_id: request.transaction_id,
                kind,
            }
            .encode(codec)
            .unwrap();
            socket.send_to(&reply, source).await.unwrap();
        }
    }
    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    let slow = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let fast = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let slow_url = format!("udp://{}/announce", slow.local_addr().unwrap());
    let fast_url = format!("udp://{}/announce", fast.local_addr().unwrap());
    let (slow_sent, mut slow_events) = tokio::sync::mpsc::unbounded_channel();
    let (fast_sent, mut fast_events) = tokio::sync::mpsc::unbounded_channel();
    let slow_task = tokio::spawn(tracker(slow, true, slow_sent));
    let fast_task = tokio::spawn(tracker(fast, false, fast_sent));
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            trackers: true,
            web_seeds: false,
            active_downloads: 2,
            active_seeds: 2,
            ..Default::default()
        },
    )
    .await;
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    std::fs::write(root.0.join("downloads/y"), b"abc").unwrap();
    let slow_id = daemon
        .add(&seed_metainfo("x", b"abc", Some(&slow_url)), None)
        .await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), slow_events.recv())
            .await
            .unwrap(),
        Some(false)
    );
    let fast_id = daemon
        .add(&seed_metainfo("y", b"abc", Some(&fast_url)), None)
        .await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), fast_events.recv())
            .await
            .expect("silent tracker must not block another torrent"),
        Some(true)
    );
    // Leave room for the two-second diagnostics publication after the ten-second timeout.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":slow_id})).await;
            let tracker = &row["transfer"]["trackers"][0];
            if tracker["state"] == "Error" {
                assert_eq!(tracker["exchanges"], 1);
                assert_eq!(tracker["failures"], 1);
                assert!(tracker["next_announce_ms"].as_u64().unwrap() <= 17_000);
                assert!(
                    slow_events.try_recv().is_err(),
                    "no in-exchange retransmission"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("silent UDP connect reaches inactivity timeout and tracker backoff");
    daemon.state(&slow_id, "seeding").await;
    daemon.state(&fast_id, "seeding").await;
    daemon.stop().await;
    slow_task.abort();
    fast_task.abort();
}

#[tokio::test]
async fn udp_tracker_failure_text_reaches_status_in_both_exchanges() {
    use spill::protocol::tracker::udp;
    for fail_connect in [true, false] {
        let root = Temp::new();
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let announce = format!("udp://{}/announce", socket.local_addr().unwrap());
        let tracker = tokio::spawn(async move {
            let codec = udp::Limits {
                max_packet_len: 65507,
                max_peers: 200,
            };
            let mut bytes = [0; 4096];
            loop {
                let (len, source) = socket.recv_from(&mut bytes).await.unwrap();
                let request = udp::Request::decode(&bytes[..len], codec).unwrap();
                let kind = match request.kind {
                    udp::RequestKind::Connect { .. } if !fail_connect => {
                        udp::ResponseKind::Connect {
                            connection_id: 17,
                            extensions: &[],
                        }
                    }
                    _ => udp::ResponseKind::Error(b"Unregistered torrent"),
                };
                let reply = udp::Response {
                    transaction_id: request.transaction_id,
                    kind,
                }
                .encode(codec)
                .unwrap();
                socket.send_to(&reply, source).await.unwrap();
            }
        });
        let mut bytes = format!(
            "d8:announce{}:{}4:infod6:lengthi3e4:name1:x12:piece lengthi4e6:pieces20:",
            announce.len(),
            announce
        )
        .into_bytes();
        bytes.extend_from_slice(&sha1::Sha1::digest(b"abc"));
        bytes.extend_from_slice(b"7:privatei1eee");
        let mut daemon = Daemon::start(
            &root.0,
            DaemonConfig {
                trackers: true,
                web_seeds: false,
                ..Default::default()
            },
        )
        .await;
        let id = daemon.add(&bytes, None).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = daemon.call(json!({"op":"get","id":id})).await;
                if row["transfer"]["trackers"][0]["error"] == "Unregistered torrent" {
                    assert!(row["last_error"].is_null(), "{row}");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        daemon.stop().await;
        tracker.abort();
    }
}

#[tokio::test]
async fn dual_stack_udp_tracker_falls_back_across_families_when_primary_is_blackholed() {
    use spill::protocol::{
        compact::{PeersV4, PeersV6},
        tracker::udp,
    };
    use std::net::{IpAddr, SocketAddr};

    // Discover the OS-preferred dual-stack order for localhost (e.g. ::1 then 127.0.0.1).
    let mut families = Vec::new();
    for address in tokio::net::lookup_host(("localhost", 0)).await.unwrap() {
        let ip = address.ip().to_canonical();
        if !families
            .iter()
            .any(|other: &IpAddr| other.is_ipv6() == ip.is_ipv6())
        {
            families.push(ip);
        }
    }
    assert_eq!(
        families.len(),
        2,
        "test host localhost must resolve to both IPv4 and IPv6: {families:?}"
    );
    let (primary_ip, fallback_ip) = (families[0], families[1]);

    // Bind the same UDP port on both families: primary drops packets, fallback answers.
    let (blackhole, working, port) = {
        let mut pair = None;
        for _ in 0..32 {
            let primary = tokio::net::UdpSocket::bind(SocketAddr::new(primary_ip, 0))
                .await
                .unwrap();
            let port = primary.local_addr().unwrap().port();
            if let Ok(secondary) =
                tokio::net::UdpSocket::bind(SocketAddr::new(fallback_ip, port)).await
            {
                pair = Some((primary, secondary, port));
                break;
            }
        }
        pair.expect("bind matching UDP port on both loopback families")
    };

    let (primary_hit_tx, primary_hit_rx) = tokio::sync::oneshot::channel();
    let blackhole_task = tokio::spawn(async move {
        let mut bytes = [0; 4096];
        let mut hit = Some(primary_hit_tx);
        loop {
            let _ = blackhole.recv_from(&mut bytes).await.unwrap();
            if let Some(tx) = hit.take() {
                let _ = tx.send(());
            }
        }
    });

    let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
    let working_task = tokio::spawn(async move {
        let codec = udp::Limits {
            max_packet_len: 65507,
            max_peers: 200,
        };
        let mut bytes = [0; 4096];
        let mut stopped = Some(stopped_tx);
        loop {
            let (len, source) = working.recv_from(&mut bytes).await.unwrap();
            let request = udp::Request::decode(&bytes[..len], codec).unwrap();
            let kind = match request.kind {
                udp::RequestKind::Connect { .. } => udp::ResponseKind::Connect {
                    connection_id: 99,
                    extensions: &[],
                },
                udp::RequestKind::Announce { announce, .. } => {
                    if announce.event == udp::EVENT_STOPPED
                        && let Some(tx) = stopped.take()
                    {
                        let _ = tx.send(());
                    }
                    let peers = if fallback_ip.is_ipv4() {
                        udp::Peers::V4(PeersV4::parse(&[], 0).unwrap())
                    } else {
                        udp::Peers::V6(PeersV6::parse(&[], 0).unwrap())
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
            working.send_to(&reply, source).await.unwrap();
        }
    });

    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            trackers: true,
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let url = format!("udp://localhost:{port}/announce");
    let id = daemon
        .add(&seed_metainfo("x", b"abc", Some(&url)), None)
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            assert!(row["last_error"].is_null(), "{row}");
            if row["transfer"]["trackers"][0]["state"] == "Success" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("fallback family should complete announce well before 10s connect timeout");
    tokio::time::timeout(Duration::from_secs(1), primary_hit_rx)
        .await
        .expect("primary family should have been attempted first")
        .unwrap();

    daemon.stop().await;
    tokio::time::timeout(Duration::from_secs(2), stopped_rx)
        .await
        .expect("stopped announce should also fall back within shutdown timeout")
        .unwrap();
    blackhole_task.abort();
    working_task.abort();
}

#[tokio::test]
async fn dual_stack_udp_tracker_falls_back_when_primary_drops_announce() {
    use spill::protocol::{
        compact::{PeersV4, PeersV6},
        tracker::udp,
    };
    use std::net::{IpAddr, SocketAddr};

    let mut families = Vec::new();
    for address in tokio::net::lookup_host(("localhost", 0)).await.unwrap() {
        let ip = address.ip().to_canonical();
        if !families
            .iter()
            .any(|other: &IpAddr| other.is_ipv6() == ip.is_ipv6())
        {
            families.push(ip);
        }
    }
    assert_eq!(families.len(), 2, "localhost must resolve to both families");
    let (primary_ip, fallback_ip) = (families[0], families[1]);

    let (half_broken, working, port) = {
        let mut pair = None;
        for _ in 0..32 {
            let primary = tokio::net::UdpSocket::bind(SocketAddr::new(primary_ip, 0))
                .await
                .unwrap();
            let port = primary.local_addr().unwrap().port();
            if let Ok(secondary) =
                tokio::net::UdpSocket::bind(SocketAddr::new(fallback_ip, port)).await
            {
                pair = Some((primary, secondary, port));
                break;
            }
        }
        pair.expect("bind matching UDP port on both loopback families")
    };

    // Primary answers Connect immediately, then silently drops Announce.
    let (announce_dropped_tx, announce_dropped_rx) = tokio::sync::oneshot::channel();
    let half_broken_task = tokio::spawn(async move {
        let codec = udp::Limits {
            max_packet_len: 65507,
            max_peers: 200,
        };
        let mut bytes = [0; 4096];
        let mut tx = Some(announce_dropped_tx);
        loop {
            let (len, source) = half_broken.recv_from(&mut bytes).await.unwrap();
            let request = udp::Request::decode(&bytes[..len], codec).unwrap();
            match request.kind {
                udp::RequestKind::Connect { .. } => {
                    let reply = udp::Response {
                        transaction_id: request.transaction_id,
                        kind: udp::ResponseKind::Connect {
                            connection_id: 55,
                            extensions: &[],
                        },
                    }
                    .encode(codec)
                    .unwrap();
                    half_broken.send_to(&reply, source).await.unwrap();
                }
                udp::RequestKind::Announce { .. } => {
                    if let Some(tx) = tx.take() {
                        let _ = tx.send(());
                    }
                }
                _ => {}
            }
        }
    });

    let working_task = tokio::spawn(async move {
        let codec = udp::Limits {
            max_packet_len: 65507,
            max_peers: 200,
        };
        let mut bytes = [0; 4096];
        loop {
            let (len, source) = working.recv_from(&mut bytes).await.unwrap();
            let request = udp::Request::decode(&bytes[..len], codec).unwrap();
            let kind = match request.kind {
                udp::RequestKind::Connect { .. } => udp::ResponseKind::Connect {
                    connection_id: 88,
                    extensions: &[],
                },
                udp::RequestKind::Announce { .. } => {
                    let peers = if fallback_ip.is_ipv4() {
                        udp::Peers::V4(PeersV4::parse(&[], 0).unwrap())
                    } else {
                        udp::Peers::V6(PeersV6::parse(&[], 0).unwrap())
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
            working.send_to(&reply, source).await.unwrap();
        }
    });

    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            trackers: true,
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let url = format!("udp://localhost:{port}/announce");
    let id = daemon
        .add(&seed_metainfo("x", b"abc", Some(&url)), None)
        .await;
    tokio::time::timeout(Duration::from_secs(2), announce_dropped_rx)
        .await
        .expect("primary should have answered Connect and received Announce")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            assert!(row["last_error"].is_null(), "{row}");
            if row["transfer"]["trackers"][0]["state"] == "Success" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("fallback family should complete announce after primary drops Announce");

    daemon.stop().await;
    half_broken_task.abort();
    working_task.abort();
}

#[tokio::test]
async fn dual_stack_udp_tracker_preserves_full_timeout_for_slow_primary() {
    use spill::protocol::{
        compact::{PeersV4, PeersV6},
        tracker::udp,
    };
    use std::net::{IpAddr, SocketAddr};

    let mut families = Vec::new();
    for address in tokio::net::lookup_host(("localhost", 0)).await.unwrap() {
        let ip = address.ip().to_canonical();
        if !families
            .iter()
            .any(|other: &IpAddr| other.is_ipv6() == ip.is_ipv6())
        {
            families.push(ip);
        }
    }
    assert_eq!(families.len(), 2, "localhost must resolve to both families");
    let (primary_ip, fallback_ip) = (families[0], families[1]);

    let (slow_primary, blackhole_alt, port) = {
        let mut pair = None;
        for _ in 0..32 {
            let primary = tokio::net::UdpSocket::bind(SocketAddr::new(primary_ip, 0))
                .await
                .unwrap();
            let port = primary.local_addr().unwrap().port();
            if let Ok(secondary) =
                tokio::net::UdpSocket::bind(SocketAddr::new(fallback_ip, port)).await
            {
                pair = Some((primary, secondary, port));
                break;
            }
        }
        pair.expect("bind matching UDP port on both loopback families")
    };

    // Primary answers Connect immediately, delays the initial Announce by 6s (past the 2s stagger
    // and past a 5s cutoff, well within the 10s exchange timeout), and answers stopped promptly.
    let primary_socket = std::sync::Arc::new(slow_primary);
    let slow_task = tokio::spawn({
        let socket = primary_socket.clone();
        async move {
            let codec = udp::Limits {
                max_packet_len: 65507,
                max_peers: 200,
            };
            let mut bytes = [0; 4096];
            loop {
                let (len, source) = socket.recv_from(&mut bytes).await.unwrap();
                let request = udp::Request::decode(&bytes[..len], codec).unwrap();
                match request.kind {
                    udp::RequestKind::Connect { .. } => {
                        let reply = udp::Response {
                            transaction_id: request.transaction_id,
                            kind: udp::ResponseKind::Connect {
                                connection_id: 66,
                                extensions: &[],
                            },
                        }
                        .encode(codec)
                        .unwrap();
                        socket.send_to(&reply, source).await.unwrap();
                    }
                    udp::RequestKind::Announce { announce, .. } => {
                        let delay = if announce.event == udp::EVENT_STOPPED {
                            Duration::ZERO
                        } else {
                            Duration::from_secs(6)
                        };
                        let socket = socket.clone();
                        let transaction_id = request.transaction_id;
                        tokio::spawn(async move {
                            if !delay.is_zero() {
                                tokio::time::sleep(delay).await;
                            }
                            let peers = if primary_ip.is_ipv4() {
                                udp::Peers::V4(PeersV4::parse(&[], 0).unwrap())
                            } else {
                                udp::Peers::V6(PeersV6::parse(&[], 0).unwrap())
                            };
                            let reply = udp::Response {
                                transaction_id,
                                kind: udp::ResponseKind::Announce {
                                    interval: 30,
                                    seeders: 1,
                                    leechers: 0,
                                    peers,
                                },
                            }
                            .encode(codec)
                            .unwrap();
                            let _ = socket.send_to(&reply, source).await;
                        });
                    }
                    _ => {}
                }
            }
        }
    });

    // Alternate family silently drops everything; record that stagger still attempted it.
    let (alt_hit_tx, alt_hit_rx) = tokio::sync::oneshot::channel();
    let alt_task = tokio::spawn(async move {
        let mut bytes = [0; 4096];
        let mut tx = Some(alt_hit_tx);
        loop {
            let _ = blackhole_alt.recv_from(&mut bytes).await.unwrap();
            if let Some(tx) = tx.take() {
                let _ = tx.send(());
            }
        }
    });

    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), b"abc").unwrap();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            listen: "[::]:0".parse().unwrap(),
            trackers: true,
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let url = format!("udp://localhost:{port}/announce");
    let id = daemon
        .add(&seed_metainfo("x", b"abc", Some(&url)), None)
        .await;
    tokio::time::timeout(Duration::from_secs(5), alt_hit_rx)
        .await
        .expect("alternate family should be probed after stagger delay")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            assert!(row["last_error"].is_null(), "{row}");
            if row["transfer"]["trackers"][0]["state"] == "Success" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("slow 6s primary should still succeed within its full 10s announce timeout");

    daemon.stop().await;
    slow_task.abort();
    alt_task.abort();
}
