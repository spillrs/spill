use super::{transport_daemon, utp_tracker, wait_transport};
use crate::payload::{Temp, seed_metainfo};
use serde_json::json;
use std::time::Duration;

async fn tcp_fallback(utp: bool) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = Temp::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    // Bind the UDP side without reading it, making silence deterministic on every OS.
    let silent = tokio::net::UdpSocket::bind(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (url, tracker) = utp_tracker(listener.local_addr().unwrap()).await;
    let meta = seed_metainfo("x", b"abc", Some(&url));
    let mut daemon = transport_daemon(&root.0, utp).await;
    let at = std::time::Instant::now();
    let id = daemon.add(&meta, None).await;
    let (mut peer, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert!(at.elapsed() < Duration::from_secs(2));
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await.unwrap();
    let (mut handshake, _) = spill::protocol::peer::Handshake::decode(&hello).unwrap();
    handshake.peer_id = [42; 20];
    peer.write_all(&handshake.encode()).await.unwrap();
    wait_transport(&daemon, &id, "tcp").await;
    if utp {
        let mut packet = [0; 1500];
        assert!(
            silent.try_recv_from(&mut packet).is_err(),
            "TCP-first dial must not send a uTP SYN when TCP succeeds"
        );
    }
    if !utp {
        let address: std::net::SocketAddr = daemon.call(json!({"op":"health"})).await["listen"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut bytes = Vec::new();
        spill::protocol::utp::Packet {
            header: spill::protocol::utp::Header {
                kind: spill::protocol::utp::Kind::Syn,
                connection_id: 55,
                timestamp_us: 0,
                timestamp_diff_us: 0,
                wnd_size: 65536,
                seq_nr: 7,
                ack_nr: 0,
            },
            sack: None,
            payload: &[],
        }
        .encode(&mut bytes);
        socket.send_to(&bytes, address).await.unwrap();
        let mut reply = [0; 1500];
        let (n, _) = tokio::time::timeout(Duration::from_secs(1), socket.recv_from(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            spill::protocol::utp::Packet::decode(&reply[..n])
                .unwrap()
                .header
                .kind,
            spill::protocol::utp::Kind::Reset
        );
    }
    daemon.stop().await;
    tracker.abort();
}

#[tokio::test]
async fn dial_prefers_tcp_and_falls_back_to_utp_when_tcp_refuses() {
    tcp_fallback(true).await;

    // Without a TCP listener on the peer port, TCP refuses immediately and falls back to uTP.
    let root = Temp::new();
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (url, tracker) = utp_tracker(udp.local_addr().unwrap()).await;
    let meta = seed_metainfo("x", b"abc", Some(&url));
    let mut daemon = transport_daemon(&root.0, true).await;
    daemon.add(&meta, None).await;
    let mut packet = [0; 1500];
    let (n, _) = tokio::time::timeout(Duration::from_secs(3), udp.recv_from(&mut packet))
        .await
        .expect("uTP fallback SYN after TCP refusal")
        .unwrap();
    let syn = spill::protocol::utp::Packet::decode(&packet[..n]).unwrap();
    assert_eq!(syn.header.kind, spill::protocol::utp::Kind::Syn);
    assert_ne!(syn.header.timestamp_us, 0, "SYN uses the mux clock");
    daemon.stop().await;
    tracker.abort();
}

#[tokio::test]
async fn utp_disabled_resets_syn_and_dials_tcp_directly() {
    tcp_fallback(false).await;
}

async fn tcp_recovers_after_failure(utp: bool) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = Temp::new();
    // Reserve a port with no TCP listener (and a silent UDP socket when utp=true so
    // both TCP refusal and uTP timeout are recorded on the first dial).
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target = udp.local_addr().unwrap();
    let (url, tracker) = utp_tracker(target).await;
    let meta = seed_metainfo("x", b"abc", Some(&url));
    let mut daemon = transport_daemon(&root.0, utp).await;
    let id = daemon.add(&meta, None).await;
    if utp {
        // Wait for the uTP fallback SYN, then let the 3s uTP connect timeout expire.
        let mut packet = [0; 1500];
        tokio::time::timeout(Duration::from_secs(3), udp.recv_from(&mut packet))
            .await
            .expect("initial uTP fallback SYN")
            .unwrap();
    }
    // Wait until the first dial attempt has finished and failed.
    tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            let health = daemon.call(json!({"op":"health"})).await;
            let exchanges = row["transfer"]["trackers"][0]["exchanges"]
                .as_u64()
                .unwrap_or(0);
            let queued = health["network"]["queued_contacts"].as_u64().unwrap();
            let pending = health["network"]["pending_dials"].as_u64().unwrap();
            if exchanges >= 1 && queued == 0 && pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("initial failed dial must complete");

    // Now bring a TCP peer online at the exact same address and reannounce.
    let listener = tokio::net::TcpListener::bind(target).await.unwrap();
    daemon.call(json!({"op":"reannounce","id":id})).await;
    let (mut peer, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("subsequent dial must still retry TCP after prior failure")
        .unwrap();
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await.unwrap();
    let (mut handshake, _) = spill::protocol::peer::Handshake::decode(&hello).unwrap();
    handshake.peer_id = [43; 20];
    peer.write_all(&handshake.encode()).await.unwrap();
    wait_transport(&daemon, &id, "tcp").await;
    daemon.stop().await;
    tracker.abort();
}

#[tokio::test]
async fn contact_retries_tcp_after_both_transports_fail() {
    tcp_recovers_after_failure(true).await;
}

#[tokio::test]
async fn tcp_only_mode_retries_tcp_after_refusal() {
    tcp_recovers_after_failure(false).await;
}
