use crate::payload::{Temp, seed_metainfo};
use spill::{
    engine::{
        profile::Profile,
        session::{DhtOptions, Limits, NetworkOptions, Session, dht::SavedState},
        settings::TorrentSettings,
        torrent::{Destination, RunPolicy, TorrentOptions, TorrentPhase, TorrentSource},
    },
    protocol::{
        dht::{Contact, NodeId},
        magnet::Magnet,
    },
};
use std::{io, time::Duration};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dht_is_lazy_respects_execution_policy_and_retains_final_state() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for capable in [false, true] {
            let id = NodeId([7; 20]);
            let session = Session::bind(
                NetworkOptions {
                    listen: "127.0.0.1:0".parse().unwrap(),
                    dht: capable.then_some(DhtOptions {
                        saved: Some(SavedState {
                            id,
                            nodes: Vec::new(),
                        }),
                        routers: Vec::new(),
                    }),
                    ..Default::default()
                },
                Limits::default(),
            )
            .await
            .unwrap();
            assert!(session.dht_state().await.unwrap().is_none());
            let root = Temp::new();
            std::fs::write(root.0.join("x"), b"abc").unwrap();
            let profile = Profile::default();
            for (private, run, enabled) in [
                (false, RunPolicy::Recheck, true),
                (true, RunPolicy::Persistent, true),
                (false, RunPolicy::Persistent, false),
                (false, RunPolicy::Persistent, true),
            ] {
                let mut bytes = seed_metainfo("x", b"abc", None);
                if private {
                    bytes.truncate(bytes.len() - 2);
                    bytes.extend_from_slice(b"7:privatei1eee");
                }
                let meta = spill::engine::parse_owned(&bytes).unwrap();
                let mut options = TorrentOptions::new(
                    TorrentSource::Metainfo(meta),
                    Destination::Open(root.0.clone()),
                );
                options.profile = profile;
                options.settings = TorrentSettings {
                    dht: enabled,
                    trackers: false,
                    pex: false,
                    web_seeds: false,
                    ..Default::default()
                };
                options.run = run;
                let handle = session.admit(options).unwrap();
                handle.wait_complete().await.unwrap();
                let state = session.dht_state().await.unwrap();
                assert_eq!(
                    state.is_some(),
                    capable && enabled && !private && run != RunPolicy::Recheck
                );
                if let Some(state) = state {
                    assert_eq!(state.id, id);
                    assert!(state.nodes.is_empty());
                }
                handle.stop().await.unwrap();
                assert!(session.torrent(handle.info_hash()).is_none());
            }
            let (first, second) = tokio::join!(session.shutdown(), session.shutdown());
            first.unwrap();
            second.unwrap();
            let state = session.dht_state().await.unwrap();
            assert_eq!(state.is_some(), capable);
            if let Some(state) = state {
                assert_eq!(state.id, id);
            }
        }
    })
    .await
    .expect("lazy session DHT");
}

#[tokio::test]
async fn cancelled_dht_initialization_waits_remain_owned_through_shutdown() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                dht: Some(DhtOptions {
                    saved: None,
                    routers: Vec::new(),
                }),
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let magnet = Magnet::parse(
            "magnet:?xt=urn:btih:0123456789012345678901234567890123456789",
            Default::default(),
        )
        .unwrap();
        let mut handle = session
            .inspect(
                magnet.clone(),
                Profile::default(),
                TorrentSettings {
                    trackers: false,
                    ..Default::default()
                },
            )
            .unwrap();
        while handle.snapshot().progress.phase != TorrentPhase::ResolvingMetadata {
            assert!(handle.changed().await);
        }
        let mut resolve = Box::pin(handle.wait_metadata());
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(resolve.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(resolve);
        let mut snapshot = Box::pin(session.dht_state());
        std::future::poll_fn(|cx| {
            let _ = std::future::Future::poll(snapshot.as_mut(), cx);
            std::task::Poll::Ready(())
        })
        .await;
        drop(snapshot);
        session.shutdown().await.unwrap();
        assert!(handle.outcome().await.cleanup_complete);
        assert_eq!(
            handle.wait_metadata().await.unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
        assert!(
            session
                .inspect(magnet, Profile::default(), Default::default())
                .is_err()
        );
        if let Ok(Some(state)) = session.dht_state().await {
            assert!(state.nodes.is_empty());
        }
        session.shutdown().await.unwrap();
    })
    .await
    .expect("cancelled DHT waits and joined shutdown");
}

#[tokio::test]
async fn invalid_dht_capabilities_are_rejected_before_binding() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    for (listen, routers, saved) in [
        (
            listener.local_addr().unwrap(),
            vec!["invalid".to_owned()],
            None,
        ),
        ("[ff02::1]:0".parse().unwrap(), Vec::new(), None),
        (
            listener.local_addr().unwrap(),
            Vec::new(),
            Some(SavedState {
                id: NodeId([0; 20]),
                nodes: vec![Contact {
                    id: NodeId([1; 20]),
                    address: "224.0.0.1:6881".parse().unwrap(),
                }],
            }),
        ),
    ] {
        let error = Session::bind(
            NetworkOptions {
                listen,
                dht: Some(DhtOptions { saved, routers }),
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .expect_err("invalid DHT capability");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}

#[tokio::test]
async fn empty_bootstrap_wakes_dht_lookup_when_verified_hint_arrives() {
    use spill::protocol::bencode::{self, Node, Value};
    use std::collections::BTreeMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpStream, UdpSocket};

    tokio::time::timeout(Duration::from_secs(10), async {
        let root = Temp::new();
        std::fs::write(root.0.join("x"), b"abc").unwrap();
        let meta = spill::engine::parse_owned(&seed_metainfo("x", b"abc", None)).unwrap();
        let key = meta.info_hash().wire_key();

        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                dht: Some(DhtOptions {
                    routers: Vec::new(),
                    saved: None,
                }),
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();

        let mut opts = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Adopt(root.0.clone()),
        );
        opts.diagnostics = true;
        opts.settings = TorrentSettings {
            dht: true,
            trackers: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let mut handle = session.admit(opts).unwrap();
        handle.wait_complete().await.unwrap();

        // Wait until the initial lookup fails on the empty routing table and enters its 30s retry wait.
        loop {
            let snap = handle.snapshot();
            if snap.diagnostics.as_ref().is_some_and(|d| {
                d.dht
                    .first()
                    .is_some_and(|s| s.error.as_deref() == Some("NotConnected"))
            }) {
                break;
            }
            assert!(handle.changed().await);
        }

        // Mock DHT node answering ping, get_peers, and announce_peer.
        let dht_node = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_port = dht_node.local_addr().unwrap().port();
        let remote = tokio::spawn(async move {
            let mut packet = [0; 4096];
            loop {
                let (len, from) = dht_node.recv_from(&mut packet).await.unwrap();
                let doc = bencode::decode(&packet[..len], Default::default()).unwrap();
                let Value::Bytes(tx) = doc.get(b"t").unwrap().value() else {
                    unreachable!()
                };
                let Value::Bytes(method) = doc.get(b"q").unwrap().value() else {
                    unreachable!()
                };
                let mut fields =
                    BTreeMap::from([(b"id".as_slice(), Node::new(Value::Bytes(&[9; 20])))]);
                if method == b"get_peers" {
                    fields.insert(b"token", Node::new(Value::Bytes(b"token")));
                    fields.insert(b"values", Node::new(Value::List(Vec::new())));
                }
                let reply = Node::new(Value::Dictionary(BTreeMap::from([
                    (b"r".as_slice(), Node::new(Value::Dictionary(fields))),
                    (b"t", Node::new(Value::Bytes(tx))),
                    (b"y", Node::new(Value::Bytes(b"r"))),
                ])));
                let encoded = bencode::encode(&reply, Default::default()).unwrap();
                dht_node.send_to(&encoded, from).await.unwrap();
            }
        });

        // Connect a peer and send a BEP 5 PORT hint pointing to the mock DHT node.
        let mut peer = TcpStream::connect(session.local_addr()).await.unwrap();
        let mut hello = [0u8; 68];
        hello[0] = 19;
        hello[1..20].copy_from_slice(b"BitTorrent protocol");
        hello[27] = 0x01; // DHT bit
        hello[28..48].copy_from_slice(&key);
        hello[48..68].fill(0x55);
        peer.write_all(&hello).await.unwrap();
        let mut reply_hello = [0u8; 68];
        peer.read_exact(&mut reply_hello).await.unwrap();
        let mut port_msg = [0, 0, 0, 3, 9, 0, 0];
        port_msg[5..7].copy_from_slice(&dht_port.to_be_bytes());
        peer.write_all(&port_msg).await.unwrap();

        // Must wake and announce well before the 30-second RETRY timer.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snap = handle.snapshot();
                if snap
                    .diagnostics
                    .as_ref()
                    .is_some_and(|d| d.dht.first().is_some_and(|s| s.announced > 0))
                {
                    break;
                }
                assert!(handle.changed().await);
            }
        })
        .await
        .expect("verified hint must wake sleeping DHT lookup before 30s retry");

        drop(peer);
        handle.stop().await.unwrap();
        session.shutdown().await.unwrap();
        remote.abort();
    })
    .await
    .expect("empty bootstrap wakes lookup on verified hint");
}

async fn bind_dht_session(id: NodeId, nodes: Vec<Contact>) -> Session {
    let session = Session::bind(
        NetworkOptions {
            listen: "127.0.0.1:0".parse().unwrap(),
            allow_local_network: true,
            dht: Some(DhtOptions {
                saved: Some(SavedState { id, nodes }),
                routers: Vec::new(),
            }),
            ..Default::default()
        },
        Limits::default(),
    )
    .await
    .unwrap();
    // Lazily start the DHT node so it answers queries immediately.
    let _ = session.dht_get_mutable([0; 32], b"", None).await;
    session
}

async fn wait_dht_contacts(session: &Session, expected: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if session
                .dht_state()
                .await
                .unwrap()
                .is_some_and(|s| s.nodes.len() >= expected)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected DHT contacts to verify");
}

async fn raw_krpc(
    socket: &tokio::net::UdpSocket,
    target: std::net::SocketAddr,
    packet: &[u8],
    tx: &[u8],
) -> Vec<u8> {
    use spill::protocol::dht::krpc;

    socket.send_to(packet, target).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut buf = vec![0u8; 4096];
        loop {
            let (len, from) = socket.recv_from(&mut buf).await.unwrap();
            if from != target {
                continue;
            }
            let reply = &buf[..len];
            if let Ok(msg) = krpc::Message::parse(reply, Default::default(), 64, 100)
                && !matches!(msg.kind(), krpc::Kind::Query { .. })
                && msg.transaction_id() == tx
            {
                return reply.to_vec();
            }
        }
    })
    .await
    .expect("KRPC reply timeout")
}

#[tokio::test]
async fn bep44_disabled_and_empty_dht_errors() {
    let keypair = spill::protocol::dht::MutableKeypair::from_seed([1; 32]);
    let item = keypair.sign(b"", 1, b"12:Hello World!").unwrap();

    // Offline and DHT-disabled sessions return Unsupported.
    for session in [
        Session::offline(Limits::default()),
        Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                dht: None,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap(),
    ] {
        assert_eq!(
            session
                .dht_get_mutable(keypair.public_key(), b"", None)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::Unsupported
        );
        assert_eq!(
            session
                .dht_put_mutable(&item, None)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::Unsupported
        );
        session.shutdown().await.unwrap();
    }

    // Empty routers + no saved contacts finishes bootstrap and returns NotConnected promptly.
    let empty = Session::bind(
        NetworkOptions {
            listen: "127.0.0.1:0".parse().unwrap(),
            allow_local_network: true,
            dht: Some(DhtOptions {
                saved: None,
                routers: Vec::new(),
            }),
            ..Default::default()
        },
        Limits::default(),
    )
    .await
    .unwrap();
    let get_err = tokio::time::timeout(
        Duration::from_secs(2),
        empty.dht_get_mutable(keypair.public_key(), b"", None),
    )
    .await
    .expect("empty DHT get must not hang")
    .unwrap_err();
    assert_eq!(get_err.kind(), io::ErrorKind::NotConnected);
    let put_err = tokio::time::timeout(Duration::from_secs(2), empty.dht_put_mutable(&item, None))
        .await
        .expect("empty DHT put must not hang")
        .unwrap_err();
    assert_eq!(put_err.kind(), io::ErrorKind::NotConnected);
    empty.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bep44_mutable_put_get_salted_and_refresh_without_stale_cas() {
    use spill::protocol::dht::MutableKeypair;

    tokio::time::timeout(Duration::from_secs(15), async {
        let id_b = NodeId([0x10; 20]);
        let id_c = NodeId([0x20; 20]);
        let id_a = NodeId([0x30; 20]);
        let id_reader = NodeId([0x40; 20]);

        let node_b = bind_dht_session(id_b, Vec::new()).await;
        let contact_b = Contact {
            id: id_b,
            address: node_b.local_addr(),
        };
        let node_c = bind_dht_session(id_c, vec![contact_b]).await;
        let contact_c = Contact {
            id: id_c,
            address: node_c.local_addr(),
        };
        wait_dht_contacts(&node_c, 1).await;

        // Refill node_b's 5 qps/IP token bucket after node_c's bootstrap before starting client_a.
        tokio::time::sleep(Duration::from_millis(650)).await;
        let client_a = bind_dht_session(id_a, vec![contact_b, contact_c]).await;
        wait_dht_contacts(&client_a, 2).await;
        tokio::time::sleep(Duration::from_millis(650)).await;
        let reader = bind_dht_session(id_reader, vec![contact_b, contact_c]).await;
        wait_dht_contacts(&reader, 2).await;

        let kp = MutableKeypair::from_seed([0xaa; 32]);

        tokio::time::sleep(Duration::from_millis(650)).await;
        let v1_unsalted = kp.sign(b"", 1, b"12:Hello World!").unwrap();
        let report = client_a.dht_put_mutable(&v1_unsalted, None).await.unwrap();
        assert_eq!(report.stored, 2);
        assert_eq!(report.cas_conflicts, 0);
        assert_eq!(report.seq_conflicts, 0);
        assert!(report.verified_conflict.is_none());

        let got = reader
            .dht_get_mutable(kp.public_key(), b"", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, v1_unsalted);
        assert_eq!(
            reader
                .dht_get_mutable(kp.public_key(), b"", Some(1))
                .await
                .unwrap(),
            None
        );

        tokio::time::sleep(Duration::from_millis(850)).await;
        let v1_salted = kp.sign(b"feed-a", 1, b"6:salted").unwrap();
        let report = client_a.dht_put_mutable(&v1_salted, None).await.unwrap();
        assert_eq!(report.stored, 2);
        let got_salted = reader
            .dht_get_mutable(kp.public_key(), b"feed-a", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got_salted, v1_salted);

        // Already-applied identical-item refresh does NOT fail on stale CAS.
        tokio::time::sleep(Duration::from_millis(850)).await;
        let v6 = kp.sign(b"", 6, b"5:seq-6").unwrap();
        let report = client_a.dht_put_mutable(&v6, Some(1)).await.unwrap();
        assert_eq!(report.stored, 2);
        assert_eq!(report.cas_conflicts, 0);
        tokio::time::sleep(Duration::from_millis(450)).await;
        let refresh = client_a.dht_put_mutable(&v6, Some(5)).await.unwrap();
        assert_eq!(refresh.stored, 2);
        assert_eq!(refresh.cas_conflicts, 0);
        assert_eq!(refresh.seq_conflicts, 0);
        assert!(refresh.verified_conflict.is_none());

        for s in [reader, client_a, node_c, node_b] {
            s.shutdown().await.unwrap();
        }
    })
    .await
    .expect("BEP 44 salted/unsalted put, get, and idempotent refresh");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bep44_early_abort_on_verified_conflict_and_replica_disagreement() {
    use spill::protocol::dht::{MutableKeypair, OwnedQuery, krpc};
    use tokio::net::UdpSocket;

    tokio::time::timeout(Duration::from_secs(15), async {
        // Early abort on verified_conflict must NOT write an older item to empty replicas.
        let id_b = NodeId([0x11; 20]);
        let id_c = NodeId([0x21; 20]);
        let node_b = bind_dht_session(id_b, Vec::new()).await;
        let node_c = bind_dht_session(id_c, Vec::new()).await;
        let contact_b = Contact {
            id: id_b,
            address: node_b.local_addr(),
        };
        let contact_c = Contact {
            id: id_c,
            address: node_c.local_addr(),
        };

        let kp_abort = MutableKeypair::from_seed([0xbb; 32]);
        let seq5 = kp_abort.sign(b"abort", 5, b"5:newer").unwrap();
        let seq4 = kp_abort.sign(b"abort", 4, b"5:older").unwrap();
        let seq5_conflict = kp_abort.sign(b"abort", 5, b"8:diverged").unwrap();

        let only_b = bind_dht_session(NodeId([0x50; 20]), vec![contact_b]).await;
        wait_dht_contacts(&only_b, 1).await;
        tokio::time::sleep(Duration::from_millis(450)).await;
        assert_eq!(only_b.dht_put_mutable(&seq5, None).await.unwrap().stored, 1);

        tokio::time::sleep(Duration::from_millis(650)).await;
        let client_a = bind_dht_session(NodeId([0x31; 20]), vec![contact_b, contact_c]).await;
        wait_dht_contacts(&client_a, 2).await;

        tokio::time::sleep(Duration::from_millis(650)).await;
        for attempt in [&seq4, &seq5_conflict] {
            let report = client_a.dht_put_mutable(attempt, None).await.unwrap();
            assert_eq!(report.stored, 0);
            assert_eq!(report.cas_conflicts, 0);
            assert_eq!(report.seq_conflicts, 0);
            assert_eq!(report.verified_conflict.as_ref(), Some(&seq5));
        }

        // Direct KRPC `get` to node_c confirms no write was dispatched to the empty replica.
        let probe = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let get_wire = OwnedQuery::Get {
            target: seq5.target(),
            seq: None,
        }
        .encode(
            b"chk1",
            NodeId([0x51; 20]),
            None,
            Default::default(),
            8,
            100,
        )
        .unwrap();
        let raw_reply = raw_krpc(&probe, node_c.local_addr(), &get_wire, b"chk1").await;
        let parsed_reply = krpc::Message::parse(&raw_reply, Default::default(), 64, 100).unwrap();
        assert_eq!(parsed_reply.item().unwrap(), None);

        for s in [only_b, client_a, node_c, node_b] {
            s.shutdown().await.unwrap();
        }

        // Replica disagreement: node_d holds seq=1, node_e holds seq=2; putting seq=3 with cas=Some(2)
        // succeeds on node_e and records cas_conflicts=1 on node_d without flagging verified_conflict.
        let id_d = NodeId([0x12; 20]);
        let id_e = NodeId([0x22; 20]);
        let node_d = bind_dht_session(id_d, Vec::new()).await;
        let node_e = bind_dht_session(id_e, Vec::new()).await;
        let contact_d = Contact {
            id: id_d,
            address: node_d.local_addr(),
        };
        let contact_e = Contact {
            id: id_e,
            address: node_e.local_addr(),
        };

        let kp_disagree = MutableKeypair::from_seed([0xcc; 32]);
        let r_seq1 = kp_disagree.sign(b"rep", 1, b"2:v1").unwrap();
        let r_seq2 = kp_disagree.sign(b"rep", 2, b"2:v2").unwrap();
        let r_seq3 = kp_disagree.sign(b"rep", 3, b"2:v3").unwrap();

        let only_d = bind_dht_session(NodeId([0x53; 20]), vec![contact_d]).await;
        wait_dht_contacts(&only_d, 1).await;
        tokio::time::sleep(Duration::from_millis(450)).await;
        assert_eq!(
            only_d.dht_put_mutable(&r_seq1, None).await.unwrap().stored,
            1
        );

        let only_e = bind_dht_session(NodeId([0x54; 20]), vec![contact_e]).await;
        wait_dht_contacts(&only_e, 1).await;
        tokio::time::sleep(Duration::from_millis(450)).await;
        assert_eq!(
            only_e.dht_put_mutable(&r_seq2, None).await.unwrap().stored,
            1
        );

        tokio::time::sleep(Duration::from_millis(650)).await;
        let writer = bind_dht_session(NodeId([0x32; 20]), vec![contact_d, contact_e]).await;
        wait_dht_contacts(&writer, 2).await;
        tokio::time::sleep(Duration::from_millis(650)).await;
        let report = writer.dht_put_mutable(&r_seq3, Some(2)).await.unwrap();
        assert_eq!(report.stored, 1);
        assert_eq!(report.cas_conflicts, 1);
        assert_eq!(report.seq_conflicts, 0);
        assert!(report.verified_conflict.is_none());

        for s in [only_d, only_e, writer, node_e, node_d] {
            s.shutdown().await.unwrap();
        }
    })
    .await
    .expect("BEP 44 early abort and replica disagreement");
}

#[tokio::test]
async fn bep44_responder_precedence_immutable_and_contact_trimming() {
    use spill::protocol::{
        bencode::{self, Node, Value},
        dht::{
            MutableKeypair, OwnedPutMutable, OwnedQuery,
            krpc::{Kind, Message, ResponseItem},
            mutable::{
                self, ERR_CAS_MISMATCH, ERR_INVALID_SIGNATURE, ERR_MESSAGE_TOO_BIG,
                ERR_SALT_TOO_BIG, ERR_SEQ_TOO_LOW, MAX_VALUE_BYTES,
            },
        },
    };
    use std::collections::BTreeMap;
    use tokio::net::UdpSocket;

    fn bytes(v: &[u8]) -> Node<'_> {
        Node::new(Value::Bytes(v))
    }
    fn integer(v: i64) -> Node<'static> {
        Node::new(Value::Integer(v))
    }
    fn dict<'a>(entries: &[(&'a [u8], Node<'a>)]) -> Node<'a> {
        Node::new(Value::Dictionary(
            entries.iter().cloned().collect::<BTreeMap<_, _>>(),
        ))
    }
    async fn fetch_token(sock: &UdpSocket, addr: std::net::SocketAddr, target: NodeId) -> Vec<u8> {
        let q = OwnedQuery::Get { target, seq: None }
            .encode(b"tk", NodeId([0x60; 20]), None, Default::default(), 8, 100)
            .unwrap();
        let reply = raw_krpc(sock, addr, &q, b"tk").await;
        let msg = Message::parse(&reply, Default::default(), 64, 100).unwrap();
        let Kind::Response {
            token: Some(tok), ..
        } = msg.kind()
        else {
            panic!("expected token response");
        };
        tok.to_vec()
    }
    async fn expect_error(
        sock: &UdpSocket,
        addr: std::net::SocketAddr,
        wire: &[u8],
        tx: &[u8],
        expected: i64,
    ) {
        let reply = raw_krpc(sock, addr, wire, tx).await;
        let msg = Message::parse(&reply, Default::default(), 64, 100).unwrap();
        assert!(
            matches!(msg.kind(), Kind::Error { code, .. } if code == expected),
            "expected KRPC error {expected}, got {:?}",
            msg.kind()
        );
    }

    tokio::time::timeout(Duration::from_secs(15), async {
        let kp = MutableKeypair::from_seed([0xdd; 32]);
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        // Batch 1 (4 queries to node1): 205, 207, 203 (incomplete mutable), 203 (bad token).
        let node1 = bind_dht_session(NodeId([0x61; 20]), Vec::new()).await;
        let addr1 = node1.local_addr();

        // 205: value > 1000 bytes
        let big_val = vec![b'a'; MAX_VALUE_BYTES];
        let raw_205 = bencode::encode(
            &dict(&[
                (
                    b"a",
                    dict(&[
                        (b"id", bytes(&[1; 20])),
                        (b"token", bytes(b"xxxx")),
                        (b"v", bytes(&big_val)),
                    ]),
                ),
                (b"q", bytes(b"put")),
                (b"ro", integer(1)),
                (b"t", bytes(b"e1")),
                (b"y", bytes(b"q")),
            ]),
            Default::default(),
        )
        .unwrap();
        expect_error(&sock, addr1, &raw_205, b"e1", ERR_MESSAGE_TOO_BIG).await;

        // 207: salt > 64 bytes
        let item_ok = kp.sign(b"", 1, b"2:ok").unwrap();
        let raw_207 = bencode::encode(
            &dict(&[
                (
                    b"a",
                    dict(&[
                        (b"id", bytes(&[1; 20])),
                        (b"k", bytes(item_ok.public_key())),
                        (b"salt", bytes(&[b's'; 65])),
                        (b"seq", integer(1)),
                        (b"sig", bytes(item_ok.signature())),
                        (b"token", bytes(b"xxxx")),
                        (b"v", bytes(b"ok")),
                    ]),
                ),
                (b"q", bytes(b"put")),
                (b"ro", integer(1)),
                (b"t", bytes(b"e2")),
                (b"y", bytes(b"q")),
            ]),
            Default::default(),
        )
        .unwrap();
        expect_error(&sock, addr1, &raw_207, b"e2", ERR_SALT_TOO_BIG).await;

        // 203: incomplete mutable fields (salt without k/sig/seq)
        let raw_incomplete = bencode::encode(
            &dict(&[
                (
                    b"a",
                    dict(&[
                        (b"id", bytes(&[1; 20])),
                        (b"salt", bytes(b"x")),
                        (b"token", bytes(b"xxxx")),
                        (b"v", bytes(b"ok")),
                    ]),
                ),
                (b"q", bytes(b"put")),
                (b"ro", integer(1)),
                (b"t", bytes(b"e3")),
                (b"y", bytes(b"q")),
            ]),
            Default::default(),
        )
        .unwrap();
        expect_error(&sock, addr1, &raw_incomplete, b"e3", 203).await;

        // 203: bad token (checked before signature)
        let mut bad_sig = *item_ok.signature();
        bad_sig[0] ^= 0xff;
        let bad_tok_put = OwnedQuery::Put {
            value: item_ok.value().to_vec(),
            mutable: Some(OwnedPutMutable {
                key: *item_ok.public_key(),
                sig: bad_sig,
                seq: 1,
                salt: Vec::new(),
                cas: None,
            }),
            token: b"nope".to_vec(),
        }
        .encode(b"e4", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        expect_error(&sock, addr1, &bad_tok_put, b"e4", 203).await;
        node1.shutdown().await.unwrap();

        // Batch 2 (5 queries to node2): token, 206 bad sig, store seq=5, seq=3+cas=4 -> 301,
        // conflicting seq=5 -> 302.
        let node2 = bind_dht_session(NodeId([0x62; 20]), Vec::new()).await;
        let addr2 = node2.local_addr();
        let item5 = kp.sign(b"", 5, b"4:five").unwrap();
        let tok2 = fetch_token(&sock, addr2, item5.target()).await;

        let mut forged = *item5.signature();
        forged[1] ^= 0xff;
        let wire_206 = OwnedQuery::Put {
            value: item5.value().to_vec(),
            mutable: Some(OwnedPutMutable {
                key: *item5.public_key(),
                sig: forged,
                seq: 5,
                salt: Vec::new(),
                cas: None,
            }),
            token: tok2.clone(),
        }
        .encode(b"s1", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        expect_error(&sock, addr2, &wire_206, b"s1", ERR_INVALID_SIGNATURE).await;

        let wire_ok = OwnedQuery::Put {
            value: item5.value().to_vec(),
            mutable: Some(OwnedPutMutable {
                key: *item5.public_key(),
                sig: *item5.signature(),
                seq: 5,
                salt: Vec::new(),
                cas: None,
            }),
            token: tok2.clone(),
        }
        .encode(b"s2", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        let ok_reply = raw_krpc(&sock, addr2, &wire_ok, b"s2").await;
        assert!(matches!(
            Message::parse(&ok_reply, Default::default(), 64, 100)
                .unwrap()
                .kind(),
            Kind::Response { .. }
        ));

        // CAS-before-seq precedence: new.seq (3) < existing.seq (5) AND cas (4) != 5 -> 301!
        let item3 = kp.sign(b"", 3, b"5:three").unwrap();
        let wire_301 = OwnedQuery::Put {
            value: item3.value().to_vec(),
            mutable: Some(OwnedPutMutable {
                key: *item3.public_key(),
                sig: *item3.signature(),
                seq: 3,
                salt: Vec::new(),
                cas: Some(4),
            }),
            token: tok2.clone(),
        }
        .encode(b"s3", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        expect_error(&sock, addr2, &wire_301, b"s3", ERR_CAS_MISMATCH).await;

        // Conflicting value at equal seq=5 -> 302.
        let item5_alt = kp.sign(b"", 5, b"5:other").unwrap();
        let wire_302 = OwnedQuery::Put {
            value: item5_alt.value().to_vec(),
            mutable: Some(OwnedPutMutable {
                key: *item5_alt.public_key(),
                sig: *item5_alt.signature(),
                seq: 5,
                salt: Vec::new(),
                cas: None,
            }),
            token: tok2,
        }
        .encode(b"s4", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        expect_error(&sock, addr2, &wire_302, b"s4", ERR_SEQ_TOO_LOW).await;
        node2.shutdown().await.unwrap();

        // Batch 3 (3 queries to node_imm): immutable put/get round-trip.
        let node_imm = bind_dht_session(NodeId([0x64; 20]), Vec::new()).await;
        let addr_imm = node_imm.local_addr();
        let imm_val = b"12:Hello World!";
        let imm_target = mutable::immutable_target(imm_val);
        let imm_tok = fetch_token(&sock, addr_imm, imm_target).await;
        let imm_put = OwnedQuery::Put {
            value: imm_val.to_vec(),
            mutable: None,
            token: imm_tok,
        }
        .encode(b"i1", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        let r = raw_krpc(&sock, addr_imm, &imm_put, b"i1").await;
        assert!(matches!(
            Message::parse(&r, Default::default(), 64, 100)
                .unwrap()
                .kind(),
            Kind::Response { .. }
        ));
        let imm_get = OwnedQuery::Get {
            target: imm_target,
            seq: None,
        }
        .encode(b"i2", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        let r = raw_krpc(&sock, addr_imm, &imm_get, b"i2").await;
        assert_eq!(
            Message::parse(&r, Default::default(), 64, 100)
                .unwrap()
                .item()
                .unwrap(),
            Some(ResponseItem::Immutable { value: imm_val })
        );
        node_imm.shutdown().await.unwrap();

        // Batch 4 (3 queries to node3): item-bearing get contact trimming (<= 1200B).
        let mut peers = Vec::new();
        let mut contacts = Vec::new();
        for i in 0..8u8 {
            let id = NodeId([0x70 + i; 20]);
            let s = bind_dht_session(id, Vec::new()).await;
            contacts.push(Contact {
                id,
                address: s.local_addr(),
            });
            peers.push(s);
        }
        let node3 = bind_dht_session(NodeId([0x63; 20]), contacts).await;
        wait_dht_contacts(&node3, 8).await;
        let addr3 = node3.local_addr();

        let big_body = "z".repeat(920);
        let big_raw = format!("920:{big_body}");
        let big_item = kp.sign(b"trim", 1, big_raw.as_bytes()).unwrap();
        let big_tok = fetch_token(&sock, addr3, big_item.target()).await;
        let big_put = OwnedQuery::Put {
            value: big_item.value().to_vec(),
            mutable: Some(OwnedPutMutable {
                key: *big_item.public_key(),
                sig: *big_item.signature(),
                seq: 1,
                salt: b"trim".to_vec(),
                cas: None,
            }),
            token: big_tok,
        }
        .encode(b"t1", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        let r = raw_krpc(&sock, addr3, &big_put, b"t1").await;
        assert!(matches!(
            Message::parse(&r, Default::default(), 64, 100)
                .unwrap()
                .kind(),
            Kind::Response { .. }
        ));
        let big_get = OwnedQuery::Get {
            target: big_item.target(),
            seq: None,
        }
        .encode(b"t2", NodeId([1; 20]), None, Default::default(), 8, 100)
        .unwrap();
        let big_reply = raw_krpc(&sock, addr3, &big_get, b"t2").await;
        assert!(
            big_reply.len() <= 1200,
            "expected trimmed reply <= 1200B, got {}B",
            big_reply.len()
        );
        let parsed = Message::parse(&big_reply, Default::default(), 64, 100).unwrap();
        let Kind::Response {
            token: Some(_),
            nodes: Some(n4),
            ..
        } = parsed.kind()
        else {
            panic!("expected trimmed item response with token");
        };
        assert!(n4.iter().len() < 8, "contacts should have been trimmed");
        assert_eq!(
            parsed.item().unwrap(),
            Some(ResponseItem::Mutable {
                key: *big_item.public_key(),
                signature: *big_item.signature(),
                seq: 1,
                value: big_item.value(),
            })
        );

        node3.shutdown().await.unwrap();
        for p in peers {
            p.shutdown().await.unwrap();
        }
    })
    .await
    .expect("BEP 44 responder validation and trimming");
}

#[tokio::test]
async fn bep44_ignores_spoofed_signatures_unsigned_seq_only_and_reports_zero_acks() {
    use spill::protocol::{
        bencode::{self, Node, Value},
        dht::{MutableKeypair, krpc},
    };
    use std::collections::BTreeMap;
    use tokio::net::UdpSocket;

    fn bytes(v: &[u8]) -> Node<'_> {
        Node::new(Value::Bytes(v))
    }
    fn integer(v: i64) -> Node<'static> {
        Node::new(Value::Integer(v))
    }
    fn dict<'a>(entries: &[(&'a [u8], Node<'a>)]) -> Node<'a> {
        Node::new(Value::Dictionary(
            entries.iter().cloned().collect::<BTreeMap<_, _>>(),
        ))
    }

    tokio::time::timeout(Duration::from_secs(10), async {
        let kp = MutableKeypair::from_seed([0xee; 32]);
        let item = kp.sign(b"", 1, b"5:valid").unwrap();
        let mut forged_sig = *item.signature();
        forged_sig[0] ^= 0xff;

        // Mock 1: returns forged signature on `get`, rejects `put` with 302 (simulating zero-ack).
        let mock1 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock1_addr = mock1.local_addr().unwrap();
        let mock1_id = NodeId([0x81; 20]);
        let pubkey = kp.public_key();
        let t1 = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                let (len, from) = mock1.recv_from(&mut buf).await.unwrap();
                let msg = krpc::Message::parse(&buf[..len], Default::default(), 64, 100).unwrap();
                let krpc::Kind::Query { query, .. } = msg.kind() else {
                    continue;
                };
                let reply = match query {
                    krpc::Query::Ping | krpc::Query::FindNode { .. } => dict(&[
                        (
                            b"r",
                            dict(&[(b"id", bytes(&mock1_id.0)), (b"nodes", bytes(b""))]),
                        ),
                        (b"t", bytes(msg.transaction_id())),
                        (b"y", bytes(b"r")),
                    ]),
                    krpc::Query::Get { .. } => dict(&[
                        (
                            b"r",
                            dict(&[
                                (b"id", bytes(&mock1_id.0)),
                                (b"k", bytes(&pubkey)),
                                (b"nodes", bytes(b"")),
                                (b"seq", integer(50)),
                                (b"sig", bytes(&forged_sig)),
                                (b"token", bytes(b"tok1")),
                                (b"v", bytes(b"spoofed")),
                            ]),
                        ),
                        (b"t", bytes(msg.transaction_id())),
                        (b"y", bytes(b"r")),
                    ]),
                    krpc::Query::Put { .. } => dict(&[
                        (
                            b"e",
                            Node::new(Value::List(vec![integer(302), bytes(b"seq too low")])),
                        ),
                        (b"t", bytes(msg.transaction_id())),
                        (b"y", bytes(b"e")),
                    ]),
                    _ => continue,
                };
                let wire = bencode::encode(&reply, Default::default()).unwrap();
                mock1.send_to(&wire, from).await.unwrap();
            }
        });

        // Mock 2: returns unsigned SequenceOnly { seq: 99 } on `get`, accepts `put`.
        let mock2 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock2_addr = mock2.local_addr().unwrap();
        let mock2_id = NodeId([0x82; 20]);
        let t2 = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                let (len, from) = mock2.recv_from(&mut buf).await.unwrap();
                let msg = krpc::Message::parse(&buf[..len], Default::default(), 64, 100).unwrap();
                let krpc::Kind::Query { query, .. } = msg.kind() else {
                    continue;
                };
                let reply = match query {
                    krpc::Query::Ping | krpc::Query::FindNode { .. } => dict(&[
                        (
                            b"r",
                            dict(&[(b"id", bytes(&mock2_id.0)), (b"nodes", bytes(b""))]),
                        ),
                        (b"t", bytes(msg.transaction_id())),
                        (b"y", bytes(b"r")),
                    ]),
                    krpc::Query::Get { .. } => dict(&[
                        (
                            b"r",
                            dict(&[
                                (b"id", bytes(&mock2_id.0)),
                                (b"nodes", bytes(b"")),
                                (b"seq", integer(99)),
                                (b"token", bytes(b"tok2")),
                            ]),
                        ),
                        (b"t", bytes(msg.transaction_id())),
                        (b"y", bytes(b"r")),
                    ]),
                    krpc::Query::Put { .. } => dict(&[
                        (b"r", dict(&[(b"id", bytes(&mock2_id.0))])),
                        (b"t", bytes(msg.transaction_id())),
                        (b"y", bytes(b"r")),
                    ]),
                    _ => continue,
                };
                let wire = bencode::encode(&reply, Default::default()).unwrap();
                mock2.send_to(&wire, from).await.unwrap();
            }
        });

        // Client connected only to mock1: spoofed signature ignored, zero-ack put returns stored=0
        // and does NOT populate local cache.
        let c1 = bind_dht_session(
            NodeId([0x83; 20]),
            vec![Contact {
                id: mock1_id,
                address: mock1_addr,
            }],
        )
        .await;
        wait_dht_contacts(&c1, 1).await;
        assert_eq!(
            c1.dht_get_mutable(kp.public_key(), b"", None)
                .await
                .unwrap(),
            None
        );
        let report = c1.dht_put_mutable(&item, None).await.unwrap();
        assert_eq!(report.queried, 1);
        assert_eq!(report.stored, 0);
        assert_eq!(report.seq_conflicts, 1);
        assert!(report.verified_conflict.is_none());
        // Must still return None (not cached locally when stored == 0).
        assert_eq!(
            c1.dht_get_mutable(kp.public_key(), b"", None)
                .await
                .unwrap(),
            None
        );
        c1.shutdown().await.unwrap();

        // Client connected to mock2: unsigned SequenceOnly { seq: 99 } is ignored by get AND
        // does NOT trigger verified_conflict on put.
        let c2 = bind_dht_session(
            NodeId([0x84; 20]),
            vec![Contact {
                id: mock2_id,
                address: mock2_addr,
            }],
        )
        .await;
        wait_dht_contacts(&c2, 1).await;
        assert_eq!(
            c2.dht_get_mutable(kp.public_key(), b"", None)
                .await
                .unwrap(),
            None
        );
        let report = c2.dht_put_mutable(&item, None).await.unwrap();
        assert_eq!(report.queried, 1);
        assert_eq!(report.stored, 1);
        assert!(report.verified_conflict.is_none());
        c2.shutdown().await.unwrap();

        t1.abort();
        t2.abort();
    })
    .await
    .expect("BEP 44 spoofed/seq-only/zero-ack handling");
}
