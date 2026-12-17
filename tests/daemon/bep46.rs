use crate::{
    common::{BIN, Daemon, DaemonConfig, http},
    payload::{Temp, seed_metainfo},
};
use serde_json::{Value, json};
use spill::{
    engine::{
        Destination, Limits, NetworkOptions, RunPolicy, Session, TorrentOptions, TorrentSource,
        settings::TorrentSettings,
    },
    protocol::{
        bencode::{self, Node, Value as BValue},
        compact,
        dht::{
            NodeId,
            krpc::{self, NodeV4},
            mutable::{BEP44_VALUE_LIMITS, MutableItem, MutableKeypair, mutable_target},
        },
        identity::InfoHashV1,
        magnet::Bep46Payload,
    },
};
use std::{
    collections::{BTreeMap, HashMap},
    net::{SocketAddr, SocketAddrV4},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::UdpSocket, process::Command, task::JoinHandle};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn bbytes(v: &[u8]) -> Node<'_> {
    Node::new(BValue::Bytes(v))
}

fn bint(v: i64) -> Node<'static> {
    Node::new(BValue::Integer(v))
}

fn bdict<'a>(entries: &[(&'a [u8], Node<'a>)]) -> Node<'a> {
    Node::new(BValue::Dictionary(
        entries.iter().cloned().collect::<BTreeMap<_, _>>(),
    ))
}

fn krpc_reply(tx: &[u8], fields: &[(&[u8], Node<'_>)]) -> Vec<u8> {
    bencode::encode(
        &bdict(&[
            (b"r", bdict(fields)),
            (b"t", bbytes(tx)),
            (b"y", bbytes(b"r")),
        ]),
        Default::default(),
    )
    .unwrap()
}

fn krpc_error(tx: &[u8], code: i64, msg: &[u8]) -> Vec<u8> {
    bencode::encode(
        &bdict(&[
            (b"e", Node::new(BValue::List(vec![bint(code), bbytes(msg)]))),
            (b"t", bbytes(tx)),
            (b"y", bbytes(b"e")),
        ]),
        Default::default(),
    )
    .unwrap()
}

#[derive(Default)]
struct MockDhtState {
    items: HashMap<[u8; 20], MutableItem>,
    peers: HashMap<[u8; 20], Vec<SocketAddrV4>>,
    puts: HashMap<[u8; 20], usize>,
    last_cas: HashMap<[u8; 20], Option<i64>>,
}

/// In-process mock DHT (bootstrap router + BEP 44/BEP 5 storage node, plus optional stale replica)
/// for fast, deterministic BEP 46 daemon end-to-end tests without rate-limit waits.
struct MockDht {
    router_addr: SocketAddr,
    store_sock: Arc<UdpSocket>,
    state: Arc<Mutex<MockDhtState>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for MockDht {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl MockDht {
    async fn start() -> Self {
        Self::start_inner(false).await
    }

    async fn start_with_stale_replica() -> Self {
        Self::start_inner(true).await
    }

    async fn start_inner(with_stale_replica: bool) -> Self {
        let store_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let store_addr = store_sock.local_addr().unwrap();
        let store_v4 = match store_addr {
            SocketAddr::V4(v4) => v4,
            _ => unreachable!(),
        };
        let store_id = NodeId([0x44; 20]);

        let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let router_addr = router_sock.local_addr().unwrap();
        let router_id = NodeId([0x43; 20]);

        let state = Arc::new(Mutex::new(MockDhtState::default()));
        let mut tasks = Vec::new();

        let mut referral = NodeV4 {
            id: store_id,
            address: store_v4,
        }
        .encode()
        .to_vec();

        if with_stale_replica {
            let stale_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let SocketAddr::V4(stale_v4) = stale_sock.local_addr().unwrap() else {
                unreachable!();
            };
            let stale_id = NodeId([0x45; 20]);
            referral.extend_from_slice(
                &NodeV4 {
                    id: stale_id,
                    address: stale_v4,
                }
                .encode(),
            );
            tasks.push(tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                loop {
                    let (len, from) = stale_sock.recv_from(&mut buf).await.unwrap();
                    let Ok(msg) = krpc::Message::parse(&buf[..len], Default::default(), 64, 100)
                    else {
                        continue;
                    };
                    let krpc::Kind::Query { query, .. } = msg.kind() else {
                        continue;
                    };
                    let wire = match query {
                        krpc::Query::Ping | krpc::Query::FindNode { .. } => krpc_reply(
                            msg.transaction_id(),
                            &[(b"id", bbytes(&stale_id.0)), (b"nodes", bbytes(b""))],
                        ),
                        krpc::Query::Get { .. } => krpc_reply(
                            msg.transaction_id(),
                            &[
                                (b"id", bbytes(&stale_id.0)),
                                (b"nodes", bbytes(b"")),
                                (b"token", bbytes(b"tok-stale")),
                            ],
                        ),
                        krpc::Query::Put { .. } => {
                            krpc_error(msg.transaction_id(), 301, b"CAS hash mismatched")
                        }
                        _ => continue,
                    };
                    let _ = stale_sock.send_to(&wire, from).await;
                }
            }));
        }

        tasks.push(tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                let (len, from) = router_sock.recv_from(&mut buf).await.unwrap();
                let Ok(msg) = krpc::Message::parse(&buf[..len], Default::default(), 64, 100) else {
                    continue;
                };
                if matches!(msg.kind(), krpc::Kind::Query { .. }) {
                    let wire = krpc_reply(
                        msg.transaction_id(),
                        &[(b"id", bbytes(&router_id.0)), (b"nodes", bbytes(&referral))],
                    );
                    let _ = router_sock.send_to(&wire, from).await;
                }
            }
        }));

        let store_state = state.clone();
        let store_task_sock = store_sock.clone();
        tasks.push(tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                let (len, from) = store_task_sock.recv_from(&mut buf).await.unwrap();
                let Ok(msg) = krpc::Message::parse(&buf[..len], Default::default(), 64, 100) else {
                    continue;
                };
                let krpc::Kind::Query { query, .. } = msg.kind() else {
                    continue;
                };
                let wire = match query {
                    krpc::Query::Ping | krpc::Query::FindNode { .. } => krpc_reply(
                        msg.transaction_id(),
                        &[(b"id", bbytes(&store_id.0)), (b"nodes", bbytes(b""))],
                    ),
                    krpc::Query::GetPeers { info_hash, .. } => {
                        let peers = store_state
                            .lock()
                            .unwrap()
                            .peers
                            .get(&info_hash)
                            .cloned()
                            .unwrap_or_default();
                        let encoded: Vec<[u8; 6]> =
                            peers.into_iter().map(compact::encode_v4).collect();
                        let values =
                            Node::new(BValue::List(encoded.iter().map(|p| bbytes(p)).collect()));
                        krpc_reply(
                            msg.transaction_id(),
                            &[
                                (b"id", bbytes(&store_id.0)),
                                (b"nodes", bbytes(b"")),
                                (b"token", bbytes(b"tok1")),
                                (b"values", values),
                            ],
                        )
                    }
                    krpc::Query::AnnouncePeer { .. } => {
                        krpc_reply(msg.transaction_id(), &[(b"id", bbytes(&store_id.0))])
                    }
                    krpc::Query::Get { target, seq, .. } => {
                        let item = store_state.lock().unwrap().items.get(&target.0).cloned();
                        match item {
                            Some(item) if seq.is_some_and(|s| item.seq() <= s) => krpc_reply(
                                msg.transaction_id(),
                                &[
                                    (b"id", bbytes(&store_id.0)),
                                    (b"nodes", bbytes(b"")),
                                    (b"seq", bint(item.seq())),
                                    (b"token", bbytes(b"tok1")),
                                ],
                            ),
                            Some(item) => {
                                let v_node =
                                    bencode::decode(item.value(), BEP44_VALUE_LIMITS).unwrap();
                                krpc_reply(
                                    msg.transaction_id(),
                                    &[
                                        (b"id", bbytes(&store_id.0)),
                                        (b"k", bbytes(item.public_key())),
                                        (b"nodes", bbytes(b"")),
                                        (b"seq", bint(item.seq())),
                                        (b"sig", bbytes(item.signature())),
                                        (b"token", bbytes(b"tok1")),
                                        (b"v", v_node),
                                    ],
                                )
                            }
                            None => krpc_reply(
                                msg.transaction_id(),
                                &[
                                    (b"id", bbytes(&store_id.0)),
                                    (b"nodes", bbytes(b"")),
                                    (b"token", bbytes(b"tok1")),
                                ],
                            ),
                        }
                    }
                    krpc::Query::Put {
                        value,
                        mutable: Some(m),
                        ..
                    } => {
                        let Ok(item) = MutableItem::verify_and_new(
                            m.key,
                            m.salt.to_vec(),
                            m.seq,
                            value.to_vec(),
                            m.sig,
                        ) else {
                            let _ = store_task_sock
                                .send_to(
                                    &krpc_error(msg.transaction_id(), 206, b"invalid signature"),
                                    from,
                                )
                                .await;
                            continue;
                        };
                        let target = item.target().0;
                        {
                            let mut s = store_state.lock().unwrap();
                            *s.puts.entry(target).or_default() += 1;
                            s.last_cas.insert(target, m.cas);
                            if let Some(cur) = s.items.get(&target)
                                && item.seq() < cur.seq()
                            {
                                krpc_error(
                                    msg.transaction_id(),
                                    302,
                                    b"sequence number less than current",
                                )
                            } else if let Some(cur) = s.items.get(&target)
                                && m.cas.is_some_and(|cas| cas != cur.seq())
                            {
                                krpc_error(msg.transaction_id(), 301, b"CAS hash mismatched")
                            } else {
                                s.items.insert(target, item);
                                krpc_reply(msg.transaction_id(), &[(b"id", bbytes(&store_id.0))])
                            }
                        }
                    }
                    _ => continue,
                };
                let _ = store_task_sock.send_to(&wire, from).await;
            }
        }));

        Self {
            router_addr,
            store_sock,
            state,
            tasks,
        }
    }

    async fn introduce_to(&self, target_udp: SocketAddr) {
        let ping = bencode::encode(
            &bdict(&[
                (b"a", bdict(&[(b"id", bbytes(&[0x44; 20]))])),
                (b"q", bbytes(b"ping")),
                (b"t", bbytes(b"hi")),
                (b"y", bbytes(b"q")),
            ]),
            Default::default(),
        )
        .unwrap();
        let _ = self.store_sock.send_to(&ping, target_udp).await;
    }

    fn clear_items(&self) {
        self.state.lock().unwrap().items.clear();
    }

    fn last_cas(&self, target: &[u8; 20]) -> Option<Option<i64>> {
        self.state.lock().unwrap().last_cas.get(target).copied()
    }

    fn publish(&self, item: MutableItem) {
        self.state
            .lock()
            .unwrap()
            .items
            .insert(item.target().0, item);
    }

    fn register_peer(&self, info_hash: InfoHashV1, addr: SocketAddr) {
        let SocketAddr::V4(v4) = addr else {
            panic!("expected IPv4 peer");
        };
        self.state
            .lock()
            .unwrap()
            .peers
            .entry(*info_hash.as_bytes())
            .or_default()
            .push(v4);
    }

    fn put_count(&self, target: &[u8; 20]) -> usize {
        self.state
            .lock()
            .unwrap()
            .puts
            .get(target)
            .copied()
            .unwrap_or(0)
    }
}

struct SeedFixture {
    _root: Temp,
    session: Session,
    info_hash: InfoHashV1,
    metainfo: Vec<u8>,
}

impl SeedFixture {
    async fn start(name: &str, data: &[u8]) -> Self {
        let root = Temp::new();
        std::fs::write(root.0.join(name), data).unwrap();
        let metainfo = seed_metainfo(name, data, None);
        let parsed = spill::engine::parse_owned(&metainfo).unwrap();
        let info_hash = parsed.info_hash().v1().unwrap();
        let session = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: false,
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let mut opts = TorrentOptions::new(
            TorrentSource::Metainfo(parsed),
            Destination::Adopt(root.0.clone()),
        );
        opts.run = RunPolicy::Persistent;
        opts.settings = TorrentSettings {
            trackers: false,
            dht: false,
            pex: false,
            web_seeds: false,
            ..Default::default()
        };
        let handle = session.admit(opts).unwrap();
        handle.wait_complete().await.unwrap();
        Self {
            _root: root,
            session,
            info_hash,
            metainfo,
        }
    }

    fn addr(&self) -> SocketAddr {
        self.session.local_addr()
    }

    async fn shutdown(self) {
        self.session.shutdown().await.unwrap();
    }
}

fn sign_bep46(
    kp: &MutableKeypair,
    salt: &[u8],
    seq: i64,
    ih: InfoHashV1,
    name: Option<&str>,
) -> MutableItem {
    let payload = Bep46Payload {
        info_hash: ih,
        name: name.map(|n| n.as_bytes().to_vec()),
    };
    kp.sign(salt, seq, &payload.encode().unwrap()).unwrap()
}

async fn run_cli(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(BIN).args(args).output().await.unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

async fn wait_subscription(daemon: &Daemon, target: &str, pred: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let list = daemon.call(json!({"op":"subscriptions"})).await;
            if let Some(sub) = list["subscriptions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["target"] == target)
                && pred(sub)
            {
                return sub.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("waiting for subscription state")
}

async fn wait_torrent_removed(daemon: &Daemon, id: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = daemon.raw(json!({"op":"get","id":id})).await;
            if reply["code"] == 3 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("waiting for torrent removal");
}

#[tokio::test]
async fn offline_inspect_and_add_semantics_for_bep46_magnets() {
    let kp = MutableKeypair::from_seed([0x11; 32]);
    let pk_hex = hex(&kp.public_key());
    let salt = b"foobar";
    let salt_hex = hex(salt);

    // Unsalted mutable magnet.
    let unsalted = format!("magnet:?xs=urn:btpk:{pk_hex}&dn=My+Feed");
    let (code, stdout, stderr) = run_cli(&["--json", "inspect", &unsalted]).await;
    assert_eq!(code, 0, "{stderr}");
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(doc["kind"], "mutable_magnet");
    assert_eq!(doc["public_key"], pk_hex);
    assert!(doc.get("salt").is_none());
    assert_eq!(
        doc["dht_target"],
        hex(&spill::protocol::dht::mutable::mutable_target(&kp.public_key(), b"").0)
    );
    assert_eq!(doc["name"], "My Feed");

    // Salted mutable magnet.
    let salted = format!("magnet:?xs=urn:btpk:{pk_hex}&s={salt_hex}");
    let (code, stdout, stderr) = run_cli(&["--json", "inspect", &salted]).await;
    assert_eq!(code, 0, "{stderr}");
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(doc["kind"], "mutable_magnet");
    assert_eq!(doc["public_key"], pk_hex);
    assert_eq!(doc["salt"], salt_hex);
    assert_eq!(
        doc["dht_target"],
        hex(&spill::protocol::dht::mutable::mutable_target(&kp.public_key(), salt).0)
    );

    // Combined xt + xs=urn:btpk: preserves kind: "magnet" and attaches mutable fields.
    let combined = format!(
        "magnet:?xt=urn:btih:0123456789012345678901234567890123456789&xs=urn:btpk:{pk_hex}&s={salt_hex}"
    );
    let (code, stdout, stderr) = run_cli(&["--json", "inspect", &combined]).await;
    assert_eq!(code, 0, "{stderr}");
    let doc: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(doc["kind"], "magnet");
    assert_eq!(doc["info_hash"], "0123456789012345678901234567890123456789");
    assert_eq!(doc["public_key"], pk_hex);
    assert_eq!(doc["salt"], salt_hex);
    assert_eq!(
        doc["dht_target"],
        hex(&spill::protocol::dht::mutable::mutable_target(&kp.public_key(), salt).0)
    );

    // `spill add` rejects btpk-only magnet with code 2 pointing to `spill subscribe`.
    let root = Temp::new();
    let mut daemon = Daemon::start(&root.0, DaemonConfig::default()).await;
    let reply = daemon.raw(json!({"op":"add","magnet":salted})).await;
    assert_eq!(reply["code"], 2, "{reply}");
    assert!(
        reply["error"].as_str().unwrap().contains("spill subscribe"),
        "{reply}"
    );
    daemon.stop().await;
}

#[tokio::test]
async fn standalone_download_resolves_salted_bep46_feed_via_dht_bootstrap() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let dht = MockDht::start().await;
        let seed = SeedFixture::start("payload.txt", b"hello from salted bep46 feed!").await;
        dht.register_peer(seed.info_hash, seed.addr());

        let kp = MutableKeypair::from_seed([0x22; 32]);
        let salt = b"alpha";
        let item = sign_bep46(&kp, salt, 3, seed.info_hash, Some("Alpha Release"));
        dht.publish(item.clone());

        let uri = format!(
            "magnet:?xs=urn:btpk:{}&s={}",
            hex(&kp.public_key()),
            hex(salt)
        );
        let out_dir = Temp::new();
        let router = dht.router_addr.to_string();
        let out_str = out_dir.0.to_str().unwrap();
        let (code, stdout, stderr) = run_cli(&[
            "--json",
            "download",
            "--allow-local-network",
            "--no-port-mapping",
            "--dht-bootstrap",
            &router,
            "--output",
            out_str,
            &uri,
        ])
        .await;
        assert_eq!(code, 0, "stdout={stdout}\nstderr={stderr}");
        let doc: Value = serde_json::from_str(&stdout).unwrap();
        assert_eq!(doc["completed"], true);
        assert_eq!(doc["info_hash"], seed.info_hash.to_string());
        assert_eq!(doc["public_key"], hex(&kp.public_key()));
        assert_eq!(doc["salt"], hex(salt));
        assert_eq!(doc["dht_target"], hex(&item.target().0));
        assert_eq!(doc["seq"], 3);
        assert_eq!(
            std::fs::read(out_dir.0.join("payload.txt")).unwrap(),
            b"hello from salted bep46 feed!"
        );

        seed.shutdown().await;
    })
    .await
    .expect("standalone BEP 46 download");
}

#[tokio::test]
async fn subscription_lifecycle_salted_dirs_reannounce_ownership_and_restart() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dht = MockDht::start().await;
        // Two versions sharing the exact same payload filename ("release.txt") to verify isolated version dirs.
        let seed_v1 = SeedFixture::start("release.txt", b"version-1-contents").await;
        let seed_v2 = SeedFixture::start("release.txt", b"version-2-contents").await;
        dht.register_peer(seed_v1.info_hash, seed_v1.addr());
        dht.register_peer(seed_v2.info_hash, seed_v2.addr());

        let kp = MutableKeypair::from_seed([0x33; 32]);
        let pk_hex = hex(&kp.public_key());
        let salt_a = b"feed-a";
        let salt_b = b"feed-b";

        let item_a1 = sign_bep46(&kp, salt_a, 1, seed_v1.info_hash, Some("Feed A v1"));
        let item_b1 = sign_bep46(&kp, salt_b, 1, seed_v2.info_hash, Some("Feed B v1"));
        dht.publish(item_a1.clone());
        dht.publish(item_b1.clone());
        let target_a = hex(&item_a1.target().0);
        let target_b = hex(&item_b1.target().0);

        let root = Temp::new();
        let web_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let web_addr = web_listener.local_addr().unwrap();
        drop(web_listener);
        let config = DaemonConfig {
            dht: true,
            dht_bootstrap: vec![dht.router_addr.to_string()],
            active_downloads: 4,
            active_seeds: 4,
            web_listen: Some(web_addr),
            ..DaemonConfig::default()
        };
        let mut daemon = Daemon::start(&root.0, config).await;

        // Subscribe to two salted feeds sharing one pubkey: Feed A active (keep), Feed B paused.
        let uri_a = format!("magnet:?xs=urn:btpk:{pk_hex}&s={}", hex(salt_a));
        let uri_b = format!("magnet:?xs=urn:btpk:{pk_hex}&s={}", hex(salt_b));
        let sub_a = daemon
            .call(json!({
                "op": "subscribe",
                "uri": uri_a,
                "retention": "keep",
                "poll_interval_secs": 1800,
            }))
            .await;
        assert_eq!(sub_a["target"], target_a);
        assert_eq!(sub_a["salt"], hex(salt_a));
        assert_eq!(sub_a["paused"], false);

        let sub_b = daemon
            .call(json!({
                "op": "subscribe",
                "uri": uri_b,
                "paused": true,
            }))
            .await;
        assert_eq!(sub_b["target"], target_b);
        assert_eq!(sub_b["paused"], true);
        assert!(sub_b["last_checked_at"].is_null());

        // Ambiguous pubkey lookup rejected when two salted feeds share a pubkey.
        let ambig = daemon
            .raw(json!({"op":"pause_subscription","id":pk_hex}))
            .await;
        assert_eq!(ambig["code"], 2, "{ambig}");

        // Wait for Feed A to resolve, complete download, AND reannounce to mock DHT!
        let sub_a = wait_subscription(&daemon, &target_a, |s| {
            s["seq"] == 1 && s["last_reannounced_at"].is_number()
        })
        .await;
        assert_eq!(sub_a["current_torrent_id"], seed_v1.info_hash.to_string());
        assert_eq!(sub_a["current_torrent_owned"], true);
        assert!(dht.put_count(&item_a1.target().0) >= 1);
        daemon
            .state(&seed_v1.info_hash.to_string(), "seeding")
            .await;

        // Feed B stayed paused without polling until explicit refresh-subscription bypasses paused.
        let subs = daemon.call(json!({"op":"subscriptions"})).await;
        let b_now = subs["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["target"] == target_b)
            .unwrap();
        assert!(b_now["last_checked_at"].is_null());

        let b_refreshed = daemon
            .call(json!({"op":"refresh_subscription","id":&target_b[..12]}))
            .await;
        assert_eq!(b_refreshed["seq"], 1);
        assert_eq!(
            b_refreshed["current_torrent_id"],
            seed_v2.info_hash.to_string()
        );
        daemon
            .state(&seed_v2.info_hash.to_string(), "seeding")
            .await;

        // Verify isolated version directories kept both "release.txt" files distinct without collision.
        let v1_dir = Path::new(
            daemon
                .call(json!({"op":"get","id":seed_v1.info_hash.to_string()}))
                .await["output_dir"]
                .as_str()
                .unwrap(),
        )
        .to_path_buf();
        let v2_dir = Path::new(
            daemon
                .call(json!({"op":"get","id":seed_v2.info_hash.to_string()}))
                .await["output_dir"]
                .as_str()
                .unwrap(),
        )
        .to_path_buf();
        assert_ne!(v1_dir, v2_dir);
        assert_eq!(
            std::fs::read(v1_dir.join("release.txt")).unwrap(),
            b"version-1-contents"
        );
        assert_eq!(
            std::fs::read(v2_dir.join("release.txt")).unwrap(),
            b"version-2-contents"
        );

        // Same-infohash update (seq 1 -> 2, same ih, new name) preserves ownership and schedules no retirement.
        let item_a2 = sign_bep46(&kp, salt_a, 2, seed_v1.info_hash, Some("Feed A Renamed"));
        dht.publish(item_a2);
        let sub_a2 = daemon
            .call(json!({"op":"refresh_subscription","id":target_a}))
            .await;
        assert_eq!(sub_a2["seq"], 2);
        assert_eq!(sub_a2["name"], "Feed A Renamed");
        assert_eq!(sub_a2["current_torrent_id"], seed_v1.info_hash.to_string());
        assert_eq!(sub_a2["current_torrent_owned"], true);

        // Pause / resume controls: resume triggers an immediate poll even within poll_interval_secs.
        let paused_a = daemon
            .call(json!({"op":"pause_subscription","id":target_a}))
            .await;
        assert_eq!(paused_a["paused"], true);
        dht.publish(sign_bep46(
            &kp,
            salt_a,
            3,
            seed_v1.info_hash,
            Some("Feed A Resumed"),
        ));
        let resumed_a = daemon
            .call(json!({"op":"resume_subscription","id":target_a}))
            .await;
        assert_eq!(resumed_a["paused"], false);
        let sub_a3 = wait_subscription(&daemon, &target_a, |s| s["seq"] == 3).await;
        assert_eq!(sub_a3["name"], "Feed A Resumed");

        // Reject mutable magnet whose percent-encoded resolved URI would exceed the 16 KiB magnet limit.
        let oversized_tracker = " ".repeat(6000);
        let expanding_uri = format!(
            "magnet:?xs=urn:btpk:{pk_hex}&s=deadbeef&tr=http://t.example/{oversized_tracker}"
        );
        let expanded = daemon
            .raw(json!({"op":"subscribe","uri":expanding_uri}))
            .await;
        assert_eq!(expanded["code"], 2, "{expanded}");

        // Application failure (blocked version dir) records last_checked_at and last_error cleanly.
        let blocked_salt = b"blocked";
        let blocked_item = sign_bep46(&kp, blocked_salt, 1, seed_v2.info_hash, Some("Blocked"));
        let blocked_target = hex(&blocked_item.target().0);
        // Use an unseeded infohash not already in catalog so version_dir creation is attempted.
        let fresh_ih = InfoHashV1::from_bytes([0x99; 20]);
        dht.publish(sign_bep46(&kp, blocked_salt, 1, fresh_ih, Some("Blocked")));
        let blocked_root = Temp::new();
        std::fs::write(blocked_root.0.join(&blocked_target[..16]), b"blocker").unwrap();
        let blocked_uri = format!("magnet:?xs=urn:btpk:{pk_hex}&s={}", hex(blocked_salt));
        daemon
            .call(json!({
                "op": "subscribe",
                "uri": blocked_uri,
                "output_dir": blocked_root.0,
                "poll_interval_secs": 3600,
            }))
            .await;
        let blocked_sub = wait_subscription(&daemon, &blocked_target, |s| {
            s["last_checked_at"].is_number() && s["last_error"].is_string()
        })
        .await;
        assert!(blocked_sub["seq"].is_null(), "{blocked_sub}");
        daemon
            .call(json!({"op":"unsubscribe","id":blocked_target}))
            .await;

        // Restart persistence & catalog export/restore validation for schema v6.
        let snap_path = root.0.join("catalog-v6.sqlite");
        daemon
            .call(json!({"op":"export_catalog","path":snap_path}))
            .await;
        daemon.stop().await;

        let restore_dir = Temp::new();
        let (code, _, stderr) = run_cli(&[
            "restore-catalog",
            snap_path.to_str().unwrap(),
            "--state-dir",
            restore_dir.0.to_str().unwrap(),
        ])
        .await;
        assert_eq!(code, 0, "{stderr}");

        let mut daemon = Daemon::start_config(&root.0).await;
        let subs = daemon.call(json!({"op":"subscriptions"})).await;
        let restored_a = subs["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["target"] == target_a)
            .unwrap();
        assert_eq!(restored_a["seq"], 3);
        assert_eq!(restored_a["current_torrent_owned"], true);
        assert_eq!(
            restored_a["current_torrent_id"],
            seed_v1.info_hash.to_string()
        );

        // HTTP /api exposes subscription ops behind token auth and enforces add's output_dir/remote rules.
        let page = http(web_addr, "GET", "/", None, b"").await;
        assert!(page.starts_with("HTTP/1.1 200"), "{page}");
        let token = page
            .split("const token='")
            .nth(1)
            .unwrap()
            .split('\'')
            .next()
            .unwrap()
            .to_owned();
        let http_api = |body: Value| {
            let token = token.clone();
            async move {
                let raw = http(
                    web_addr,
                    "POST",
                    "/api",
                    Some(&token),
                    &serde_json::to_vec(&body).unwrap(),
                )
                .await;
                let (_, body) = raw.split_once("\r\n\r\n").unwrap();
                serde_json::from_str::<Value>(body).unwrap()
            }
        };
        let listed = http_api(json!({"op":"subscriptions"})).await;
        assert_eq!(listed["code"], 0, "{listed}");
        assert_eq!(listed["data"]["subscriptions"].as_array().unwrap().len(), 2);
        let rel = http_api(json!({"op":"subscribe","uri":uri_a,"output_dir":"relative/dir"})).await;
        assert_eq!(rel["code"], 2, "{rel}");
        let both =
            http_api(json!({"op":"subscribe","uri":uri_a,"remote":true,"output_dir":"/tmp/x"}))
                .await;
        assert_eq!(both["code"], 2, "{both}");

        daemon.stop().await;
        seed_v1.shutdown().await;
        seed_v2.shutdown().await;
    })
    .await
    .expect("subscription lifecycle, salted dirs, reannouncement, and restart");
}

#[tokio::test]
async fn subscription_retirements_rollback_manual_readd_cancellation_and_chaining() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dht = MockDht::start().await;
        let seed1 = SeedFixture::start("data.bin", b"payload-one").await;
        let seed2 = SeedFixture::start("data.bin", b"payload-two").await;
        let seed3 = SeedFixture::start("data.bin", b"payload-three").await;
        // Register peers for seed1 and seed3; intentionally leave seed2 unseeded so its
        // completion/metadata gate stays unmet while pending retirement!
        dht.register_peer(seed1.info_hash, seed1.addr());
        dht.register_peer(seed3.info_hash, seed3.addr());

        let kp = MutableKeypair::from_seed([0x44; 32]);
        let pk_hex = hex(&kp.public_key());
        let uri = format!("magnet:?xs=urn:btpk:{pk_hex}");

        let item1 = sign_bep46(&kp, b"", 1, seed1.info_hash, Some("v1"));
        dht.publish(item1.clone());
        let target = hex(&item1.target().0);

        let root = Temp::new();
        let mut daemon = Daemon::start(
            &root.0,
            DaemonConfig {
                dht: true,
                dht_bootstrap: vec![dht.router_addr.to_string()],
                active_downloads: 1,
                active_seeds: 4,
                ..DaemonConfig::default()
            },
        )
        .await;

        daemon
            .call(json!({
                "op": "subscribe",
                "uri": uri,
                "retention": "delete_payload",
            }))
            .await;
        wait_subscription(&daemon, &target, |s| s["seq"] == 1).await;
        daemon.state(&seed1.info_hash.to_string(), "seeding").await;
        let v1_dir = Path::new(
            daemon
                .call(json!({"op":"get","id":seed1.info_hash.to_string()}))
                .await["output_dir"]
                .as_str()
                .unwrap(),
        )
        .to_path_buf();
        assert!(v1_dir.join("data.bin").exists());

        // 1. Manually pause seed1, update to unseeded seed2 (schedules retirement of seed1),
        //    then roll back to seed1 (seq 3): cancels pending retirement, preserves ownership AND manual pause!
        daemon
            .call(json!({"op":"pause","id":seed1.info_hash.to_string()}))
            .await;
        dht.publish(sign_bep46(&kp, b"", 2, seed2.info_hash, Some("v2")));
        daemon
            .call(json!({"op":"refresh_subscription","id":target}))
            .await;
        assert_eq!(
            daemon
                .raw(json!({"op":"get","id":seed1.info_hash.to_string()}))
                .await["code"],
            0
        );
        dht.publish(sign_bep46(&kp, b"", 3, seed1.info_hash, Some("v1-back")));
        let rolled = daemon
            .call(json!({"op":"refresh_subscription","id":target}))
            .await;
        assert_eq!(rolled["seq"], 3);
        assert_eq!(rolled["current_torrent_id"], seed1.info_hash.to_string());
        assert_eq!(rolled["current_torrent_owned"], true);

        // Rolling back to already-complete seed1 automatically retires superseded unseeded seed2,
        // while preserving seed1's manual paused intent!
        wait_torrent_removed(&daemon, &seed2.info_hash.to_string()).await;
        let seed1_row = daemon
            .call(json!({"op":"get","id":seed1.info_hash.to_string()}))
            .await;
        assert_eq!(seed1_row["intent"], "paused");
        daemon
            .call(json!({"op":"resume","id":seed1.info_hash.to_string()}))
            .await;
        daemon.state(&seed1.info_hash.to_string(), "seeding").await;

        // 2. Deleting a replacement torrent cancels pending retirement rather than falsely firing it!
        dht.publish(sign_bep46(&kp, b"", 4, seed2.info_hash, Some("v2-again")));
        daemon
            .call(json!({"op":"refresh_subscription","id":target}))
            .await;
        daemon
            .call(json!({"op":"remove","id":seed2.info_hash.to_string()}))
            .await;
        // seed1 must still exist untouched!
        assert_eq!(
            daemon
                .raw(json!({"op":"get","id":seed1.info_hash.to_string()}))
                .await["code"],
            0
        );

        // 3. Chained updates during pending retirement: seed1 -> seed2 (unseeded) -> seed3 (seeded).
        //    Re-link seed1 as owned first via a fresh salted feed so we test clean chaining from owned seed1.
        let salt_chain = b"chain";
        let chain_uri = format!("magnet:?xs=urn:btpk:{pk_hex}&s={}", hex(salt_chain));
        // Remove seed1 first so the chain feed owns it fresh in its own version dir.
        daemon
            .call(json!({"op":"remove","id":seed1.info_hash.to_string(),"delete_payload":true}))
            .await;
        assert!(!v1_dir.join("data.bin").exists());

        let c1 = sign_bep46(&kp, salt_chain, 1, seed1.info_hash, Some("c1"));
        dht.publish(c1.clone());
        let chain_target = hex(&c1.target().0);
        daemon
            .call(json!({
                "op": "subscribe",
                "uri": chain_uri,
                "retention": "delete_payload",
            }))
            .await;
        wait_subscription(&daemon, &chain_target, |s| s["seq"] == 1).await;
        daemon.state(&seed1.info_hash.to_string(), "seeding").await;
        let chain_v1_dir = Path::new(
            daemon
                .call(json!({"op":"get","id":seed1.info_hash.to_string()}))
                .await["output_dir"]
                .as_str()
                .unwrap(),
        )
        .to_path_buf();

        // Advance chain feed to unseeded seed2 (schedules retirement of seed1 gated on seed2).
        dht.publish(sign_bep46(&kp, salt_chain, 2, seed2.info_hash, Some("c2")));
        daemon
            .call(json!({"op":"refresh_subscription","id":chain_target}))
            .await;
        // Advance chain feed to seeded seed3: re-targets seed1's retirement to seed3!
        dht.publish(sign_bep46(&kp, salt_chain, 3, seed3.info_hash, Some("c3")));
        daemon
            .call(json!({"op":"refresh_subscription","id":chain_target}))
            .await;
        daemon.state(&seed3.info_hash.to_string(), "seeding").await;
        // Once seed3 completes, BOTH seed1 and seed2 retire automatically and seed1's payload/dir vanish!
        wait_torrent_removed(&daemon, &seed1.info_hash.to_string()).await;
        wait_torrent_removed(&daemon, &seed2.info_hash.to_string()).await;
        assert!(!chain_v1_dir.join("data.bin").exists());
        assert!(!chain_v1_dir.exists());

        // 4. Manual removal + independent re-addition into another dir must NEVER inherit ownership
        //    or be accidentally deleted on subsequent feed updates or unsubscribe!
        let user_dir = Temp::new();
        std::fs::write(user_dir.0.join("data.bin"), b"payload-three").unwrap();
        // Manually remove seed3 from daemon (clears chain feed's current_torrent_id & ownership).
        daemon
            .call(json!({"op":"remove","id":seed3.info_hash.to_string(),"delete_payload":true}))
            .await;
        // Independently re-add seed3 into user_dir!
        let readded_id = daemon.add(&seed3.metainfo, Some(&user_dir.0)).await;
        assert_eq!(readded_id, seed3.info_hash.to_string());
        daemon.state(&readded_id, "seeding").await;

        // Feed publishes seq 4 pointing back to seed3 -> links with current_torrent_owned = false.
        dht.publish(sign_bep46(&kp, salt_chain, 4, seed3.info_hash, Some("c4")));
        let sub4 = daemon
            .call(json!({"op":"refresh_subscription","id":chain_target}))
            .await;
        assert_eq!(sub4["current_torrent_id"], readded_id);
        assert_eq!(sub4["current_torrent_owned"], false);

        // Unsubscribe --remove-torrent must REFUSE for an unowned torrent (code 2).
        let refused = daemon
            .raw(json!({"op":"unsubscribe","id":chain_target,"remove_torrent":true}))
            .await;
        assert_eq!(refused["code"], 2, "{refused}");

        // Feed advances to seq 5 (seed1) -> independent seed3 in user_dir is NEVER retired or deleted!
        dht.publish(sign_bep46(&kp, salt_chain, 5, seed1.info_hash, Some("c5")));
        daemon
            .call(json!({"op":"refresh_subscription","id":chain_target}))
            .await;
        daemon.state(&seed1.info_hash.to_string(), "seeding").await;
        assert_eq!(
            daemon.raw(json!({"op":"get","id":readded_id})).await["code"],
            0
        );
        assert_eq!(
            std::fs::read(user_dir.0.join("data.bin")).unwrap(),
            b"payload-three"
        );

        // Unsubscribe --delete-payload succeeds on owned seed1 and cleans up its proven version dir.
        let unsub_v_dir = Path::new(
            daemon
                .call(json!({"op":"get","id":seed1.info_hash.to_string()}))
                .await["output_dir"]
                .as_str()
                .unwrap(),
        )
        .to_path_buf();
        let unsub = daemon
            .call(json!({"op":"unsubscribe","id":chain_target,"delete_payload":true}))
            .await;
        assert_eq!(unsub["removed_torrent"], seed1.info_hash.to_string());
        assert_eq!(unsub["deleted_payload"], true);
        wait_torrent_removed(&daemon, &seed1.info_hash.to_string()).await;
        assert!(
            !unsub_v_dir.exists(),
            "owned version dir should be cleaned up"
        );

        // Removing an unrelated torrent in a user directory matching the version-dir naming pattern
        // with delete_payload must never delete the user's directory or its parent.
        let lookalike_root = Temp::new();
        let lookalike_parent = lookalike_root.0.join("0123456789abcdef");
        let lookalike_dir = lookalike_parent.join("seq-archive");
        std::fs::create_dir_all(&lookalike_dir).unwrap();
        let lookalike_id = daemon.add(&seed1.metainfo, Some(&lookalike_dir)).await;
        daemon.state(&lookalike_id, "seeding").await;
        daemon
            .call(json!({"op":"remove","id":lookalike_id,"delete_payload":true}))
            .await;
        assert!(lookalike_dir.exists(), "user seq-archive dir must remain");
        assert!(lookalike_parent.exists(), "user parent dir must remain");

        daemon.stop().await;
        seed1.shutdown().await;
        seed2.shutdown().await;
        seed3.shutdown().await;
    })
    .await
    .expect("subscription retirements, rollback, manual re-add, and chaining");
}

#[tokio::test]
async fn subscription_reports_not_connected_on_offline_dht() {
    let kp = MutableKeypair::from_seed([0x55; 32]);
    let uri = format!("magnet:?xs=urn:btpk:{}", hex(&kp.public_key()));
    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            dht: true,
            dht_bootstrap: Vec::new(),
            ..DaemonConfig::default()
        },
    )
    .await;

    let sub = daemon
        .call(json!({"op":"subscribe","uri":uri,"paused":true}))
        .await;
    let target = sub["target"].as_str().unwrap().to_owned();

    // Explicit refresh-subscription returns code 4 (Unavailable) and records last_error.
    let reply = daemon
        .raw(json!({"op":"refresh_subscription","id":target}))
        .await;
    assert_eq!(reply["code"], 4, "{reply}");

    let subs = daemon.call(json!({"op":"subscriptions"})).await;
    let entry = subs["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["target"] == target)
        .unwrap();
    assert!(entry["last_error"].is_string(), "{entry}");

    daemon.stop().await;
}

async fn wait_publication(
    daemon: &Daemon,
    target: &str,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let pubs = daemon.call(json!({"op":"publications"})).await;
            if let Some(entry) = pubs["publications"]
                .as_array()
                .unwrap()
                .iter()
                .find(|p| p["target"] == target)
                && predicate(entry)
            {
                return entry.clone();
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("publication condition")
}

fn create_torrent_bytes(
    dir: &Path,
    name: &str,
    data: &[u8],
    format: spill::engine::create::Format,
    private: bool,
) -> Vec<u8> {
    let file = dir.join(name);
    std::fs::write(&file, data).unwrap();
    let opts = spill::engine::create::Options {
        format,
        private,
        piece_length: 32768,
        creation_date: None,
        ..Default::default()
    };
    spill::engine::create::create(&file, &opts, &mut |_, _| Ok(()))
        .unwrap()
        .metainfo
}

#[tokio::test]
async fn publish_policy_v1_hybrid_salted_external_resolve_and_subscriber_update() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dht = MockDht::start().await;
        let files_dir = Temp::new();
        let v1_bytes = create_torrent_bytes(
            &files_dir.0,
            "v1.bin",
            b"v1-published-payload",
            spill::engine::create::Format::V1,
            false,
        );
        let hybrid_bytes = create_torrent_bytes(
            &files_dir.0,
            "hybrid.bin",
            b"hybrid-published-payload",
            spill::engine::create::Format::Hybrid,
            false,
        );
        let priv_bytes = create_torrent_bytes(
            &files_dir.0,
            "priv.bin",
            b"private-payload",
            spill::engine::create::Format::V1,
            true,
        );
        let v2_bytes = create_torrent_bytes(
            &files_dir.0,
            "v2only.bin",
            b"pure-v2-payload",
            spill::engine::create::Format::V2,
            false,
        );

        let pub_root = Temp::new();
        let mut publisher = Daemon::start(
            &pub_root.0,
            DaemonConfig {
                dht: true,
                dht_bootstrap: vec![dht.router_addr.to_string()],
                active_downloads: 4,
                active_seeds: 4,
                ..DaemonConfig::default()
            },
        )
        .await;

        let v1_id = publisher.add(&v1_bytes, Some(&files_dir.0)).await;
        let hybrid_id = publisher.add(&hybrid_bytes, Some(&files_dir.0)).await;
        let priv_id = publisher.add(&priv_bytes, Some(&files_dir.0)).await;
        let v2_id = publisher.add(&v2_bytes, Some(&files_dir.0)).await;
        let unresolved_magnet = "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let magnet_id = publisher
            .call(json!({"op":"add","magnet":unresolved_magnet}))
            .await["id"]
            .as_str()
            .unwrap()
            .to_owned();

        publisher.state(&v1_id, "seeding").await;
        publisher.state(&hybrid_id, "seeding").await;
        let pub_addr: SocketAddr = publisher.call(json!({"op":"health"})).await["listen"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let v1_ih: InfoHashV1 = v1_id.parse().unwrap();
        let hybrid_ih: InfoHashV1 = hybrid_id.parse().unwrap();
        dht.register_peer(v1_ih, pub_addr);
        dht.register_peer(hybrid_ih, pub_addr);

        // Policy rejections: unresolved magnet, private torrent, pure v2 torrent.
        for bad_id in [&magnet_id, &priv_id, &v2_id] {
            let reply = publisher
                .raw(json!({"op":"publish","torrent_id":bad_id}))
                .await;
            assert_eq!(reply["code"], 2, "expected rejection for {bad_id}: {reply}");
        }

        // Publish v1 unsalted + hybrid salted sharing one imported Ed25519 key file.
        let key_dir = Temp::new();
        let key_path = key_dir.0.join("shared.key");
        let seed = [0x77u8; 32];
        std::fs::write(&key_path, seed).unwrap();
        let kp = MutableKeypair::from_seed(seed);
        let pk_hex = hex(&kp.public_key());

        let pub1 = publisher
            .call(json!({
                "op": "publish",
                "torrent_id": v1_id,
                "key_file": key_path,
                "name": "Unsalted Feed",
            }))
            .await;
        assert_eq!(pub1["public_key"], pk_hex);
        assert_eq!(pub1["seq"], 1);
        assert_eq!(pub1["state"], "published");
        assert_eq!(pub1["info_hash"], v1_id);
        assert_eq!(pub1["last_stored_nodes"], 1);

        // Verify stored key permissions (0o700 dir, 0o600 file).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let keys_dir = pub_root.0.join("state/keys");
            let stored_key = keys_dir.join(format!("{pk_hex}.key"));
            assert_eq!(
                std::fs::metadata(&keys_dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::metadata(&stored_key).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        let salt = b"nightly";
        let salt_hex = hex(salt);
        let pub_salted = publisher
            .call(json!({
                "op": "publish",
                "torrent_id": v1_id,
                "key_file": key_path,
                "salt": salt_hex,
                "name": "Nightly v1",
            }))
            .await;
        assert_eq!(pub_salted["public_key"], pk_hex);
        assert_eq!(pub_salted["salt"], salt_hex);
        assert_eq!(pub_salted["seq"], 1);
        let salted_target = pub_salted["target"].as_str().unwrap().to_owned();
        let salted_uri = pub_salted["uri"].as_str().unwrap().to_owned();

        // External library Session resolves the salted btpk item via DHT.
        let ext = Session::bind(
            NetworkOptions {
                listen: "127.0.0.1:0".parse().unwrap(),
                allow_local_network: true,
                utp: false,
                dht: Some(spill::engine::DhtOptions {
                    saved: None,
                    routers: vec![dht.router_addr.to_string()],
                }),
                ..Default::default()
            },
            Limits::default(),
        )
        .await
        .unwrap();
        let resolved = ext
            .dht_get_mutable(kp.public_key(), salt, None)
            .await
            .unwrap()
            .expect("external session resolves salted publication");
        assert_eq!(resolved.seq(), 1);
        let payload = Bep46Payload::decode(resolved.value()).unwrap();
        assert_eq!(payload.info_hash, v1_ih);
        ext.shutdown().await.unwrap();

        // Subscriber daemon subscribes to the salted URI, downloads v1, then picks up hybrid v2 after --update!
        let sub_root = Temp::new();
        let mut subscriber = Daemon::start(
            &sub_root.0,
            DaemonConfig {
                dht: true,
                dht_bootstrap: vec![dht.router_addr.to_string()],
                active_downloads: 4,
                active_seeds: 4,
                ..DaemonConfig::default()
            },
        )
        .await;
        subscriber
            .call(json!({"op":"subscribe","uri":salted_uri}))
            .await;
        wait_subscription(&subscriber, &salted_target, |s| s["seq"] == 1).await;
        subscriber.state(&v1_id, "seeding").await;

        let pub_updated = publisher
            .call(json!({
                "op": "publish",
                "torrent_id": hybrid_id,
                "update": salted_target,
                "name": "Nightly v2",
            }))
            .await;
        assert_eq!(pub_updated["seq"], 2);
        assert_eq!(pub_updated["state"], "published");
        assert_eq!(pub_updated["info_hash"], hybrid_id);
        let target_bytes = resolved.target().0;
        assert_eq!(dht.last_cas(&target_bytes), Some(Some(1)));

        subscriber
            .call(json!({"op":"refresh_subscription","id":salted_target}))
            .await;
        wait_subscription(&subscriber, &salted_target, |s| s["seq"] == 2).await;
        subscriber.state(&hybrid_id, "seeding").await;

        subscriber.stop().await;
        publisher.stop().await;
    })
    .await
    .expect("publish policy, v1/hybrid/salted, external resolve, and subscriber update");
}

#[tokio::test]
async fn publish_crash_recovery_and_pending_retry_on_offline_dht() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dht = MockDht::start().await;
        let files_dir = Temp::new();
        let t1 = create_torrent_bytes(
            &files_dir.0,
            "a.bin",
            b"payload-a",
            spill::engine::create::Format::V1,
            false,
        );
        let t2 = create_torrent_bytes(
            &files_dir.0,
            "b.bin",
            b"payload-b",
            spill::engine::create::Format::V1,
            false,
        );

        let root = Temp::new();
        let mut daemon = Daemon::start(
            &root.0,
            DaemonConfig {
                dht: true,
                dht_bootstrap: vec![dht.router_addr.to_string()],
                active_seeds: 4,
                ..DaemonConfig::default()
            },
        )
        .await;
        let id1 = daemon.add(&t1, Some(&files_dir.0)).await;
        let id2 = daemon.add(&t2, Some(&files_dir.0)).await;
        daemon.state(&id1, "seeding").await;
        daemon.state(&id2, "seeding").await;

        // 1. Idempotent crash recovery: publish seq=5, then simulate crash after DHT stored seq=6
        //    (from cas=5) before local acknowledgement committed.
        let key_dir = Temp::new();
        let key_path = key_dir.0.join("crash.key");
        let seed = [0x88u8; 32];
        std::fs::write(&key_path, seed).unwrap();
        let kp = MutableKeypair::from_seed(seed);

        let pub5 = daemon
            .call(json!({
                "op": "publish",
                "torrent_id": id1,
                "key_file": key_path,
                "seq": 5,
            }))
            .await;
        assert_eq!(pub5["seq"], 5);
        assert_eq!(pub5["state"], "published");
        let target = pub5["target"].as_str().unwrap().to_owned();
        daemon.stop().await;

        // Remote DHT already accepted seq=6; local SQLite still has seq=6, cas_seq=5, state='pending'.
        let ih2: InfoHashV1 = id2.parse().unwrap();
        let item6 = sign_bep46(&kp, b"", 6, ih2, Some("b.bin"));
        dht.publish(item6.clone());
        {
            let db = rusqlite::Connection::open(root.0.join("state/catalog.sqlite")).unwrap();
            db.execute(
                "UPDATE publications SET torrent_id=?2,info_hash=?3,seq=6,signed_value=?4,signature=?5,cas_seq=5,state='pending',last_error=NULL WHERE target=?1",
                rusqlite::params![
                    target,
                    id2,
                    id2,
                    item6.value(),
                    item6.signature().as_slice(),
                ],
            )
            .unwrap();
            db.execute(
                "UPDATE publication_seq_history SET last_seq=6 WHERE target=?1",
                [&target],
            )
            .unwrap();
        }

        // Restart daemon: coordinator retries 'pending' immediately, refreshes identical seq=6 without
        // stale cas=5, and recovers cleanly to 'published' (NOT 'conflict')!
        let mut daemon = Daemon::start_config(&root.0).await;
        let recovered =
            wait_publication(&daemon, &target, |p| p["state"] == "published" && p["seq"] == 6)
                .await;
        assert_eq!(recovered["last_cas_conflicts"], 0);
        assert!(recovered["last_error"].is_null());
        assert_eq!(dht.last_cas(&item6.target().0), Some(None));

        // Concurrent updates to the same target must serialize remote discovery + CAS so neither
        // submits a stale CAS value (producing clean seq=7 and seq=8 with zero 301 conflicts).
        let (u1, u2) = tokio::join!(
            daemon.call(json!({
                "op": "publish",
                "torrent_id": id1,
                "update": target,
                "name": "concurrent-a",
            })),
            daemon.call(json!({
                "op": "publish",
                "torrent_id": id2,
                "update": target,
                "name": "concurrent-b",
            })),
        );
        assert_eq!(u1["state"], "published");
        assert_eq!(u2["state"], "published");
        assert_eq!(u1["last_cas_conflicts"], 0);
        assert_eq!(u2["last_cas_conflicts"], 0);
        let mut seqs = [u1["seq"].as_i64().unwrap(), u2["seq"].as_i64().unwrap()];
        seqs.sort_unstable();
        assert_eq!(seqs, [7, 8]);

        daemon.stop().await;

        // 2. Offline DHT discovery policy & pending retry on NotConnected:
        //    - Imported key without local history or explicit --seq is refused without creating a publication.
        //    - Fresh generated key AND imported key with explicit --seq persist 'pending' (with 3600s
        //      republish interval) and retry promptly once a DHT contact arrives.
        let offline_root = Temp::new();
        let mut offline_daemon = Daemon::start(
            &offline_root.0,
            DaemonConfig {
                dht: true,
                dht_bootstrap: Vec::new(),
                active_seeds: 4,
                ..DaemonConfig::default()
            },
        )
        .await;
        let off_id = offline_daemon.add(&t2, Some(&files_dir.0)).await;
        offline_daemon.state(&off_id, "seeding").await;

        let refused_import = offline_daemon
            .raw(json!({
                "op": "publish",
                "torrent_id": off_id,
                "key_file": key_path,
                "salt": hex(b"offline-refused"),
            }))
            .await;
        assert_eq!(refused_import["code"], 4, "{refused_import}");
        assert!(
            offline_daemon.call(json!({"op":"publications"})).await["publications"]
                .as_array()
                .unwrap()
                .is_empty(),
            "refused offline key import must not create a pending publication"
        );
        assert!(!offline_root.0.join("state/keys").exists());

        // Fresh key succeeds offline into 'pending' at seq=1.
        let fresh_reply = offline_daemon
            .raw(json!({
                "op": "publish",
                "torrent_id": off_id,
                "republish_interval_secs": 3600,
            }))
            .await;
        assert_eq!(fresh_reply["code"], 4, "{fresh_reply}");

        // Imported key with explicit recovery --seq=42 also persists 'pending'.
        let offline_salt = hex(b"offline-retry");
        let explicit_reply = offline_daemon
            .raw(json!({
                "op": "publish",
                "torrent_id": off_id,
                "key_file": key_path,
                "salt": offline_salt,
                "seq": 42,
                "republish_interval_secs": 3600,
            }))
            .await;
        assert_eq!(explicit_reply["code"], 4, "{explicit_reply}");

        let pubs = offline_daemon.call(json!({"op":"publications"})).await;
        let pubs_arr = pubs["publications"].as_array().unwrap();
        assert_eq!(pubs_arr.len(), 2, "{pubs}");
        let fresh_target = pubs_arr
            .iter()
            .find(|p| p["seq"] == 1)
            .unwrap()["target"]
            .as_str()
            .unwrap()
            .to_owned();
        let explicit_target = hex(&mutable_target(&kp.public_key(), b"offline-retry").0);

        let udp_listen: SocketAddr = offline_daemon.call(json!({"op":"health"})).await["network"]
            ["udp_listen"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        dht.introduce_to(udp_listen).await;
        let fresh_online = wait_publication(&offline_daemon, &fresh_target, |p| {
            p["state"] == "published" && p["last_stored_nodes"].as_u64().unwrap_or(0) >= 1
        })
        .await;
        assert!(fresh_online["last_error"].is_null());
        let explicit_online = wait_publication(&offline_daemon, &explicit_target, |p| {
            p["state"] == "published" && p["seq"] == 42
        })
        .await;
        assert!(explicit_online["last_error"].is_null());

        offline_daemon.stop().await;
    })
    .await
    .expect("publish crash recovery and pending retry");
}

#[tokio::test]
async fn publish_conflicts_history_keys_recovery_and_http_guardrails() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dht = MockDht::start_with_stale_replica().await;
        let files_dir = Temp::new();
        let t1 = create_torrent_bytes(
            &files_dir.0,
            "one.bin",
            b"one-data",
            spill::engine::create::Format::V1,
            false,
        );
        let t2 = create_torrent_bytes(
            &files_dir.0,
            "two.bin",
            b"two-data",
            spill::engine::create::Format::V1,
            false,
        );

        let web_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let web_addr = web_listener.local_addr().unwrap();
        drop(web_listener);

        let root = Temp::new();
        let mut daemon = Daemon::start(
            &root.0,
            DaemonConfig {
                dht: true,
                dht_bootstrap: vec![dht.router_addr.to_string()],
                web_listen: Some(web_addr),
                active_seeds: 4,
                ..DaemonConfig::default()
            },
        )
        .await;
        let id1 = daemon.add(&t1, Some(&files_dir.0)).await;
        let id2 = daemon.add(&t2, Some(&files_dir.0)).await;
        daemon.state(&id1, "seeding").await;
        daemon.state(&id2, "seeding").await;

        let key_dir = Temp::new();
        let key_path = key_dir.0.join("k.key");
        let seed = [0x91u8; 32];
        std::fs::write(&key_path, seed).unwrap();
        let kp = MutableKeypair::from_seed(seed);

        // 1. Partial replica disagreement: primary accepts, stale replica returns 301.
        //    Publication stays 'published' with both last_stored_nodes and last_cas_conflicts recorded!
        let pub1 = daemon
            .call(json!({
                "op": "publish",
                "torrent_id": id1,
                "key_file": key_path,
                "republish_interval_secs": 60,
            }))
            .await;
        assert_eq!(pub1["state"], "published");
        assert_eq!(pub1["last_stored_nodes"], 1);
        assert!(pub1["last_cas_conflicts"].as_u64().unwrap() >= 1);
        let target = pub1["target"].as_str().unwrap().to_owned();

        // 2. HTTP /api rejects Publish { key_file: Some(_) } and Unpublish { delete_key: true } with 403.
        let page = http(web_addr, "GET", "/", None, b"").await;
        let token = page
            .split("const token='")
            .nth(1)
            .unwrap()
            .split('\'')
            .next()
            .unwrap()
            .to_owned();
        let resp_key = http(
            web_addr,
            "POST",
            "/api",
            Some(&token),
            &serde_json::to_vec(&json!({
                "op": "publish",
                "torrent_id": id1,
                "key_file": key_path,
            }))
            .unwrap(),
        )
        .await;
        assert!(resp_key.starts_with("HTTP/1.1 403"), "{resp_key}");
        let resp_del = http(
            web_addr,
            "POST",
            "/api",
            Some(&token),
            &serde_json::to_vec(&json!({
                "op": "unpublish",
                "id": target,
                "delete_key": true,
            }))
            .unwrap(),
        )
        .await;
        assert!(resp_del.starts_with("HTTP/1.1 403"), "{resp_del}");

        // 3. Verified higher-seq conflict transitions to 'conflict' and suspends periodic republishing
        //    until resolved via publish --update.
        let ih2: InfoHashV1 = id2.parse().unwrap();
        let remote_conflict = sign_bep46(&kp, b"", 10, ih2, Some("remote-seq-10"));
        dht.publish(remote_conflict.clone());
        daemon.stop().await;
        {
            let db = rusqlite::Connection::open(root.0.join("state/catalog.sqlite")).unwrap();
            db.execute(
                "UPDATE publications SET last_published_at=0 WHERE target=?1",
                [&target],
            )
            .unwrap();
        }
        let mut daemon = Daemon::start_config(&root.0).await;
        let conflicted = wait_publication(&daemon, &target, |p| p["state"] == "conflict").await;
        assert!(
            conflicted["last_error"]
                .as_str()
                .unwrap()
                .contains("seq 10"),
            "{conflicted}"
        );
        let puts_after_conflict = dht.put_count(&remote_conflict.target().0);
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            dht.put_count(&remote_conflict.target().0),
            puts_after_conflict
        );

        // Clear the remote DHT so seq=10 is no longer reachable remotely: the daemon must STILL
        // remember seq=10 in publication_seq_history and advance to seq=11!
        dht.clear_items();
        let resolved = daemon
            .call(json!({
                "op": "publish",
                "torrent_id": id2,
                "update": target,
            }))
            .await;
        assert_eq!(resolved["state"], "published");
        assert_eq!(resolved["seq"], 11);

        // 4. Shared-key protection & sequence history preservation after unpublish.
        let salted_pub = daemon
            .call(json!({
                "op": "publish",
                "torrent_id": id1,
                "key_file": key_path,
                "salt": hex(b"second"),
            }))
            .await;
        let salted_target = salted_pub["target"].as_str().unwrap().to_owned();

        // Refuses --delete-key while another active publication shares the key.
        let shared_refuse = daemon
            .raw(json!({"op":"unpublish","id":target,"delete_key":true}))
            .await;
        assert_eq!(shared_refuse["code"], 2, "{shared_refuse}");

        // Unpublish without --delete-key preserves key and sequence history even after DHT expiry!
        daemon
            .call(json!({"op":"unpublish","id":target,"delete_key":false}))
            .await;
        dht.clear_items();
        let republished = daemon
            .call(json!({
                "op": "publish",
                "torrent_id": id1,
                "key_file": key_path,
            }))
            .await;
        assert_eq!(republished["seq"], 12);

        // Unpublish both, deleting key on the last one.
        daemon
            .call(json!({"op":"unpublish","id":salted_target}))
            .await;
        daemon
            .call(json!({"op":"unpublish","id":target,"delete_key":true}))
            .await;
        assert!(
            !root
                .0
                .join(format!("state/keys/{}.key", hex(&kp.public_key())))
                .exists()
        );

        // 5. --key-file recovery advances to remote_seq + 1, and i64::MAX exhaustion is rejected.
        let rec_seed = [0x92u8; 32];
        let rec_key = key_dir.0.join("rec.key");
        std::fs::write(&rec_key, rec_seed).unwrap();
        let rec_kp = MutableKeypair::from_seed(rec_seed);
        dht.publish(sign_bep46(&rec_kp, b"", 7, ih2, Some("remote-7")));
        let recovered_pub = daemon
            .call(json!({
                "op": "publish",
                "torrent_id": id1,
                "key_file": rec_key,
            }))
            .await;
        assert_eq!(recovered_pub["seq"], 8);

        let max_seed = [0x93u8; 32];
        let max_key = key_dir.0.join("max.key");
        std::fs::write(&max_key, max_seed).unwrap();
        let max_kp = MutableKeypair::from_seed(max_seed);
        dht.publish(sign_bep46(&max_kp, b"", i64::MAX, ih2, Some("exhausted")));
        let exhausted = daemon
            .raw(json!({
                "op": "publish",
                "torrent_id": id1,
                "key_file": max_key,
            }))
            .await;
        assert_eq!(exhausted["code"], 2, "{exhausted}");

        // 6. Missing-key resilience after restore-catalog (never panics; records missing key error;
        //    recovers via publish --update --key-file).
        let snap_path = root.0.join("catalog-v7.sqlite");
        daemon
            .call(json!({"op":"export_catalog","path":snap_path}))
            .await;
        daemon.stop().await;

        let restore_root = Temp::new();
        let restore_state = restore_root.0.join("state");
        let (code, _, stderr) = run_cli(&[
            "restore-catalog",
            snap_path.to_str().unwrap(),
            "--state-dir",
            restore_state.to_str().unwrap(),
        ])
        .await;
        assert_eq!(code, 0, "{stderr}");
        let rec_target = recovered_pub["target"].as_str().unwrap().to_owned();
        {
            let db = rusqlite::Connection::open(restore_state.join("catalog.sqlite")).unwrap();
            db.execute(
                "UPDATE publications SET last_published_at=0 WHERE target=?1",
                [&rec_target],
            )
            .unwrap();
        }
        let mut restored = Daemon::start(
            &restore_root.0,
            DaemonConfig {
                dht: true,
                dht_bootstrap: vec![dht.router_addr.to_string()],
                ..DaemonConfig::default()
            },
        )
        .await;
        let missing = wait_publication(&restored, &rec_target, |p| {
            p["last_error"].as_str() == Some("missing Ed25519 key file")
        })
        .await;
        assert_eq!(missing["state"], "published");

        // A mismatched/corrupt key file must report an actionable mismatch error rather than "missing".
        restored.stop().await;
        std::fs::create_dir_all(restore_state.join("keys")).unwrap();
        let rec_pubkey = hex(&rec_kp.public_key());
        let bad_key_path = restore_state.join(format!("keys/{rec_pubkey}.key"));
        std::fs::write(&bad_key_path, [0x01u8; 32]).unwrap();
        let mut restored = Daemon::start_config(&restore_root.0).await;
        let mismatch = wait_publication(&restored, &rec_target, |p| {
            p["last_error"]
                .as_str()
                .is_some_and(|e| e.contains("does not match its public key filename"))
        })
        .await;
        assert_eq!(mismatch["state"], "published");

        // Remove the bad key file and recover cleanly via publish --update --key-file!
        std::fs::remove_file(&bad_key_path).unwrap();
        let fixed = restored
            .call(json!({
                "op": "publish",
                "torrent_id": id1,
                "update": rec_target,
                "key_file": rec_key,
            }))
            .await;
        assert_eq!(fixed["state"], "published");
        assert_eq!(fixed["seq"], 9);
        assert!(fixed["last_error"].is_null());

        restored.stop().await;
    })
    .await
    .expect("publish conflicts, history, keys, recovery, and HTTP guardrails");
}
