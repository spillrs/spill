use crate::common::{Daemon, DaemonConfig, peer_frame, raw_peer};
use crate::payload::{Temp, seed_metainfo};
use serde_json::json;
use sha1::Digest;
use spill::protocol::peer::{
    Handshake,
    message::{BlockRequest, Message},
};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

async fn connect_fast_peer(
    address: &str,
    hash: [u8; 20],
    id: u8,
    bitfield: Option<u8>,
) -> TcpStream {
    let mut peer = TcpStream::connect(address).await.unwrap();
    let mut reserved = [0; 8];
    reserved[7] = 4;
    peer.write_all(
        &Handshake {
            reserved,
            info_hash: hash,
            peer_id: [id; 20],
        }
        .encode(),
    )
    .await
    .unwrap();
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await.unwrap();
    assert_ne!(hello[27] & 4, 0);
    if let Some(bits) = bitfield {
        peer.write_all(&[0, 0, 0, 2, 5, bits, 0, 0, 0, 1, 1])
            .await
            .unwrap();
    } else {
        peer.write_all(&[0, 0, 0, 1, 14, 0, 0, 0, 1, 1])
            .await
            .unwrap();
    }
    peer
}

async fn next_peer_request(peer: &mut TcpStream) -> BlockRequest {
    loop {
        if let Message::Request(request) = Message::decode(&peer_frame(peer).await, 1024 * 1024)
            .unwrap()
            .0
        {
            return request;
        }
    }
}

async fn send_peer_block(peer: &mut TcpStream, req: BlockRequest, piece: &[u8]) {
    let start = req.begin as usize;
    let msg = Message::Piece {
        index: req.index,
        begin: req.begin,
        block: &piece[start..start + req.length as usize],
    };
    let mut bytes = vec![0; msg.encoded_len(1024 * 1024).unwrap()];
    msg.encode(&mut bytes, 1024 * 1024).unwrap();
    peer.write_all(&bytes).await.unwrap();
}

#[tokio::test]
async fn adopted_seed_reopens_hardlinks_but_rejects_replacements_after_eviction() {
    use crate::common::multifile_metainfo;
    use spill::protocol::peer::message::{BlockRequest, Message};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let root = Temp::new();
    let payload = root.0.join("downloads/test");
    std::fs::create_dir_all(&payload).unwrap();
    let names: Vec<_> = (0..513).map(|i| format!("file-{i:03}")).collect();
    let files: Vec<_> = names
        .iter()
        .map(|name| (name.as_str(), b"good".as_slice(), false))
        .collect();
    for name in &names {
        std::fs::write(payload.join(name), b"good").unwrap();
    }
    let meta = multifile_metainfo("", &files);
    let hash = spill::engine::parse_owned(&meta)
        .unwrap()
        .info_hash()
        .wire_key();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            active_seeds: 2,
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon.add(&meta, None).await;
    daemon.state(&id, "seeding").await;
    let health = daemon.call(json!({"op":"health"})).await;
    let address = health["listen"].as_str().unwrap();
    let request = |index| {
        let mut bytes = [0; 17];
        Message::Request(BlockRequest {
            index,
            begin: 0,
            length: 4,
        })
        .encode(&mut bytes, 16384)
        .unwrap();
        bytes
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut peer = raw_peer(address, hash, 81).await;
        peer.write_all(&[0, 0, 0, 1, 2]).await.unwrap();
        while !matches!(
            Message::decode(&peer_frame(&mut peer).await, 16384)
                .unwrap()
                .0,
            Message::Unchoke
        ) {}
        let first = payload.join(&names[0]);
        let reader = std::fs::File::open(&first).unwrap();
        for pass in 0..2 {
            for index in 0..names.len() as u32 {
                peer.write_all(&request(index)).await.unwrap();
                loop {
                    let frame = peer_frame(&mut peer).await;
                    if let Message::Piece {
                        index: received,
                        block,
                        ..
                    } = Message::decode(&frame, 16384).unwrap().0
                    {
                        assert_eq!((received, block), (index, b"good".as_slice()));
                        break;
                    }
                }
                if pass == 1 && index == 0 {
                    let alias = daemon
                        .add(&seed_metainfo("alias", b"good", None), None)
                        .await;
                    daemon.state(&alias, "seeding").await;
                }
            }
            if pass == 0 {
                std::fs::hard_link(&first, root.0.join("downloads/alias")).unwrap();
                rustix::fs::flock(&reader, rustix::fs::FlockOperation::NonBlockingLockShared)
                    .unwrap();
            }
        }
        drop(reader);
        // Prove the original handle was evicted, then keep the old inode alive
        // so it cannot be recycled for the equal-sized replacement.
        let lease = std::fs::File::open(&first).unwrap();
        rustix::fs::flock(&lease, rustix::fs::FlockOperation::NonBlockingLockExclusive).unwrap();
        std::fs::rename(&first, payload.join("old")).unwrap();
        std::fs::write(&first, b"evil").unwrap();
        peer.write_all(&request(0)).await.unwrap();
        let mut trailing = Vec::new();
        let result = peer.read_to_end(&mut trailing).await;
        assert!(
            result.is_ok() || result.unwrap_err().kind() == std::io::ErrorKind::ConnectionReset
        );
        assert!(
            !trailing
                .windows(4)
                .any(|bytes| bytes == b"evil" || bytes == b"good")
        );
    })
    .await
    .expect("evicted seed upload should fail rather than serve a replacement");
    daemon.stop().await;
}

#[tokio::test]
async fn overlapping_uploads_in_opposite_orders_do_not_deadlock() {
    use spill::protocol::peer::message::{BlockRequest, Message};
    use tokio::io::AsyncWriteExt;
    const BLOCK: usize = 16384;
    const BLOCKS: usize = 128;
    let payload: Vec<_> = (0..BLOCK * BLOCKS).map(|i| (i / BLOCK) as u8).collect();
    let bytes = seed_metainfo("x", &payload, None);
    let hash = *spill::engine::parse_owned(&bytes)
        .unwrap()
        .info_hash()
        .v1()
        .unwrap()
        .as_bytes();
    let root = Temp::new();
    std::fs::create_dir_all(root.0.join("downloads")).unwrap();
    std::fs::write(root.0.join("downloads/x"), &payload).unwrap();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon.add(&bytes, None).await;
    daemon.state(&id, "seeding").await;
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut a = raw_peer(&address, hash, 11).await;
    let mut b = raw_peer(&address, hash, 12).await;
    async fn unchoke(peer: &mut tokio::net::TcpStream) {
        peer.write_all(&[0, 0, 0, 1, 2]).await.unwrap();
        loop {
            if matches!(
                Message::decode(&peer_frame(peer).await, 4 * 1024 * 1024)
                    .unwrap()
                    .0,
                Message::Unchoke
            ) {
                break;
            }
        }
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(unchoke(&mut a), unchoke(&mut b));
    })
    .await
    .unwrap();
    let requests = |reverse: bool| {
        let mut bytes = Vec::new();
        for n in 0..BLOCKS {
            let block = if reverse { BLOCKS - 1 - n } else { n };
            let message = Message::Request(BlockRequest {
                index: 0,
                begin: (block * BLOCK) as u32,
                length: BLOCK as u32,
            });
            let start = bytes.len();
            bytes.resize(start + message.encoded_len(4 * 1024 * 1024).unwrap(), 0);
            message
                .encode(&mut bytes[start..], 4 * 1024 * 1024)
                .unwrap();
        }
        bytes
    };
    let forward = requests(false);
    let reverse = requests(true);
    async fn receive(peer: &mut tokio::net::TcpStream, payload: &[u8]) {
        let mut seen = [false; BLOCKS];
        for _ in 0..BLOCKS {
            loop {
                let frame = peer_frame(peer).await;
                if let Message::Piece {
                    index,
                    begin,
                    block,
                } = Message::decode(&frame, 4 * 1024 * 1024).unwrap().0
                {
                    assert_eq!(index, 0);
                    assert_eq!(block, &payload[begin as usize..begin as usize + BLOCK]);
                    assert!(!seen[begin as usize / BLOCK]);
                    seen[begin as usize / BLOCK] = true;
                    break;
                }
            }
        }
    }
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        let (a_sent, b_sent) = tokio::join!(a.write_all(&forward), b.write_all(&reverse));
        a_sent.unwrap();
        b_sent.unwrap();
        tokio::join!(receive(&mut a, &payload), receive(&mut b, &payload));
    })
    .await;
    if completed.is_err() {
        let row = daemon.call(json!({"op":"get", "id":id})).await;
        panic!("overlapping upload queues must drain before request timeout: {row}");
    }
    daemon.stop().await;
}

#[tokio::test]
async fn endgame_requests_progress_while_other_duplicates_are_stalled() {
    const BLOCK: usize = 16384;
    let payload: Vec<_> = (0..32 * BLOCK).map(|i| ((i / BLOCK) ^ i) as u8).collect();
    let mut bytes = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{}e6:pieces20:",
        payload.len(),
        payload.len()
    )
    .into_bytes();
    bytes.extend_from_slice(&sha1::Sha1::digest(&payload));
    bytes.extend_from_slice(b"ee");
    let hash = *spill::engine::parse_owned(&bytes)
        .unwrap()
        .info_hash()
        .v1()
        .unwrap()
        .as_bytes();
    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon.add(&bytes, None).await;
    daemon.state(&id, "downloading").await;
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut primary = connect_fast_peer(&address, hash, 1, None).await;
    let mut held = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        // Grow the normal peer window past sixteen before withholding the tail.
        for _ in 0..7 {
            let req = next_peer_request(&mut primary).await;
            send_peer_block(&mut primary, req, &payload).await;
        }
        let eighth = next_peer_request(&mut primary).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        send_peer_block(&mut primary, eighth, &payload).await;
        while held.len() < 16 {
            let request = next_peer_request(&mut primary).await;
            if request.begin < (16 * BLOCK) as u32 {
                send_peer_block(&mut primary, request, &payload).await;
            } else {
                held.push(request);
            }
        }
    })
    .await
    .expect("primary must acquire the sixteen tail blocks");
    primary.write_all(&[0, 0, 0, 1, 0]).await.unwrap();
    // Wait until the daemon has processed all 16 delivered blocks before connecting stalled.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            if row["downloaded_bytes"].as_u64().unwrap() == (16 * BLOCK) as u64 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("daemon must receive all sixteen warmup blocks");

    let mut stalled = connect_fast_peer(&address, hash, 2, None).await;
    let mut duplicates = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        for _ in 0..8 {
            let request = next_peer_request(&mut stalled).await;
            assert!(held.contains(&request));
            duplicates.push(request);
        }
    })
    .await
    .expect("second peer must acquire eight duplicate requests");
    // Fast choke retains these requests: the peer may still fulfill them later.
    stalled.write_all(&[0, 0, 0, 1, 0]).await.unwrap();

    let mut healthy = connect_fast_peer(&address, hash, 3, None).await;
    let mut rescued = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        for _ in 0..8 {
            let request = next_peer_request(&mut healthy).await;
            assert!(held.contains(&request));
            assert!(!duplicates.contains(&request));
            assert!(!rescued.contains(&request));
            rescued.push(request);
        }
    })
    .await
    .expect("healthy peer must receive the other tail blocks without a 30-second timeout");

    let mut fourth = connect_fast_peer(&address, hash, 4, None).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(500), next_peer_request(&mut fourth))
            .await
            .is_err(),
        "each outstanding block already has two live copies"
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            let peers = row["transfer"]["peers"].as_array().unwrap();
            if peers.len() == 4 {
                let free = row["transfer"]["writer_free_slots"].as_u64().unwrap();
                let slots = spill::engine::profile::Profile::DEFAULT.write_queue_bytes
                    / spill::engine::profile::BLOCK_LEN as usize;
                assert!(free <= slots as u64, "{row}");
                assert!(row["transfer"]["diagnostics_age_ms"].is_u64());
                let storage = &row["transfer"]["storage"];
                assert!(storage["operation"].is_string());
                assert!(storage["operation_age_ms"].is_u64());
                assert!(storage["hashes_in_flight"].as_u64().unwrap() <= 2);
                assert!(storage["reads_in_flight"].as_u64().unwrap() <= 4);
                assert_eq!(row["transfer"]["upload_reads_in_flight"], 0);
                assert!(
                    peers
                        .iter()
                        .all(|peer| peer["detail"]["fast_extension"] == true)
                );
                assert!(
                    peers
                        .iter()
                        .any(|peer| peer["detail"]["remote_choking"] == true
                            && peer["detail"]["assigned_requests"] == 16)
                );
                assert_eq!(
                    peers
                        .iter()
                        .map(|peer| peer["detail"]["authorized_requests"].as_u64().unwrap())
                        .sum::<u64>(),
                    32
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("JSON must expose the stalled Fast peers and outstanding requests");
    // Disconnecting a duplicate holder must make its blocks eligible for reassignment
    // to another peer without ever authorizing a third copy.
    drop(stalled);
    let mut reassigned = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        for _ in 0..8 {
            let request = next_peer_request(&mut fourth).await;
            assert!(duplicates.contains(&request));
            assert!(!reassigned.contains(&request));
            reassigned.push(request);
        }
    })
    .await
    .expect("fourth peer must receive the disconnected duplicate holder's eight blocks");
    let mut fifth = connect_fast_peer(&address, hash, 5, None).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(500), next_peer_request(&mut fifth))
            .await
            .is_err(),
        "reassigned duplicates must still not authorize a third copy"
    );
    for request in reassigned {
        send_peer_block(&mut fourth, request, &payload).await;
    }
    for request in rescued {
        send_peer_block(&mut healthy, request, &payload).await;
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut canceled = Vec::new();
        while canceled.len() < held.len() {
            if let Message::Cancel(request) =
                Message::decode(&peer_frame(&mut primary).await, 1024 * 1024)
                    .unwrap()
                    .0
            {
                assert!(held.contains(&request));
                assert!(!canceled.contains(&request));
                canceled.push(request);
            }
        }
    })
    .await
    .expect("fulfilled duplicates must cancel all original requests");
    daemon.state(&id, "seeding").await;
    assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), payload);
    daemon.stop().await;
}

#[tokio::test]
async fn large_pieces_download_concurrently_despite_stalled_tail_block() {
    const PIECE_LEN: usize = 16 * 1024 * 1024;
    let pieces = [vec![0x5au8; PIECE_LEN], vec![0xa5u8; PIECE_LEN]];
    let mut metainfo = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{}e6:pieces40:",
        2 * PIECE_LEN,
        PIECE_LEN
    )
    .into_bytes();
    for piece in &pieces {
        metainfo.extend_from_slice(&sha1::Sha1::digest(piece));
    }
    metainfo.extend_from_slice(b"ee");
    let hash = *spill::engine::parse_owned(&metainfo)
        .unwrap()
        .info_hash()
        .v1()
        .unwrap()
        .as_bytes();

    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            write_queue_bytes: None,
            ..Default::default()
        },
    )
    .await;
    let id = daemon.add(&metainfo, None).await;
    daemon.state(&id, "downloading").await;
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();

    // First peer accepts a block of the initial 16 MiB piece and stalls without replying.
    let mut stalled = connect_fast_peer(&address, hash, 1, None).await;
    let stalled_req = tokio::time::timeout(Duration::from_secs(5), next_peer_request(&mut stalled))
        .await
        .expect("stalled peer must receive a request");
    let other_piece = 1 - stalled_req.index;

    // Healthy peer serves every requested block; it must start and verify the second
    // 16 MiB piece concurrently without waiting for the 30-second request timeout.
    let mut healthy = connect_fast_peer(&address, hash, 2, None).await;
    let mut saw_other_piece = false;
    let serve = tokio::spawn(async move {
        let mut buf = Vec::with_capacity(16384 + 13);
        while let Ok(len) = healthy.read_u32().await {
            let mut bytes = vec![0; 4 + len as usize];
            bytes[..4].copy_from_slice(&len.to_be_bytes());
            if healthy.read_exact(&mut bytes[4..]).await.is_err() {
                break;
            }
            if let Ok((Message::Request(req), _)) = Message::decode(&bytes, 1024 * 1024) {
                if req == stalled_req {
                    continue;
                }
                if req.index == other_piece {
                    saw_other_piece = true;
                }
                let start = req.begin as usize;
                let msg = Message::Piece {
                    index: req.index,
                    begin: req.begin,
                    block: &pieces[req.index as usize][start..start + req.length as usize],
                };
                buf.resize(msg.encoded_len(1024 * 1024).unwrap(), 0);
                msg.encode(&mut buf, 1024 * 1024).unwrap();
                if healthy.write_all(&buf).await.is_err() {
                    break;
                }
            }
        }
        saw_other_piece
    });

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            if row["verified_bytes"].as_u64().unwrap() == PIECE_LEN as u64 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("second 16 MiB piece must verify concurrently while first piece is stalled");

    daemon.stop().await;
    assert!(serve.await.unwrap());
}

#[tokio::test]
async fn endgame_prefers_productive_peer_over_silent_peer_at_lower_slot() {
    const PIECE_LEN: usize = 8 * 16384;
    let pieces = [
        vec![0x11u8; PIECE_LEN],
        vec![0x22u8; PIECE_LEN],
        vec![0x33u8; PIECE_LEN],
    ];
    let mut metainfo = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{}e6:pieces60:",
        3 * PIECE_LEN,
        PIECE_LEN
    )
    .into_bytes();
    for piece in &pieces {
        metainfo.extend_from_slice(&sha1::Sha1::digest(piece));
    }
    metainfo.extend_from_slice(b"ee");
    let hash = *spill::engine::parse_owned(&metainfo)
        .unwrap()
        .info_hash()
        .v1()
        .unwrap()
        .as_bytes();

    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon.add(&metainfo, None).await;
    daemon.state(&id, "downloading").await;
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();

    // Slot 0: silent peer acquires all 8 blocks of piece 0 and stalls.
    let mut stalled_owner = connect_fast_peer(&address, hash, 1, Some(0x80)).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        for _ in 0..8 {
            assert_eq!(next_peer_request(&mut stalled_owner).await.index, 0);
        }
    })
    .await
    .expect("stalled owner must acquire piece 0");

    // Slot 1: eligible silent peer offering piece 0 sits ahead of the healthy peer.
    let mut silent_bystander = connect_fast_peer(&address, hash, 2, Some(0x80)).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            if row["transfer"]["peers"].as_array().unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("silent bystander must join before healthy peer");

    // Slot 2: productive peer serves pieces 1 and 2 quickly (entering endgame while
    // momentarily at its 8-request window limit) and must still receive all piece 0
    // endgame duplicates ahead of slot 1's silent peer.
    let mut healthy = connect_fast_peer(&address, hash, 3, None).await;
    let mut piece0_rescued = 0usize;
    tokio::time::timeout(Duration::from_secs(6), async {
        while piece0_rescued < 8 {
            let req = next_peer_request(&mut healthy).await;
            if req.index == 0 {
                piece0_rescued += 1;
            }
            send_peer_block(&mut healthy, req, &pieces[req.index as usize]).await;
        }
    })
    .await
    .expect("productive peer must receive piece 0 endgame duplicates ahead of silent peer");

    daemon.state(&id, "seeding").await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(200),
            next_peer_request(&mut silent_bystander)
        )
        .await
        .is_err(),
        "silent bystander must not receive piece 0 duplicates while healthy peer is eligible"
    );
    let expected: Vec<u8> = pieces.into_iter().flatten().collect();
    assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), expected);
    daemon.stop().await;
}

#[tokio::test]
async fn endgame_grace_falls_back_when_busy_productive_peer_stalls() {
    const PIECE_LEN: usize = 8 * 16384;
    let pieces = [
        vec![0x44u8; PIECE_LEN],
        vec![0x55u8; PIECE_LEN],
        vec![0x66u8; PIECE_LEN],
    ];
    let mut metainfo = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{}e6:pieces60:",
        3 * PIECE_LEN,
        PIECE_LEN
    )
    .into_bytes();
    for piece in &pieces {
        metainfo.extend_from_slice(&sha1::Sha1::digest(piece));
    }
    metainfo.extend_from_slice(b"ee");
    let hash = *spill::engine::parse_owned(&metainfo)
        .unwrap()
        .info_hash()
        .v1()
        .unwrap()
        .as_bytes();

    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon.add(&metainfo, None).await;
    daemon.state(&id, "downloading").await;
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();

    // Slot 0: silent peer acquires all 8 blocks of piece 0 and stalls.
    let mut stalled_owner = connect_fast_peer(&address, hash, 1, Some(0x80)).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        for _ in 0..8 {
            assert_eq!(next_peer_request(&mut stalled_owner).await.index, 0);
        }
    })
    .await
    .expect("stalled owner must acquire piece 0");

    // Slot 1: unproven peer offering piece 0 sits idle ahead of slot 2.
    let mut unproven_backup = connect_fast_peer(&address, hash, 2, Some(0x80)).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let row = daemon.call(json!({"op":"get","id":id})).await;
            if row["transfer"]["peers"].as_array().unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("unproven backup must join before proven peer");

    // Slot 2: serves one whole piece (becoming proven), fills its 8-request window
    // on the third piece (triggering endgame), then stalls without answering.
    let mut proven_stalls = connect_fast_peer(&address, hash, 3, None).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut first_piece = None;
        let mut held_other = 0usize;
        while held_other < 8 {
            let req = next_peer_request(&mut proven_stalls).await;
            let first = *first_piece.get_or_insert(req.index);
            if req.index == first {
                send_peer_block(&mut proven_stalls, req, &pieces[req.index as usize]).await;
            } else {
                held_other += 1;
            }
        }
    })
    .await
    .expect("proven peer must serve one piece and fill window on the next");

    // Bounded grace must expire (~250 ms) and fall back to the unproven peer well
    // before the 30-second request timeout.
    tokio::time::timeout(Duration::from_secs(2), async {
        for _ in 0..8 {
            assert_eq!(next_peer_request(&mut unproven_backup).await.index, 0);
        }
    })
    .await
    .expect("grace must expire and fall back to unproven backup peer");

    daemon.stop().await;
}

#[tokio::test]
async fn skipped_block_on_productive_peer_is_rescued_before_endgame() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    async fn try_frame(peer: &mut tokio::net::tcp::OwnedReadHalf) -> Option<Vec<u8>> {
        let len = peer.read_u32().await.ok()? as usize;
        let mut bytes = vec![0; 4 + len];
        bytes[..4].copy_from_slice(&(len as u32).to_be_bytes());
        peer.read_exact(&mut bytes[4..]).await.ok()?;
        Some(bytes)
    }
    async fn send_block(
        writer: &mut tokio::net::tcp::OwnedWriteHalf,
        req: BlockRequest,
        piece: &[u8],
    ) -> bool {
        let start = req.begin as usize;
        let msg = Message::Piece {
            index: req.index,
            begin: req.begin,
            block: &piece[start..start + req.length as usize],
        };
        let mut bytes = vec![0; msg.encoded_len(1024 * 1024).unwrap()];
        msg.encode(&mut bytes, 1024 * 1024).unwrap();
        writer.write_all(&bytes).await.is_ok()
    }

    const PIECE_LEN: usize = 16 * 16384;
    const PIECE_COUNT: usize = 96;
    let pieces: Vec<Vec<u8>> = (0..PIECE_COUNT)
        .map(|i| vec![((i * 37 + 11) & 0xff) as u8; PIECE_LEN])
        .collect();
    let total_len = PIECE_COUNT * PIECE_LEN;
    let mut metainfo = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{}e6:pieces{}:",
        total_len,
        PIECE_LEN,
        PIECE_COUNT * 20
    )
    .into_bytes();
    for piece in &pieces {
        metainfo.extend_from_slice(&sha1::Sha1::digest(piece));
    }
    metainfo.extend_from_slice(b"ee");
    let hash = *spill::engine::parse_owned(&metainfo)
        .unwrap()
        .info_hash()
        .v1()
        .unwrap()
        .as_bytes();

    let root = Temp::new();
    let mut daemon = Daemon::start(
        &root.0,
        DaemonConfig {
            web_seeds: false,
            ..Default::default()
        },
    )
    .await;
    let id = daemon.add(&metainfo, None).await;
    daemon.state(&id, "downloading").await;
    let address = daemon.call(json!({"op":"health"})).await["listen"]
        .as_str()
        .unwrap()
        .to_owned();

    let cancelled = Arc::new(AtomicBool::new(false));
    let sent_after_cancel = Arc::new(AtomicUsize::new(0));
    let pieces = Arc::new(pieces);

    // Peer 1: skips its first block request, answers all subsequent requests steadily
    // on a separate sender task so Cancel is observed immediately without queue lag.
    let skipper = connect_fast_peer(&address, hash, 1, None).await;
    let (mut s_read, mut s_write) = skipper.into_split();
    let (s_tx, mut s_rx) = tokio::sync::mpsc::unbounded_channel::<BlockRequest>();
    let s_pieces = pieces.clone();
    let s_cancelled = cancelled.clone();
    let s_after = sent_after_cancel.clone();
    let s_send = tokio::spawn(async move {
        while let Some(req) = s_rx.recv().await {
            if !s_cancelled.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            if !send_block(&mut s_write, req, &s_pieces[req.index as usize]).await {
                break;
            }
            if s_cancelled.load(Ordering::Relaxed) {
                s_after.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    let s_cancelled_r = cancelled.clone();
    let s_recv = tokio::spawn(async move {
        let mut dropped = None;
        while let Some(bytes) = try_frame(&mut s_read).await {
            match Message::decode(&bytes, 1024 * 1024).unwrap().0 {
                Message::Request(req) => {
                    if dropped.is_none() {
                        dropped = Some(req);
                        continue;
                    }
                    let _ = s_tx.send(req);
                }
                Message::Cancel(req) if Some(req) == dropped => {
                    s_cancelled_r.store(true, Ordering::Relaxed);
                }
                _ => {}
            }
        }
        dropped
    });

    // Peer 2: serves steadily with a normal request pipeline and rescues Peer 1's
    // skipped block once it becomes overdue.
    let rescuer = connect_fast_peer(&address, hash, 2, None).await;
    let (mut r_read, mut r_write) = rescuer.into_split();
    let (r_tx, mut r_rx) = tokio::sync::mpsc::unbounded_channel::<BlockRequest>();
    let r_pieces = pieces.clone();
    let r_cancelled = cancelled.clone();
    let r_send = tokio::spawn(async move {
        while let Some(req) = r_rx.recv().await {
            if !r_cancelled.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            if !send_block(&mut r_write, req, &r_pieces[req.index as usize]).await {
                break;
            }
        }
    });
    let r_recv = tokio::spawn(async move {
        while let Some(bytes) = try_frame(&mut r_read).await {
            if let Message::Request(req) = Message::decode(&bytes, 1024 * 1024).unwrap().0 {
                let _ = r_tx.send(req);
            }
        }
    });

    // Wait for Cancel on the skipped block well before the 30-second timeout and confirm
    // the torrent is still mid-download (strictly before global endgame).
    tokio::time::timeout(Duration::from_secs(12), async {
        while !cancelled.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("skipped block must be rescued and cancelled well before 30-second timeout");
    let mid = daemon.call(json!({"op":"get","id":id})).await;
    assert!(
        mid["verified_bytes"].as_u64().unwrap() < (total_len - 8 * PIECE_LEN) as u64,
        "skipped block must be rescued before global endgame: {mid}"
    );

    daemon.state(&id, "seeding").await;
    daemon.stop().await;
    let _ = tokio::join!(s_send, r_send, r_recv);
    let dropped = s_recv.await.unwrap();
    assert!(
        dropped.is_some(),
        "skipper must have received an initial block"
    );
    assert!(
        sent_after_cancel.load(Ordering::Relaxed) >= 10,
        "skipper must remain connected and continue contributing after cancel (sent_after_cancel={})",
        sent_after_cancel.load(Ordering::Relaxed)
    );
    let expected: Vec<u8> = pieces.iter().flatten().copied().collect();
    assert_eq!(std::fs::read(root.0.join("downloads/x")).unwrap(), expected);
}
