use crate::v2_peer as raw;
use sha1::{Digest, Sha1};
use spill::engine::{
    parse_owned,
    session::{Limits, NetworkOptions, Session},
    settings::TorrentSettings,
    storage::{
        object::{Credentials, GuardMode, ObjectStorage},
        remote::{RemoteDestination, RemoteHeader, RemotePersistence, RemotePiece},
    },
    torrent::{Destination, TorrentOptions, TorrentSource},
};
use std::{
    collections::BTreeMap,
    env, fs,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpStream;

type Snapshot = Arc<Mutex<(Option<RemoteHeader>, BTreeMap<u32, RemotePiece>)>>;

#[tokio::test]
#[ignore = "requires pinned loopback AWS Emulator; run tests/interop/s3_emulator.py"]
async fn download_seed_and_restore_v1() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let get = |name| env::var(name).unwrap();
        let endpoint: url::Url = get("AWS_ENDPOINT_URL").parse().unwrap();
        assert_eq!(endpoint.host_str(), Some("127.0.0.1"));
        let storage = ObjectStorage::new(
            endpoint,
            "us-east-1".into(),
            get("SPILL_TEST_S3_BUCKET"),
            true,
            Credentials::new(get("AWS_ACCESS_KEY_ID"), get("AWS_SECRET_ACCESS_KEY"), None),
            Some(fs::read(get("AWS_CA_BUNDLE")).unwrap()),
            match get("SPILL_TEST_S3_GUARD").as_str() {
                "etag" => GuardMode::StableEtag,
                "version" => GuardMode::Version,
                _ => unreachable!(),
            },
        )
        .unwrap()
        .with_assembly_bytes(12)
        .unwrap();
        // Piece A has data, interior padding, more data, and trailing padding.
        let mut bytes = b"d4:infod5:filesld6:lengthi2e4:pathl1:aeed4:attr1:p6:lengthi1e4:pathl1:peed6:lengthi1e4:pathl1:beed4:attr1:p6:lengthi2e4:pathl1:qeed6:lengthi12e4:pathl1:ceee4:name6:bundle12:piece lengthi6e6:pieces60:".to_vec();
        bytes.extend_from_slice(&Sha1::digest(b"ab\0c\0\0"));
        bytes.extend_from_slice(&Sha1::digest(b"defghi"));
        bytes.extend_from_slice(&Sha1::digest(b"jklmno"));
        bytes.extend_from_slice(b"ee");
        let meta = parse_owned(&bytes).unwrap();
        let key = meta.info_hash().wire_key();
        let snapshot = Arc::new(Mutex::new((None::<RemoteHeader>, BTreeMap::<u32, RemotePiece>::new())));
        let options = |meta: &spill::protocol::metainfo::OwnedMetainfo, snapshot: &Snapshot| {
            let (commit, load, lookup) = (snapshot.clone(), snapshot.clone(), snapshot.clone());
            let mut options = TorrentOptions::new(TorrentSource::Metainfo(meta.clone()), Destination::Remote(RemoteDestination {
                storage: storage.clone(), prefix: get("SPILL_TEST_S3_GUARD"), completed_announces: Vec::new(),
                persistence: RemotePersistence {
                    commit: Some(Arc::new(move |header, records, _retain_roots| {
                        let mut snapshot = commit.lock().unwrap();
                        snapshot.0 = Some(header);
                        snapshot.1.extend(records);
                        Ok(())
                    })),
                    load: Some(Arc::new(move || Ok(load.lock().unwrap().0.clone()))),
                    piece: Some(Arc::new(move |piece| Ok(lookup.lock().unwrap().1.get(&piece).cloned()))),
                },
            }));
            options.settings = TorrentSettings { trackers: false, dht: false, pex: false, web_seeds: false, ..Default::default() };
            options
        };
        let network = || NetworkOptions { listen: "127.0.0.1:0".parse().unwrap(), allow_local_network: true, ..Default::default() };
        let admitting = Session::bind(network(), Limits::default()).await.unwrap();
        let handle = admitting.admit(options(&meta, &snapshot)).unwrap();
        let mut source = TcpStream::connect(admitting.local_addr()).await.unwrap();
        raw::initiate(&mut source, key, 12, false).await;
        raw::send(&mut source, 5, &[0x80]).await;
        raw::send(&mut source, 1, &[]).await;
        loop {
            let frame = raw::frame(&mut source).await.unwrap();
            if frame.first() == Some(&6) {
                let index = u32::from_be_bytes(frame[1..5].try_into().unwrap());
                assert_eq!(index, 0);
                let offset = u32::from_be_bytes(frame[5..9].try_into().unwrap()) as usize;
                let length = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
                raw::send(&mut source, 7, &[&frame[1..9], &b"ab\0c\0\0"[offset..offset+length]].concat()).await;
            } else if frame.first() == Some(&4) {
                assert_eq!(&frame[1..], &0u32.to_be_bytes());
                break;
            }
        }
        read_a(admitting.local_addr(), key).await;
        assert_eq!(handle.snapshot().progress.verified_pieces, 1);
        drop(source);
        handle.stop().await.unwrap();
        admitting.shutdown().await.unwrap();
        {
            let snapshot = snapshot.lock().unwrap();
            assert_eq!(snapshot.0.as_ref().unwrap().verified, [0x80]);
            assert_eq!(snapshot.1.len(), 1);
        }
        let restarted = Session::bind(network(), Limits::default()).await.unwrap();
        let restored = restarted.admit(options(&meta, &snapshot)).unwrap();
        read_a(restarted.local_addr(), key).await;
        assert_eq!(restored.snapshot().progress.verified_pieces, 1);
        let mut source = TcpStream::connect(restarted.local_addr()).await.unwrap();
        raw::initiate(&mut source, key, 12, false).await;
        raw::send(&mut source, 5, &[0x40]).await;
        raw::send(&mut source, 1, &[]).await;
        let request = raw::next(&mut source, 6).await;
        assert_eq!(request[1..], raw::request(1, 0, 6));
        raw::send(&mut source, 7, &[&request[1..9], b"defghi"].concat()).await;
        let gate = std::path::PathBuf::from(get("SPILL_TEST_S3_GATE"));
        while !gate.join("held").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // A fresh peer sees only A and can read it even though S3 has accepted B.
        read_a(restarted.local_addr(), key).await;
        assert_eq!(restored.snapshot().progress.verified_pieces, 1);

        // A different session using the same client cannot allocate another piece yet.
        let other_session = Session::bind(network(), Limits::default()).await.unwrap();
        let other_meta = parse_owned(&crate::payload::seed_metainfo("other", b"xyz", None)).unwrap();
        let other = other_session.admit(options(&other_meta, &Default::default())).unwrap();
        let mut peer = TcpStream::connect(other_session.local_addr()).await.unwrap();
        raw::initiate(&mut peer, other_meta.info_hash().wire_key(), 16, false).await;
        raw::send(&mut peer, 5, &[0x80]).await;
        raw::send(&mut peer, 1, &[]).await;
        let request = {
            let request = raw::next(&mut peer, 6);
            tokio::pin!(request);
            assert!(tokio::time::timeout(Duration::from_millis(200), &mut request).await.is_err());
            // The incumbent has more work ready before the held PUT frees the budget.
            raw::send(&mut source, 4, &2u32.to_be_bytes()).await;
            fs::write(gate.join("release"), []).unwrap();
            assert_eq!(raw::next(&mut source, 4).await, [4, 0, 0, 0, 1]);
            request.await
        };
        assert_eq!(request[1..], raw::request(0, 0, 3));
        raw::send(&mut peer, 7, &[&request[1..9], b"xyz"].concat()).await;
        other.wait_complete().await.unwrap();
        other_session.shutdown().await.unwrap();
        let request = raw::next(&mut source, 6).await;
        assert_eq!(request[1..], raw::request(2, 0, 6));
        raw::send(&mut source, 7, &[&request[1..9], b"jklmno"].concat()).await;
        restored.wait_complete().await.unwrap();
        {
            let snapshot = snapshot.lock().unwrap();
            assert_eq!(snapshot.0.as_ref().unwrap().verified, [0xe0]);
            assert_eq!(snapshot.1.len(), 3);
        }
        restarted.shutdown().await.unwrap();
    }).await.unwrap();
}

async fn read_a(address: std::net::SocketAddr, key: [u8; 20]) {
    let mut peer = TcpStream::connect(address).await.unwrap();
    raw::initiate(&mut peer, key, 13, false).await;
    assert_eq!(raw::next(&mut peer, 5).await, [5, 0x80]);
    raw::send(&mut peer, 2, &[]).await;
    raw::next(&mut peer, 1).await;
    raw::send(&mut peer, 6, &raw::request(0, 0, 6)).await;
    let frame = raw::next(&mut peer, 7).await;
    assert_eq!(&frame[1..9], &[0; 8]);
    assert_eq!(&frame[9..], b"ab\0c\0\0");
}
