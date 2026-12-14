use crate::payload::{Temp, seed_metainfo};
use spill::engine::{
    create, parse_owned, provisioning,
    session::{Limits, Session},
    torrent::{Destination, RunPolicy, TorrentOptions, TorrentSource},
};
use std::{fs, process::Command};

#[tokio::test]
async fn writable_recovery_reconciles_only_matching_hard_links_and_cleans_up() {
    let source = Temp::new();
    let tree = source.0.join("tree");
    fs::create_dir(&tree).unwrap();
    fs::write(tree.join("data"), b"content").unwrap();
    let created = create::create(&tree, &create::Options::default(), &mut |_, _| Ok(())).unwrap();
    let meta = parse_owned(&created.metainfo).unwrap();
    let root = Temp::new();
    fs::write(root.0.join("unrelated"), b"keep").unwrap();
    let session = Session::offline(Limits::default());
    let admit = |destination| {
        let mut options = TorrentOptions::new(TorrentSource::Metainfo(meta.clone()), destination);
        options.run = RunPolicy::Recheck;
        session.admit(options).unwrap()
    };
    let handle = admit(Destination::Create(root.0.clone()));
    assert!(handle.outcome().await.recheck_finished);
    let saved = handle.recovery().unwrap();
    let final_path = root.0.join("tree/data");
    let partial = root.0.join("tree/data.part");
    fs::write(&partial, b"content").unwrap();
    fs::write(&final_path, b"content").unwrap();
    let recover = || Destination::Recover {
        root: fs::canonicalize(&root.0).unwrap(),
        state: saved.clone(),
    };
    let conflict = admit(recover()).outcome().await;
    assert!(
        conflict
            .error
            .as_ref()
            .unwrap()
            .to_string()
            .contains("different files")
    );
    assert!(provisioning::remove(&root.0, &saved.binding).is_err());
    assert_eq!(fs::read(&partial).unwrap(), b"content");
    assert_eq!(fs::read(&final_path).unwrap(), b"content");
    fs::remove_file(&final_path).unwrap();
    fs::hard_link(&partial, &final_path).unwrap();
    assert!(
        admit(Destination::Create(root.0.clone()))
            .outcome()
            .await
            .error
            .is_some()
    );
    assert!(partial.exists());
    assert!(admit(recover()).outcome().await.full_complete);
    assert!(!partial.exists());
    provisioning::verify(&root.0, &meta).unwrap();
    fs::hard_link(&final_path, &partial).unwrap();
    provisioning::remove(&root.0, &saved.binding).unwrap();
    assert!(!root.0.join("tree").exists());
    assert_eq!(fs::read(root.0.join("unrelated")).unwrap(), b"keep");

    let outside = Temp::new();
    fs::write(outside.0.join("data"), b"content").unwrap();
    let junction = root.0.join("tree");
    let result = Command::new("cmd.exe")
        .args(["/d", "/c", "mklink", "/J"])
        .arg(&junction)
        .arg(&outside.0)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(admit(recover()).outcome().await.error.is_some());
    assert!(provisioning::verify(&root.0, &meta).is_err());
    assert!(provisioning::remove(&root.0, &saved.binding).is_err());
    assert_eq!(fs::read(outside.0.join("data")).unwrap(), b"content");
    assert!(!outside.0.join("data.part").exists());
    fs::remove_dir(junction).unwrap();
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_windows_destinations_fail_before_reserving_paths() {
    for name in ["CON.txt", "lpt².bin", "trailing.", "bad*name"] {
        let meta = parse_owned(&seed_metainfo(name, b"x", None)).unwrap();
        assert!(
            provisioning::planned_paths(&meta)
                .unwrap_err()
                .to_string()
                .contains(name)
        );
    }
    let pair = |names: [&str; 2]| {
        let mut bytes = b"d4:infod5:filesl".to_vec();
        for name in names {
            bytes.extend_from_slice(
                format!("d6:lengthi1e4:pathl{}:{name}ee", name.len()).as_bytes(),
            );
        }
        bytes.extend_from_slice(
            b"e4:name4:tree12:piece lengthi32768e6:pieces20:00000000000000000000ee",
        );
        parse_owned(&bytes).unwrap()
    };
    for names in [["Ö.txt", "ö.TXT"], ["base", "BASE.PART"]] {
        assert!(
            provisioning::planned_paths(&pair(names))
                .unwrap_err()
                .to_string()
                .contains("aliases")
        );
    }

    let root = Temp::new();
    let destination = root.0.join("a".repeat(50));
    fs::create_dir(&destination).unwrap();
    let large = [
        b"d4:infod6:lengthi1073741825e4:name5:large12:piece lengthi268435456e6:pieces100:"
            .as_slice(),
        &[0; 100],
        b"ee",
    ]
    .concat();
    let session = Session::offline(Limits::default());
    for (meta, message) in [
        (parse_owned(&large).unwrap(), "1 GiB"),
        (
            parse_owned(&seed_metainfo(&"x".repeat(220), b"x", None)).unwrap(),
            "Win32 path limit",
        ),
    ] {
        let mut options = TorrentOptions::new(
            TorrentSource::Metainfo(meta),
            Destination::Create(destination.clone()),
        );
        options.run = RunPolicy::Recheck;
        let handle = session.admit(options).unwrap();
        assert!(
            handle
                .outcome()
                .await
                .error
                .as_ref()
                .unwrap()
                .to_string()
                .contains(message)
        );
        assert!(handle.recovery().is_none());
        assert!(fs::read_dir(&destination).unwrap().next().is_none());
    }
    let resolved = fs::canonicalize(&destination).unwrap();
    let resolved = resolved.to_str().unwrap().strip_prefix(r"\\?\").unwrap();
    let name = "x".repeat(258 - resolved.encode_utf16().count());
    fs::write(destination.join(&name), b"x").unwrap();
    let meta = parse_owned(&seed_metainfo(&name, b"x", None)).unwrap();
    provisioning::verify(&destination, &meta).unwrap();
    let mut options = TorrentOptions::new(
        TorrentSource::Metainfo(meta),
        Destination::Adopt(destination),
    );
    options.run = RunPolicy::Recheck;
    assert!(
        session
            .admit(options)
            .unwrap()
            .outcome()
            .await
            .full_complete
    );
    session.shutdown().await.unwrap();
}
