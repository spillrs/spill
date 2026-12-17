//! cargo run --no-default-features --example select_files -- FILE.torrent [DIRECTORY INDEX...]
use spill::{
    engine::{
        Destination, DhtOptions, FilePriority, FileSelection, NetworkOptions, RunPolicy, Session,
        TorrentOptions, TorrentSource, parse_owned,
    },
    protocol::metainfo::FileKind,
};
use std::{collections::BTreeSet, error::Error, path::PathBuf};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [file, rest @ ..] = args.as_slice() else {
        return Err("usage: select_files FILE.torrent [DIRECTORY INDEX...]".into());
    };
    let meta = parse_owned(&tokio::fs::read(file).await?)?;
    let layout = meta.layout();
    let files = layout.files();
    if rest.is_empty() {
        for (index, file) in files.iter().enumerate() {
            if file.kind() != FileKind::Padding {
                let path = file
                    .path()
                    .iter()
                    .map(|part| String::from_utf8_lossy(part))
                    .collect::<Vec<_>>()
                    .join("/");
                println!("{index}\t{} bytes\t{path:?}", file.length());
            }
        }
        return Ok(());
    }
    let [directory, first, rest @ ..] = rest else {
        return Err("supply at least one file index after the destination".into());
    };
    let mut wanted = BTreeSet::new();
    for index in std::iter::once(first).chain(rest) {
        let index = index
            .to_str()
            .ok_or("expected a numeric file index")?
            .parse::<usize>()?;
        if !files
            .get(index)
            .is_some_and(|file| file.kind() != FileKind::Padding)
        {
            return Err(format!("{index} is not a downloadable file index").into());
        }
        wanted.insert(index);
    }
    let selection = FileSelection::from_fn(layout, |index, _| {
        if wanted.contains(&index) {
            FilePriority::Normal
        } else {
            FilePriority::Skip
        }
    });
    let mut options = TorrentOptions::new(
        TorrentSource::Metainfo(meta),
        Destination::Create(PathBuf::from(directory)),
    );
    options.settings.file_priorities = selection.file_priorities().to_vec();
    options.run = RunPolicy::UntilComplete;
    tokio::fs::create_dir_all(directory).await?;

    let network = NetworkOptions {
        dht: Some(DhtOptions::default()),
        ..Default::default()
    };
    let session = Session::bind(network, Default::default()).await?;
    let result = async { session.admit(options)?.outcome().await.require_complete() }.await;
    let shutdown = session.shutdown().await;
    result.and(shutdown)?;
    Ok(())
}
