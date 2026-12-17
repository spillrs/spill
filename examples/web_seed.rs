//! cargo run --no-default-features --example web_seed -- FILE MIRROR_URL OUTPUT.torrent DIRECTORY
use spill::engine::{
    Destination, RunPolicy, Session, TorrentOptions, TorrentSource,
    create::{self, Format, Options},
};
use std::{error::Error, fs::File, io, io::Write, path::PathBuf, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [file, mirror, output, directory] = args.as_slice() else {
        return Err("usage: web_seed FILE MIRROR_URL OUTPUT.torrent DIRECTORY".into());
    };
    let file = PathBuf::from(file);
    let mirror = mirror
        .to_str()
        .ok_or("mirror URL must be UTF-8")?
        .to_owned();
    let torrent = tokio::task::spawn_blocking(move || {
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a single source file",
            ));
        }
        create::create(
            &file,
            &Options {
                format: Format::Hybrid,
                web_seeds: vec![mirror],
                ..Default::default()
            },
            &mut |_, _| Ok(()),
        )
    })
    .await??;
    File::create_new(output)?.write_all(&torrent.metainfo)?;
    let source = TorrentSource::from_metainfo_bytes(&torrent.metainfo)?;
    let mut options = TorrentOptions::new(source, Destination::Create(PathBuf::from(directory)));
    options.run = RunPolicy::UntilComplete;
    options.no_progress_timeout = Some(Duration::from_secs(30));
    tokio::fs::create_dir_all(directory).await?;

    // Leave DHT off so the demo doesn't depend on finding peers.
    let session = Session::bind(Default::default(), Default::default()).await?;
    let result = async { session.admit(options)?.outcome().await.require_complete() }.await;
    let shutdown = session.shutdown().await;
    result.and(shutdown)?;
    println!("Verified mirror download: {}", torrent.info_hash);
    Ok(())
}
