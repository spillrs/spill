//! cargo run --no-default-features --example create_and_seed -- PAYLOAD OUTPUT.torrent
use spill::{
    engine::{
        Destination, DhtOptions, NetworkOptions, Session, TorrentOptions, TorrentSource,
        create::{self, Format, Options},
    },
    protocol::identity::TorrentIdentity,
};
use std::{error::Error, fs::File, io::Write, path::PathBuf};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [payload, output] = args.as_slice() else {
        return Err("usage: create_and_seed PAYLOAD OUTPUT.torrent".into());
    };
    let payload = PathBuf::from(payload).canonicalize()?;
    let root = payload
        .parent()
        .ok_or("payload needs a parent directory")?
        .to_owned();
    let torrent = tokio::task::spawn_blocking(move || {
        create::create(
            &payload,
            &Options {
                format: Format::Hybrid,
                ..Default::default()
            },
            &mut |_, _| Ok(()),
        )
    })
    .await??;
    let source = TorrentSource::from_metainfo_bytes(&torrent.metainfo)?;
    let TorrentIdentity::Hybrid(v1, v2) = torrent.info_hash else {
        unreachable!("creation requested hybrid metainfo");
    };
    File::create_new(output)?.write_all(&torrent.metainfo)?;

    let network = NetworkOptions {
        dht: Some(DhtOptions::default()),
        ..Default::default()
    };
    let session = Session::bind(network, Default::default()).await?;
    let result = async {
        let handle = session.admit(TorrentOptions::new(source, Destination::Adopt(root)))?;
        tokio::select! {
            result = async {
                handle.wait_complete().await?;
                println!("magnet:?xt=urn:btih:{v1}&xt=urn:btmh:1220{v2}");
                eprintln!("Seeding on port {}. Press Ctrl-C to stop.", session.local_addr().port());
                handle.join().await
            } => result,
            signal = tokio::signal::ctrl_c() => signal,
        }
    }
    .await;
    let shutdown = session.shutdown().await;
    result.and(shutdown)?;
    Ok(())
}
