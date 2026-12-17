//! cargo run --no-default-features --example inspect_magnet -- 'magnet:?xt=...'
use spill::{
    engine::{DhtOptions, NetworkOptions, Session},
    protocol::{magnet::Magnet, metainfo::FileKind},
};
use std::{error::Error, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [uri] = args.as_slice() else {
        return Err("usage: inspect_magnet MAGNET".into());
    };
    let magnet = Magnet::parse(
        uri.to_str().ok_or("magnet must be UTF-8")?,
        Default::default(),
    )?;
    let network = NetworkOptions {
        dht: Some(DhtOptions::default()),
        ..Default::default()
    };
    let session = Session::bind(network, Default::default()).await?;
    let result = async {
        let handle = session.inspect(magnet, Default::default(), Default::default())?;
        tokio::time::timeout(Duration::from_secs(60), handle.wait_metadata()).await?
    }
    .await;
    let shutdown = session.shutdown().await;
    let meta = result?;
    shutdown?;

    println!("Name: {:?}", String::from_utf8_lossy(meta.name()));
    let identity = meta.info_hash();
    if let Some(hash) = identity.v1() {
        println!("v1: {hash}");
    }
    if let Some(hash) = identity.v2() {
        println!("v2: {hash}");
    }
    for (index, file) in meta.layout().files().iter().enumerate() {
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
    Ok(())
}
