//! cargo run --no-default-features --example resolve_mutable -- 'magnet:?xs=urn:btpk:...'
use spill::{
    engine::{DhtOptions, NetworkOptions, Session},
    protocol::magnet::{Bep46Payload, MutableMagnet},
};
use std::{error::Error, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [uri] = args.as_slice() else {
        return Err("usage: resolve_mutable MUTABLE_MAGNET".into());
    };
    let magnet = MutableMagnet::parse(
        uri.to_str().ok_or("magnet must be UTF-8")?,
        Default::default(),
    )?;
    let network = NetworkOptions {
        dht: Some(DhtOptions::default()),
        ..Default::default()
    };
    let session = Session::bind(network, Default::default()).await?;
    let result = async {
        let item = tokio::time::timeout(
            Duration::from_secs(45),
            session.dht_get_mutable(*magnet.public_key(), magnet.salt(), None),
        )
        .await??
        .ok_or("no signed item found for this feed")?;
        let payload = Bep46Payload::decode(item.value())?;
        Ok::<_, Box<dyn Error>>(magnet.resolve_uri(&payload))
    }
    .await;
    let shutdown = session.shutdown().await;
    let uri = result?;
    shutdown?;
    println!("{uri}");
    Ok(())
}
