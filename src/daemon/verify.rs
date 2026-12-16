//! Offline verification delegates payload handling to the engine.
use spill::engine::{parse_owned, profile::MAX_META, provisioning};
use std::{
    io::{self, Read},
    path::PathBuf,
};

#[derive(clap::Args)]
pub struct Arguments {
    /// Local .torrent file describing the payload.
    torrent: PathBuf,
    /// Parent download directory, containing NAME or NAME/ as in spill add.
    #[arg(long, alias = "output")]
    path: PathBuf,
}

pub fn run(args: &Arguments, json: bool, color: clap::ColorChoice) -> io::Result<()> {
    let mut bytes = Vec::new();
    std::fs::File::open(&args.torrent)?
        .take(MAX_META as u64 + 1)
        .read_to_end(&mut bytes)?;
    let meta = parse_owned(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    provisioning::verify(&args.path, &meta).map_err(io::Error::other)?;
    if json {
        println!(
            "{}",
            serde_json::json!({
                "info_hash": meta.info_hash().to_string(),
                "verified": true,
            })
        );
    } else {
        let paint = crate::cli::Paint::stdout(color);
        println!(
            "{} {}",
            paint.bold_green("Verified"),
            paint.cyan(meta.info_hash())
        );
    }
    Ok(())
}
