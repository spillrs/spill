//! cargo run --no-default-features --example verify_payload -- FILE.torrent DIRECTORY
use spill::engine::{parse_owned, provisioning};
use std::{io, path::Path};

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [file, directory] = args.as_slice() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: verify_payload FILE.torrent DIRECTORY",
        ));
    };
    let meta = parse_owned(&std::fs::read(file)?)?;
    provisioning::verify(Path::new(directory), &meta)?;
    println!("Verified {}", meta.info_hash());
    Ok(())
}
