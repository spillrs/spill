use rusqlite::{Connection, OpenFlags};
use std::{
    fs, io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
};

fn absolute(path: &Path) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "catalog paths must be absolute",
        ));
    }
    Ok(())
}

fn source(path: &Path) -> io::Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    db.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(io::Error::other)?;
    Ok(db)
}

fn snapshot(db: &Connection, path: &Path) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "expected a catalog file path")
    })?;
    let mut random = [0; 8];
    getrandom::fill(&mut random).map_err(io::Error::other)?;
    let stage = parent.join(format!(
        ".spill-snapshot-{:016x}",
        u64::from_ne_bytes(random)
    ));
    fs::DirBuilder::new().mode(0o700).create(&stage)?;
    let temporary = stage.join("catalog.sqlite");
    let result = (|| {
        let name = temporary.to_str().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "catalog directory must be UTF-8",
            )
        })?;
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        db.execute("VACUUM INTO ?1", [name])
            .map_err(io::Error::other)?;
        // Publish only a finished snapshot and never replace an existing file.
        fs::hard_link(temporary, path)
    })();
    let cleanup = fs::remove_dir_all(stage);
    result.and(cleanup)
}

pub(crate) fn export(catalog: &Path, target: &Path) -> io::Result<()> {
    absolute(target)?;
    snapshot(&source(catalog)?, target)
}

pub(crate) fn restore(input: &Path, directory: &Path) -> io::Result<()> {
    absolute(input)?;
    absolute(directory)?;
    let db = source(input)?;
    let version: usize = db
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(io::Error::other)?;
    let check: String = db
        .query_row("PRAGMA quick_check", [], |row| row.get(0))
        .map_err(io::Error::other)?;
    if !(1..=super::MIGRATIONS.len()).contains(&version) || check != "ok" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid or unsupported catalog snapshot",
        ));
    }
    db.prepare("SELECT id,metainfo,intent FROM torrents LIMIT 0")
        .map_err(io::Error::other)?;
    if version >= 3 {
        db.prepare("SELECT torrent_id,binding,verified FROM remote_checkpoint LIMIT 0")
            .map_err(io::Error::other)?;
        db.prepare("SELECT torrent_id,piece_index,guard FROM remote_piece LIMIT 0")
            .map_err(io::Error::other)?;
    }
    if version >= 4 {
        db.prepare("SELECT temporary_root FROM remote_piece LIMIT 0")
            .map_err(io::Error::other)?;
    }
    if version >= 6 {
        db.prepare(
            "SELECT target,pubkey,salt,current_torrent_id,current_torrent_owned FROM subscriptions LIMIT 0",
        )
        .map_err(io::Error::other)?;
        db.prepare(
            "SELECT torrent_id,subscription_target,replacement_torrent_id,action FROM subscription_retirements LIMIT 0",
        )
        .map_err(io::Error::other)?;
    }
    if version >= 7 {
        db.prepare("SELECT target,pubkey,salt,seq,state FROM publications LIMIT 0")
            .map_err(io::Error::other)?;
        db.prepare("SELECT target,pubkey,salt,last_seq FROM publication_seq_history LIMIT 0")
            .map_err(io::Error::other)?;
    }
    match fs::DirBuilder::new().mode(0o700).create(directory) {
        Ok(()) => (),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
        Err(error) => return Err(error),
    }
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(directory.join("daemon.lock"))?;
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive)?;
    for entry in fs::read_dir(directory)? {
        if entry?.file_name() != "daemon.lock" {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "restore state directory must be empty",
            ));
        }
    }
    snapshot(&db, &directory.join("catalog.sqlite"))
}
