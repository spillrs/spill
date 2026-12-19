//! Bounded, cancellable verification of existing payloads for read-only adoption.
use super::*;
use std::os::unix::fs::FileExt;

pub(super) fn verify_content_cancellable(
    meta: &OwnedMetainfo,
    root: &File,
    paths: &PayloadPaths,
    files: &[Option<file::Payload>],
    lease: bool,
    canceled: &dyn Fn() -> bool,
) -> io::Result<()> {
    use crate::protocol::metainfo::hash::PieceHasher;
    let mut bytes = vec![0; 64 * 1024];
    for piece in 0..meta.layout().piece_count() {
        check_canceled(canceled)?;
        let range = meta.layout().piece_range(piece).expect("piece range");
        let mut hash = PieceHasher::new(meta, piece);
        for segment in meta.layout().segments(range).expect("piece range") {
            let cur = segment.file_index;
            let opened;
            let file = match &files[cur] {
                Some(file::Payload::Seed(file, _)) => Some(file),
                Some(file::Payload::Reopen { identity, .. }) => {
                    opened = paths.open_seed_file(root, cur)?;
                    if lease {
                        lock_shared(&opened)?;
                    }
                    identity.lock().unwrap().check(&opened)?;
                    Some(&opened)
                }
                Some(file::Payload::Pinned(_) | file::Payload::Empty(_)) => {
                    unreachable!("read-only verification")
                }
                None => None,
            };
            let mut remaining = segment.length;
            while remaining != 0 {
                check_canceled(canceled)?;
                let count = remaining.min(bytes.len() as u64) as usize;
                let chunk = &mut bytes[..count];
                if let Some(file) = file {
                    file.read_exact_at(chunk, segment.file_offset + segment.length - remaining)?;
                } else {
                    chunk.fill(0);
                }
                hash.update(chunk);
                remaining -= count as u64;
            }
            if let Some(file::Payload::Reopen { identity, .. }) = &files[cur] {
                identity.lock().unwrap().check(file.expect("opened seed"))?;
            }
        }
        check_canceled(canceled)?;
        if !hash
            .finish()
            .map_err(crate::engine::profile::AdmissionError::Metainfo)?
            .0
        {
            return Err(invalid(
                "existing payload contents do not match this torrent; choose another output directory",
            ));
        }
    }
    Ok(())
}

pub(super) fn check_canceled(canceled: &dyn Fn() -> bool) -> io::Result<()> {
    if canceled() {
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "payload verification stopped",
        ))
    } else {
        Ok(())
    }
}
