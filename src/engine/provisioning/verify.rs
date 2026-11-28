//! Bounded, cancellable verification of existing payloads for read-only adoption.
use super::*;
use std::io::{Read, Seek, SeekFrom};

pub(super) fn verify_content_cancellable(
    meta: &OwnedMetainfo,
    files: &mut [Option<File>],
    canceled: &dyn Fn() -> bool,
) -> io::Result<()> {
    use crate::protocol::metainfo::hash::PieceHasher;
    let mut bytes = vec![0; 64 * 1024];
    let entries = meta.layout().files();
    let mut file_idx = 0usize;
    let mut file_offset = 0u64;
    for piece in 0..meta.layout().piece_count() {
        check_canceled(canceled)?;
        let range = meta.layout().piece_range(piece).expect("piece range");
        let mut hash = PieceHasher::new(meta, piece);
        while file_idx < entries.len() && file_offset + entries[file_idx].length() <= range.start {
            file_offset += entries[file_idx].length();
            file_idx += 1;
        }
        let mut cur = file_idx;
        let mut offset = file_offset;
        while cur < entries.len() && offset < range.end {
            let entry = &entries[cur];
            let a = range.start.max(offset);
            let b = range.end.min(offset + entry.length());
            if a < b {
                if let Some(file) = files[cur].as_mut() {
                    file.seek(SeekFrom::Start(a - offset))?;
                }
                let mut remaining = b - a;
                while remaining != 0 {
                    check_canceled(canceled)?;
                    let count = remaining.min(bytes.len() as u64) as usize;
                    let chunk = &mut bytes[..count];
                    if let Some(file) = files[cur].as_mut() {
                        file.read_exact(chunk)?;
                    } else {
                        chunk.fill(0);
                    }
                    hash.update(chunk);
                    remaining -= count as u64;
                }
            }
            offset += entry.length();
            cur += 1;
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
