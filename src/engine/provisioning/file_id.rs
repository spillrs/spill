use std::{fs::File, io};

#[cfg(unix)]
use std::{fs::Metadata, os::unix::fs::MetadataExt};

#[cfg(unix)]
pub(in crate::engine) fn metadata_id(meta: &Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

pub(in crate::engine) fn file_id(file: &File) -> io::Result<(u64, u64)> {
    #[cfg(unix)]
    return Ok(metadata_id(&file.metadata()?));
    #[cfg(windows)]
    {
        let info = winapi_util::file::information(file)?;
        Ok((info.volume_serial_number(), info.file_index()))
    }
}

pub(super) fn single_link_id(file: &File) -> io::Result<(u64, u64)> {
    #[cfg(unix)]
    let (links, id) = {
        let meta = file.metadata()?;
        (meta.nlink(), metadata_id(&meta))
    };
    #[cfg(windows)]
    let (links, id) = {
        let info = winapi_util::file::information(file)?;
        (
            info.number_of_links(),
            (info.volume_serial_number(), info.file_index()),
        )
    };
    if links > 1 {
        return Err(super::invalid("partial adoption refuses hard-linked files"));
    }
    Ok(id)
}

pub(super) const FINGERPRINT_BYTES: usize = 40;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Identity {
    pub(super) fingerprint: [u8; FINGERPRINT_BYTES],
}

impl Identity {
    pub(super) fn from_file(file: &File) -> io::Result<Self> {
        #[cfg(unix)]
        let fields = {
            let m = file.metadata()?;
            [
                m.len(),
                m.mtime() as u64,
                m.mtime_nsec() as u64,
                m.dev(),
                m.ino(),
            ]
        };
        #[cfg(windows)]
        let fields = {
            let m = winapi_util::file::information(file)?;
            [
                m.file_size(),
                m.last_write_time().unwrap_or(0),
                // No Unix mtime nanosecond field can match this marker.
                u64::from_le_bytes(*b"ntfs-v1\0"),
                m.volume_serial_number(),
                m.file_index(),
            ]
        };
        let mut fingerprint = [0; FINGERPRINT_BYTES];
        for (slot, value) in fingerprint.as_chunks_mut::<8>().0.iter_mut().zip(fields) {
            *slot = value.to_le_bytes();
        }
        Ok(Self { fingerprint })
    }
}

#[cfg(windows)]
pub(super) const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

#[cfg(windows)]
pub(in crate::engine) fn open_metadata(path: &std::path::Path) -> io::Result<File> {
    use std::{fs::OpenOptions, os::windows::fs::OpenOptionsExt};

    OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}
