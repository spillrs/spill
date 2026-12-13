//! Descriptor-relative destinations using validated relative torrent paths.
//! Named destinations never overwrite existing payloads during creation.

use crate::protocol::metainfo::{FileKind, OwnedMetainfo};
use std::{fs::File, io, path::Path};

#[cfg(unix)]
#[path = "provisioning/unix.rs"]
mod filesystem;
#[cfg(windows)]
#[path = "provisioning/windows.rs"]
mod filesystem;
mod verify;
#[cfg(windows)]
mod windows_names;
use verify::{check_canceled, verify_content_cancellable};
mod file;
pub(in crate::engine) mod file_id;
pub(in crate::engine) mod io_at;
mod lease;
use lease::Lease;
mod named;
pub(in crate::engine) use named::{
    adopt_complete_cancellable, adopt_partial_cancellable, create, open_cancellable,
    reopen_for_recovery, resume_adopt_partial,
};
pub use named::{remove, verify};
pub(in crate::engine) mod paths;
pub(in crate::engine) mod seed_files;
use paths::PayloadPaths;

/// Planned final paths of data files before a destination is provisioned.
pub fn planned_paths(meta: &OwnedMetainfo) -> io::Result<Vec<String>> {
    Ok(DestinationBinding::new(meta, false)?.paths)
}

/// Opaque provisioned payload authority, consumed by torrent admission.
pub(in crate::engine) struct FileStorage {
    meta: OwnedMetainfo,
    files: file::Files,
    read_only: bool,
    binding: Option<DestinationBinding>,
    verified_resume: Option<Vec<u8>>,
}

/// Catalog record of payload paths and whether they were adopted read-only.
/// Paths contain the normalized UTF-8 names used on disk.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DestinationBinding {
    read_only: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    adopt_partial: bool,
    paths: Vec<String>,
}
impl DestinationBinding {
    pub(in crate::engine) fn new(meta: &OwnedMetainfo, read_only: bool) -> io::Result<Self> {
        let all = PayloadPaths::new(meta)?;
        Ok(Self {
            read_only,
            adopt_partial: false,
            paths: all
                .paths
                .into_iter()
                .zip(meta.layout().files())
                .filter(|(_, entry)| entry.kind() == FileKind::Data)
                .map(|(path, _)| String::from_utf8(path).expect("normalized payload path"))
                .collect(),
        })
    }
    pub(in crate::engine) fn new_adopt_partial(meta: &OwnedMetainfo) -> io::Result<Self> {
        let mut binding = Self::new(meta, false)?;
        binding.adopt_partial = true;
        Ok(binding)
    }
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }
    pub(in crate::engine) fn is_adopt_partial(&self) -> bool {
        self.adopt_partial
    }
    pub fn paths(&self) -> &[String] {
        &self.paths
    }
    fn payload_paths(&self) -> io::Result<PayloadPaths> {
        PayloadPaths::validated(
            self.paths
                .iter()
                .map(|path| path.as_bytes().to_vec())
                .collect(),
        )
    }
}

pub(in crate::engine) fn open_root(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    let root = File::open(path)?;
    #[cfg(windows)]
    let root = {
        use std::{fs::OpenOptions, os::windows::fs::OpenOptionsExt};

        const FILE_SHARE_READ_WRITE: u32 = 0x0000_0003;
        // Deny deletion sharing so the opened directory can't be swapped out.
        OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ_WRITE)
            .custom_flags(file_id::FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?
    };
    if !root.metadata()?.is_dir() {
        return Err(invalid("output is not a directory"));
    }
    Ok(root)
}

fn check_file(file: &File, length: u64) -> io::Result<()> {
    let stat = file.metadata()?;
    if !stat.is_file() || stat.len() != length {
        return Err(invalid("destination type or length changed"));
    }
    Ok(())
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
