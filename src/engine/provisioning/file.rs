//! Confined filesystem block storage. Sparse file creation and path authority are
//! supplied by provisioning. Operations are synchronous; Writer dispatches them to
//! the blocking pool. Only the completion barrier syncs payload data.
use super::{
    FileStorage,
    seed_files::{Identity, Pool, SeedFiles},
};
use crate::engine::core::SharedBlock;
use crate::engine::provisioning::paths::PayloadPaths;
use crate::protocol::metainfo::{FileKind, OwnedMetainfo};
use std::{fs::File, io, os::unix::fs::FileExt, sync::Mutex};

const FINGERPRINT_BYTES: usize = 40;

pub(super) const PIN_LIMIT: usize = 512;
const CACHE_SLOTS: usize = 32;

pub(super) enum Payload {
    Pinned(File),
    Seed(File, Identity),
    Reopen {
        identity: Mutex<Identity>,
        partial: bool,
    },
    // Already at its final name, with no payload bytes or truncation to sync.
    Empty(Identity),
}
impl Payload {
    pub(super) fn reopen(meta: &std::fs::Metadata, partial: bool) -> Self {
        Self::Reopen {
            identity: Mutex::new(Identity::from_metadata(meta)),
            partial,
        }
    }
    pub(super) fn new(file: File, large: bool, partial: bool) -> io::Result<Self> {
        Ok(if large {
            Self::reopen(&file.metadata()?, partial)
        } else {
            Self::Pinned(file)
        })
    }
    fn identity(&self) -> io::Result<Identity> {
        match self {
            Self::Pinned(file) => Ok(Identity::from_metadata(&file.metadata()?)),
            Self::Seed(file, identity) => {
                identity.check(file)?;
                Ok(*identity)
            }
            Self::Reopen { identity, .. } => Ok(*identity.lock().unwrap()),
            Self::Empty(identity) => Ok(*identity),
        }
    }
}
pub(super) fn fingerprint(entries: &[Option<Payload>]) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(entries.len() * FINGERPRINT_BYTES);
    for entry in entries.iter().flatten() {
        out.extend_from_slice(&entry.identity()?.fingerprint);
    }
    Ok(out)
}

pub(super) struct Files {
    entries: Vec<Option<Payload>>,
    cache: Vec<Mutex<Option<(usize, File)>>>,
    directory: Option<super::paths::DirectoryLeases>,
    payload_root: Option<File>,
    paths: Option<PayloadPaths>,
    seed_pool: Option<std::sync::Arc<Pool>>,
    pooled: Option<SeedFiles>,
}
impl FileStorage {
    pub(in crate::engine) fn with_binding(
        mut self,
        binding: crate::engine::provisioning::DestinationBinding,
        resume: Option<Vec<u8>>,
    ) -> Self {
        self.binding = Some(binding);
        self.verified_resume = resume;
        self
    }
    pub(in crate::engine) fn binding(&self) -> &crate::engine::provisioning::DestinationBinding {
        self.binding.as_ref().expect("provisioned destination")
    }
    pub(in crate::engine) fn verified_resume(&self) -> Option<&[u8]> {
        self.verified_resume.as_deref()
    }
    pub(super) fn named(
        meta: OwnedMetainfo,
        entries: Vec<Option<Payload>>,
        root: File,
        paths: PayloadPaths,
        directory: super::paths::DirectoryLeases,
        read_only: bool,
    ) -> Self {
        let cache = if PayloadPaths::large(meta.layout()) {
            (0..CACHE_SLOTS).map(|_| Mutex::new(None)).collect()
        } else {
            Vec::new()
        };
        Self {
            meta,
            files: Files {
                entries,
                cache,
                directory: Some(directory),
                payload_root: Some(root),
                paths: Some(paths),
                seed_pool: None,
                pooled: None,
            },
            read_only,
            binding: None,
            verified_resume: None,
        }
    }
    // Keep the slot locked through I/O: eviction must not release a lease
    // or race another open of the same inode while a write is in flight.
    fn with_file(
        &self,
        index: usize,
        write: bool,
        op: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        let files = &self.files;
        let identity = match &files.entries[index] {
            None | Some(Payload::Empty(_)) => return Ok(()),
            Some(Payload::Pinned(file) | Payload::Seed(file, _)) => return op(file),
            Some(Payload::Reopen { identity, .. }) => identity,
        };
        let mut slot = files.cache[index % CACHE_SLOTS].lock().unwrap();
        let mut identity = identity.lock().unwrap();
        if slot.as_ref().map(|(i, _)| *i) != Some(index) {
            slot.take();
            let paths = files.paths.as_ref().expect("payload paths");
            let root = files.payload_root.as_ref().expect("payload root");
            let file = if self.read_only {
                let file = paths.open_seed_file(root, index)?;
                super::lock_shared(&file)?;
                identity.check(&file)?;
                file
            } else {
                paths.open_writable(root, &paths.paths[index], *identity)?
            };
            *slot = Some((index, file));
        }
        let file = &slot.as_ref().expect("cached payload").1;
        op(file)?;
        if write {
            *identity = Identity::from_metadata(&file.metadata()?);
        }
        Ok(())
    }
    pub(in crate::engine) fn set_seed_pool(&mut self, pool: std::sync::Arc<Pool>) {
        if self.files.payload_root.is_some() && self.files.paths.is_some() {
            self.files.seed_pool = Some(pool);
        }
    }
    pub(in crate::engine) fn has_seed_pool(&self) -> bool {
        self.files.seed_pool.is_some()
    }
    pub(in crate::engine) fn is_read_only(&self) -> bool {
        self.read_only
    }
    pub(in crate::engine) fn pool_seed_files(&mut self) -> io::Result<()> {
        let files = &mut self.files;
        let identities = files
            .entries
            .iter()
            .map(|entry| entry.as_ref().map(Payload::identity).transpose())
            .collect::<io::Result<Vec<_>>>()?;
        files.pooled = Some(SeedFiles::new(
            files.seed_pool.take().expect("seed pool"),
            files.payload_root.take().expect("seed root"),
            files.paths.take().expect("seed paths"),
            identities,
        )?);
        files.entries = Vec::new();
        files.cache = Vec::new();
        files.directory = None;
        self.read_only = true;
        Ok(())
    }
    fn range(&self, piece: u32, offset: u32, len: usize) -> io::Result<u64> {
        let range = self
            .meta
            .layout()
            .piece_range(piece)
            .ok_or_else(|| invalid("invalid piece"))?;
        if u64::from(offset)
            .checked_add(len as u64)
            .is_none_or(|end| end > range.end - range.start)
        {
            return Err(invalid("range crosses piece boundary"));
        }
        Ok(range.start + u64::from(offset))
    }
    pub(in crate::engine) fn write_batch(
        &self,
        blocks: Vec<(u32, u32, SharedBlock)>,
    ) -> io::Result<()> {
        if self.read_only {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "read-only storage",
            ));
        }
        let blocks = blocks
            .into_iter()
            .map(|(piece, offset, bytes)| {
                self.range(piece, offset, bytes.len())
                    .map(|start| (start, bytes))
            })
            .collect::<io::Result<Vec<_>>>()?;
        for (start, data) in blocks {
            let end = start + data.len() as u64;
            let segments = || {
                self.meta
                    .layout()
                    .segments(start..end)
                    .expect("block range")
            };
            // Validate the entire block's padding before physical writes.
            for segment in segments().filter(|s| s.kind == FileKind::Padding) {
                let a = (segment.torrent_offset - start) as usize;
                if data[a..a + segment.length as usize].iter().any(|&b| b != 0) {
                    return Err(invalid("nonzero padding"));
                }
            }
            for segment in segments().filter(|s| s.kind == FileKind::Data) {
                let a = (segment.torrent_offset - start) as usize;
                self.with_file(segment.file_index, true, |file| {
                    file.write_all_at(&data[a..a + segment.length as usize], segment.file_offset)
                })
                .map_err(|error| file_error(error, "write", segment.file_index))?;
            }
        }
        Ok(())
    }
    /// Positional reads share immutable descriptors with writes. Padding stays
    /// zero-filled, and independent upload jobs retain the storage's leases.
    pub(in crate::engine) fn read(
        &self,
        piece: u32,
        offset: u32,
        length: usize,
    ) -> io::Result<Vec<u8>> {
        let start = self.range(piece, offset, length)?;
        let end = start + length as u64;
        let mut bytes = vec![0; length];
        for segment in self
            .meta
            .layout()
            .segments(start..end)
            .expect("block range")
        {
            let index = segment.file_index;
            let a = (segment.torrent_offset - start) as usize;
            let bytes = &mut bytes[a..a + segment.length as usize];
            if let Some(seed) = &self.files.pooled {
                seed.read(index, bytes, segment.file_offset)
            } else {
                self.with_file(index, false, |file| {
                    file.read_exact_at(bytes, segment.file_offset)
                })
            }
            .map_err(|error| file_error(error, "read", index))?;
        }
        Ok(bytes)
    }
    pub(in crate::engine) fn finish_file(&self, file: u32) -> io::Result<()> {
        if file as usize >= self.meta.layout().files().len() {
            return Err(invalid("invalid file"));
        }
        if self.read_only || self.meta.layout().files()[file as usize].kind() != FileKind::Data {
            return Ok(());
        }
        if matches!(
            self.files.entries[file as usize],
            Some(Payload::Reopen { partial: false, .. })
        ) {
            return Ok(());
        }
        let paths = self.files.paths.as_ref().expect("writable paths");
        let root = self.files.payload_root.as_ref().expect("writable root");
        // Serialize the .part rename with cache misses looking up either name.
        self.with_file(file as usize, false, |opened| {
            paths.finish_at(root, file, opened)
        })
        .map_err(|error| file_error(error, "finish", file as usize))
    }
    /// Completion-only durability barrier. Periodic and shutdown resume saves
    /// deliberately do not sync payload data; read-only adopted seeds need no sync.
    pub(in crate::engine) fn sync_data(&self, files: std::ops::Range<usize>) -> io::Result<()> {
        for index in files {
            self.with_file(index, false, File::sync_data)
                .map_err(|error| file_error(error, "sync", index))?;
        }
        Ok(())
    }
    pub(in crate::engine) fn fingerprint(&self) -> io::Result<Vec<u8>> {
        if let Some(seed) = &self.files.pooled {
            // Checkpoint the verified identity, never bless a replacement on disk.
            return Ok(seed
                .identities
                .iter()
                .flatten()
                .flat_map(|i| i.fingerprint)
                .collect());
        }
        fingerprint(&self.files.entries)
    }
    /// Piece indices whose stored bytes may have changed, sorted without duplicates.
    pub(in crate::engine) fn changed_since(&self, old: &[u8]) -> io::Result<Vec<u32>> {
        let now = self.fingerprint()?;
        if old.len() != now.len() {
            return Ok((0..self.meta.layout().piece_count()).collect());
        }
        let mut changed = vec![false; self.meta.layout().piece_count() as usize];
        for (i, file) in self
            .meta
            .layout()
            .files()
            .iter()
            .filter(|file| file.kind() == FileKind::Data)
            .enumerate()
        {
            let start = i * FINGERPRINT_BYTES;
            let end = start + FINGERPRINT_BYTES;
            if file.length() > 0 && now[start..end] != old[start..end] {
                let first = file.offset() / u64::from(self.meta.layout().piece_length());
                let last = (file.offset() + file.length() - 1)
                    / u64::from(self.meta.layout().piece_length());
                changed[first as usize..=last as usize].fill(true);
            }
        }
        Ok(changed
            .iter()
            .enumerate()
            .filter_map(|(i, &b)| b.then_some(i as u32))
            .collect())
    }
}
fn file_error(error: io::Error, operation: &str, index: usize) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("{operation} payload file {index}: {error}"),
    )
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
