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
use std::{fs::File, io, os::unix::fs::FileExt};

const FINGERPRINT_BYTES: usize = 40;

struct Extent {
    offset: u64,
    length: u64,
    file: Option<File>,
}

pub(super) struct Files {
    entries: Vec<Extent>,
    payload_root: Option<File>,
    paths: Option<PayloadPaths>,
    seed_identities: Option<Vec<Option<Identity>>>,
    seed_pool: Option<std::sync::Arc<Pool>>,
    pooled: Option<SeedFiles>,
}
impl Files {
    /// Entries overlapping `[start, end)`. Entries are contiguous and sorted by
    /// offset, so a block touches a handful of files even in huge torrents.
    fn span(&self, start: u64, end: u64) -> std::ops::Range<usize> {
        let first = self
            .entries
            .partition_point(|e| e.offset + e.length <= start);
        let last = first + self.entries[first..].partition_point(|e| e.offset < end);
        first..last
    }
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
    /// Caller-opened exact-sized, regular files, in metainfo order (None for
    /// padding). Hardlinks are allowed. Fingerprints detect content changes at
    /// startup/resume; callers must not modify payloads during active use.
    pub(super) fn read_only(
        meta: OwnedMetainfo,
        files: Vec<Option<File>>,
        root: File,
        paths: PayloadPaths,
        identities: Vec<Option<Identity>>,
    ) -> io::Result<Self> {
        let mut storage = Self::new(meta, files, true)?;
        storage.files.payload_root = Some(root);
        storage.files.paths = Some(paths);
        storage.files.seed_identities = Some(identities);
        Ok(storage)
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
        let identities = if let Some(identities) = files.seed_identities.take() {
            for (entry, identity) in files.entries.iter().zip(&identities) {
                if entry
                    .file
                    .as_ref()
                    .map(|file| file.metadata().map(|m| Identity::from_metadata(&m)))
                    .transpose()?
                    != *identity
                {
                    return Err(io::Error::other(
                        "seed payload changed during recovery; recheck required",
                    ));
                }
            }
            identities
        } else {
            files
                .entries
                .iter()
                .map(|entry| {
                    entry
                        .file
                        .as_ref()
                        .map(|file| file.metadata().map(|m| Identity::from_metadata(&m)))
                        .transpose()
                })
                .collect::<io::Result<Vec<_>>>()?
        };
        files.pooled = Some(SeedFiles::new(
            files.seed_pool.take().expect("seed pool"),
            files.payload_root.take().expect("seed root"),
            files.paths.take().expect("seed paths"),
            identities,
        )?);
        for entry in &mut files.entries {
            entry.file = None;
        }
        self.read_only = true;
        Ok(())
    }
    pub(super) fn seed_identities(files: &[Option<File>]) -> io::Result<Vec<Option<Identity>>> {
        files
            .iter()
            .map(|file| {
                file.as_ref()
                    .map(|file| file.metadata().map(|m| Identity::from_metadata(&m)))
                    .transpose()
            })
            .collect()
    }
    pub(super) fn seed_fingerprint(identities: &[Option<Identity>]) -> Vec<u8> {
        identities
            .iter()
            .flatten()
            .flat_map(|i| i.fingerprint)
            .collect()
    }
    pub(in crate::engine) fn named(
        meta: OwnedMetainfo,
        files: Vec<Option<File>>,
        root: File,
    ) -> io::Result<Self> {
        let paths = PayloadPaths::new(&meta)?;
        let mut storage = Self::new(meta, files, false)?;
        storage.files.payload_root = Some(root);
        storage.files.paths = Some(paths);
        Ok(storage)
    }
    pub(in crate::engine) fn new(
        meta: OwnedMetainfo,
        files: Vec<Option<File>>,
        read_only: bool,
    ) -> io::Result<Self> {
        if files.len() != meta.layout().files().len() {
            return Err(invalid("file count mismatch"));
        }
        let mut entries = Vec::with_capacity(files.len());
        let mut offset = 0;
        for (entry, file) in meta.layout().files().iter().zip(files) {
            if file.is_some() != (entry.kind() == FileKind::Data) {
                return Err(invalid("file/padding mismatch"));
            }
            if let Some(file) = &file {
                let stat = file.metadata()?;
                if !stat.is_file() || stat.len() != entry.length() {
                    return Err(invalid("storage requires exact-sized regular files"));
                }
            }
            entries.push(Extent {
                offset,
                length: entry.length(),
                file,
            });
            offset += entry.length();
        }
        Ok(Self {
            meta,
            files: Files {
                entries,
                payload_root: None,
                paths: None,
                seed_identities: None,
                seed_pool: None,
                pooled: None,
            },
            read_only,
            binding: None,
            verified_resume: None,
        })
    }
    /// Same descriptor fingerprint used by resume, also captured around initial
    /// read-only adoption so the verified bytes and saved metadata agree.
    /// mtime/length track content changes; ctime/link count deliberately do not,
    /// so creating or removing a library hardlink does not invalidate the payload.
    pub(in crate::engine) fn fingerprint_files<'a>(
        files: impl Iterator<Item = &'a File>,
    ) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        for file in files {
            let m = file.metadata().map_err(|error| {
                io::Error::new(error.kind(), format!("fingerprint payload file: {error}"))
            })?;
            out.extend_from_slice(&Identity::from_metadata(&m).fingerprint);
        }
        Ok(out)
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
            let span = self.files.span(start, end);
            // Validate the entire block's padding before physical writes.
            for e in &self.files.entries[span.clone()] {
                let a = start.max(e.offset);
                let b = end.min(e.offset + e.length);
                if a < b
                    && e.file.is_none()
                    && data[(a - start) as usize..(b - start) as usize]
                        .iter()
                        .any(|&b| b != 0)
                {
                    return Err(invalid("nonzero padding"));
                }
            }
            for index in span {
                let e = &self.files.entries[index];
                let a = start.max(e.offset);
                let b = end.min(e.offset + e.length);
                if a < b
                    && let Some(file) = &e.file
                {
                    file.write_all_at(
                        &data[(a - start) as usize..(b - start) as usize],
                        a - e.offset,
                    )
                    .map_err(|error| file_error(error, "write", index))?;
                }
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
        for index in self.files.span(start, end) {
            let e = &self.files.entries[index];
            let a = start.max(e.offset);
            let b = end.min(e.offset + e.length);
            if a < b {
                let bytes = &mut bytes[(a - start) as usize..(b - start) as usize];
                if let Some(seed) = &self.files.pooled {
                    seed.read(index, bytes, a - e.offset)
                } else if let Some(file) = &e.file {
                    file.read_exact_at(bytes, a - e.offset)
                } else {
                    Ok(())
                }
                .map_err(|error| file_error(error, "read", index))?;
            }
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
        if let Some(paths) = &self.files.paths
            && let Some(root) = &self.files.payload_root
        {
            paths
                .finish_at(root, file)
                .map_err(|error| file_error(error, "finish", file as usize))?;
        }
        Ok(())
    }
    /// Completion-only durability barrier. Periodic and shutdown resume saves
    /// deliberately do not sync payload data; read-only adopted seeds need no sync.
    pub(in crate::engine) fn sync_data(&self) -> io::Result<()> {
        if !self.read_only {
            for (index, entry) in self.files.entries.iter().enumerate() {
                if let Some(file) = &entry.file {
                    file.sync_data()
                        .map_err(|error| file_error(error, "sync", index))?;
                }
            }
        }
        Ok(())
    }
    pub(in crate::engine) fn fingerprint(&self) -> io::Result<Vec<u8>> {
        if let Some(seed) = &self.files.pooled {
            // Checkpoint the verified identity, never bless a replacement on disk.
            return Ok(Self::seed_fingerprint(&seed.identities));
        }
        Self::fingerprint_files(self.files.entries.iter().filter_map(|e| e.file.as_ref()))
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
