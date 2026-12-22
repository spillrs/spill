//! Validated byte paths, opened one component at a time beneath a caller-owned directory.
use super::{
    check_file, file::Payload, invalid, open_directory, open_file_mode, remove_file,
    seed_files::Identity,
};
use crate::protocol::metainfo::{FileKind, Layout, OwnedMetainfo};
use rustix::fs::{AtFlags, Mode, RenameFlags, mkdirat, renameat_with, statat, unlinkat};
use std::{
    collections::{BTreeSet, HashSet},
    ffi::OsStr,
    fs::File,
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    sync::Mutex,
};

const MAX_PATH: usize = 4096;
const MAX_DEPTH: usize = 32;
// Conservative component budget, including room for payload `.part` names.
const NAME_BYTES: usize = 244;

pub(super) fn safe_name(raw: &[u8]) -> io::Result<Vec<u8>> {
    use sha1::{Digest, Sha1};
    if raw.is_empty() || raw == b"." || raw == b".." || raw.iter().any(|b| matches!(b, 0 | b'/')) {
        return Err(invalid("unsafe payload path component"));
    }
    if raw.len() <= NAME_BYTES && !raw.contains(&b':') && !raw.contains(&b'\\') && raw.is_ascii() {
        return Ok(raw.to_vec());
    }
    let mut text = String::with_capacity(raw.len());
    for chunk in raw.utf8_chunks() {
        text.push_str(chunk.valid());
        if !chunk.invalid().is_empty() {
            text.push('_');
        }
    }
    let mut name: Vec<_> = text
        .bytes()
        .map(|b| if matches!(b, b':' | b'\\') { b'_' } else { b })
        .collect();
    if name != raw || name.len() > NAME_BYTES {
        // A digest distinguishes replacement/truncation aliases, independent of
        // file order. The normal collision checks still reject deliberate aliases.
        let boundary = |mut end: usize| {
            let text = std::str::from_utf8(&name).expect("normalized payload name");
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            end
        };
        let dot = name.iter().rposition(|&b| b == b'.').filter(|&i| i > 0);
        // Pathological extensions can themselves exceed the component budget.
        // Retain as much of those as fits, too, on a character boundary.
        let extension = dot.map_or_else(Vec::new, |start| {
            name[start..boundary((start + NAME_BYTES - 17).min(name.len()))].to_vec()
        });
        let end = boundary(
            dot.unwrap_or(name.len())
                .min(NAME_BYTES - 17 - extension.len()),
        );
        name.truncate(end);
        name.push(b'~');
        for byte in &Sha1::digest(raw)[..8] {
            name.extend_from_slice(format!("{byte:02x}").as_bytes());
        }
        name.extend_from_slice(&extension);
    }
    Ok(name)
}

pub(super) struct PartialLeases {
    files: Vec<Option<Payload>>,
    seen: HashSet<(u64, u64)>,
}

pub(super) struct DirectoryLeases {
    _ancestors: Vec<File>,
    pub(super) torrent: Option<File>,
}

/// Validated on-disk paths, built once and indexed for file observations.
#[derive(PartialEq, Eq)]
pub(in crate::engine) struct PayloadPaths {
    pub(super) paths: Vec<Vec<u8>>,
}
impl PayloadPaths {
    pub(in crate::engine) fn new(meta: &OwnedMetainfo) -> io::Result<Self> {
        let root_name = if meta.layout().is_multi_file() {
            safe_name(meta.name())?
        } else {
            Vec::new()
        };
        let mut paths = Vec::with_capacity(meta.layout().files().len());
        for entry in meta.layout().files() {
            let mut path = root_name.clone();
            for part in entry.path() {
                let name = safe_name(part)?;
                if !path.is_empty() {
                    path.push(b'/');
                }
                path.extend_from_slice(&name);
                if path.len() > MAX_PATH {
                    return Err(invalid("payload path exceeds byte limit"));
                }
            }
            paths.push(path);
        }
        // Virtual padding names are not filesystem authority and may repeat.
        Self::validate(
            paths
                .iter()
                .zip(meta.layout().files())
                .filter(|(_, file)| file.kind() == FileKind::Data)
                .map(|(path, _)| path.as_slice()),
        )?;
        Ok(Self { paths })
    }
    pub(super) fn validated(paths: Vec<Vec<u8>>) -> io::Result<Self> {
        Self::validate(paths.iter().map(Vec::as_slice))?;
        Ok(Self { paths })
    }
    fn validate<'a>(paths: impl Iterator<Item = &'a [u8]> + Clone) -> io::Result<()> {
        let mut unique = HashSet::with_capacity(paths.size_hint().1.unwrap_or(0));
        for path in paths.clone() {
            if path.is_empty()
                || path.len() + 5 > MAX_PATH
                || filename(path).len() + 5 > 255
                || path.split(|&b| b == b'/').count() > MAX_DEPTH
            {
                return Err(invalid("payload path exceeds length/depth policy"));
            }
            for part in path.split(|&b| b == b'/') {
                component(part)?;
            }
            if !unique.insert(path) {
                return Err(invalid("duplicate payload path"));
            }
        }
        // Check virtual .part names without materializing a second set of paths.
        let partial = |path: &[u8]| {
            path.strip_suffix(b".part")
                .is_some_and(|p| unique.contains(p))
        };
        for path in paths {
            if partial(path) {
                return Err(invalid("partial payload path collision"));
            }
            for (index, &byte) in path.iter().enumerate() {
                if byte == b'/' && (unique.contains(&path[..index]) || partial(&path[..index])) {
                    return Err(invalid("payload file/directory collision"));
                }
            }
        }
        Ok(())
    }
    // A nested output root can bypass the torrent name entirely. Hold shared
    // leases up to the filesystem root so either acquisition order conflicts.
    pub(super) fn lease_directories(
        &self,
        root: &File,
        create: bool,
        large: bool,
    ) -> io::Result<DirectoryLeases> {
        let mut ancestors = Vec::new();
        let mut dir = open_directory(root, OsStr::new("."))?;
        let mut meta = dir.metadata()?;
        loop {
            super::lock_shared(&dir)?;
            let parent = open_directory(&dir, OsStr::new(".."))?;
            ancestors.push(dir);
            let next = parent.metadata()?;
            if (next.dev(), next.ino()) == (meta.dev(), meta.ino()) {
                break;
            }
            dir = parent;
            meta = next;
        }
        Ok(DirectoryLeases {
            _ancestors: ancestors,
            torrent: self.lease_directory(root, create, large)?,
        })
    }

    pub(super) fn lease_directory(
        &self,
        root: &File,
        create: bool,
        large: bool,
    ) -> io::Result<Option<File>> {
        let Some(path) = self.paths.first() else {
            return Ok(None);
        };
        let Some(end) = path.iter().position(|&b| b == b'/') else {
            return Ok(None);
        };
        let name = OsStr::from_bytes(&path[..end]);
        if create {
            match mkdirat(root, name, Mode::from_raw_mode(0o777)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let dir = match open_directory(root, name) {
            Err(error) if !create && error.kind() == io::ErrorKind::NotFound => return Ok(None),
            result => result?,
        };
        if large {
            super::lock(&dir)?
        } else {
            super::lock_shared(&dir)?
        }
        Ok(Some(dir))
    }
    pub(super) fn files_at(
        &self,
        payload: &File,
        layout: &Layout<'_>,
        create: bool,
        large: bool,
    ) -> io::Result<Vec<Option<Payload>>> {
        let count = self.paths.len();
        let seen = Mutex::new(HashSet::with_capacity(count));
        let open = |start: usize, batch: &mut [Option<Payload>]| -> io::Result<bool> {
            let mut last = None;
            for (index, slot) in batch.iter_mut().enumerate() {
                let path = &self.paths[start + index];
                let entry = &layout.files()[start + index];
                let opened = (|| {
                    if entry.kind() != FileKind::Data {
                        return Ok(None);
                    }
                    // A crash may lose unsynced directory entries. Bound downloads
                    // can recreate missing files; their new fingerprint forces recheck.
                    let parent = batch_parent(&mut last, payload, path, true)?;
                    let existing = stored_name(parent, path)?;
                    if create && existing.is_some() {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            "file already exists; choose another output directory",
                        ));
                    }
                    let missing = existing.is_none();
                    let name = existing.unwrap_or_else(|| {
                        if entry.length() > 0 {
                            partial_name(path)
                        } else {
                            filename(path).to_owned()
                        }
                    });
                    let (file, meta) =
                        open_file_mode(parent, &name, missing, Mode::from_raw_mode(0o666))?;
                    if !seen.lock().unwrap().insert((meta.dev(), meta.ino())) {
                        return Err(invalid("payload files alias on this filesystem"));
                    }
                    if large && entry.length() == 0 && meta.len() == 0 && name == filename(path) {
                        return Ok(Some(Payload::Empty(Identity::from_metadata(&meta))));
                    }
                    if missing {
                        if let Err(error) = file.set_len(entry.length()) {
                            let _ = unlinkat(parent, name.as_os_str(), AtFlags::empty());
                            return Err(error);
                        }
                    } else if meta.len() == 0 && entry.length() > 0 && name != filename(path) {
                        // Recovery owns this partial via DestinationBinding; finish
                        // sizing if an earlier crash landed between openat and set_len.
                        file.set_len(entry.length())?;
                    } else if meta.len() != entry.length() {
                        return Err(invalid("destination type or length changed"));
                    } else if large {
                        return Ok(Some(Payload::reopen(&meta, name != filename(path))));
                    }
                    Payload::new(file, large, name != filename(path)).map(Some)
                })();
                *slot = opened.map_err(|error: io::Error| {
                    io::Error::new(
                        error.kind(),
                        format!("payload {}: {error}", OsStr::from_bytes(path).display()),
                    )
                })?;
            }
            Ok(true)
        };
        Ok(self
            .open_batches(large && !create, open)?
            .expect("writable files"))
    }
    fn open_batches(
        &self,
        parallel: bool,
        open: impl Fn(usize, &mut [Option<Payload>]) -> io::Result<bool> + Sync,
    ) -> io::Result<Option<Vec<Option<Payload>>>> {
        let count = self.paths.len();
        let mut files: Vec<_> = (0..count).map(|_| None).collect();
        let complete = if parallel {
            // Keep siblings together for parent reuse and preserve layout order.
            let open = &open;
            std::thread::scope(|scope| -> io::Result<bool> {
                let size = count.div_ceil(4);
                let mut batches = files.chunks_mut(size);
                let first = batches.next().unwrap();
                let mut workers = Vec::new();
                for (i, batch) in batches.enumerate() {
                    workers.push(
                        std::thread::Builder::new()
                            .spawn_scoped(scope, move || open((i + 1) * size, batch))?,
                    );
                }
                if !open(0, first)? {
                    return Ok(false);
                }
                for worker in workers {
                    if !worker.join().unwrap()? {
                        return Ok(false);
                    }
                }
                Ok(true)
            })?
        } else {
            open(0, &mut files)?
        };
        Ok(complete.then_some(files))
    }
    /// Check every pre-existing payload file under the directory lease before a
    /// writable binding is recorded. Refuses symlinks, non-regular files,
    /// hard-linked files (`nlink > 1`), and aliased inodes.
    pub(super) fn lease_existing_for_adopt_partial(
        &self,
        root: &File,
        layout: &Layout<'_>,
        large: bool,
    ) -> io::Result<PartialLeases> {
        let mut leased = Vec::with_capacity(self.paths.len());
        let mut seen = HashSet::new();
        let mut last = None;
        for (path, entry) in self.paths.iter().zip(layout.files()) {
            let opened = (|| {
                if entry.kind() != FileKind::Data {
                    return Ok(None);
                }
                let Some(parent) = optional_parent(&mut last, root, path)? else {
                    return Ok(None);
                };
                let Some(name) = stored_name(parent, path)? else {
                    return Ok(None);
                };
                let (file, meta) =
                    open_file_mode(parent, &name, false, Mode::from_raw_mode(0o666))?;
                if meta.nlink() > 1 {
                    return Err(invalid("partial adoption refuses hard-linked files"));
                }
                if !seen.insert((meta.dev(), meta.ino())) {
                    return Err(invalid("payload files alias on this filesystem"));
                }
                Payload::new(file, large, name != filename(path)).map(Some)
            })();
            leased.push(opened.map_err(|error: io::Error| {
                io::Error::new(
                    error.kind(),
                    format!("payload {}: {error}", OsStr::from_bytes(path).display()),
                )
            })?);
        }
        Ok(PartialLeases {
            files: leased,
            seen,
        })
    }
    /// Resize already-leased existing files in place and exclusively create any
    /// missing payload files after the writable binding has been acknowledged.
    pub(super) fn finish_adopt_partial(
        &self,
        payload: &File,
        layout: &Layout<'_>,
        mut leases: PartialLeases,
        large: bool,
    ) -> io::Result<Vec<Option<Payload>>> {
        let mut files = Vec::with_capacity(self.paths.len());
        for ((path, entry), existing) in self.paths.iter().zip(layout.files()).zip(leases.files) {
            let opened = (|| {
                if entry.kind() != FileKind::Data {
                    return Ok(None);
                }
                if let Some(existing) = existing {
                    let (file, partial) = match existing {
                        Payload::Pinned(file) => (file, false),
                        Payload::Seed(..) | Payload::Empty(_) => unreachable!("writable adoption"),
                        Payload::Reopen { identity, partial } => (
                            self.open_writable(payload, path, identity.into_inner().unwrap())?,
                            partial,
                        ),
                    };
                    let meta = file.metadata()?;
                    if meta.nlink() > 1 {
                        return Err(invalid("partial adoption refuses hard-linked files"));
                    }
                    if meta.len() != entry.length() {
                        file.set_len(entry.length())?;
                    } else if large && entry.length() == 0 && !partial {
                        return Ok(Some(Payload::Empty(Identity::from_metadata(&meta))));
                    }
                    return Payload::new(file, large, partial).map(Some);
                }
                let parent = parent(payload, path, true)?;
                if stored_name(&parent, path)?.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "file already exists; choose another output directory",
                    ));
                }
                let name = if entry.length() > 0 {
                    partial_name(path)
                } else {
                    filename(path).to_owned()
                };
                let (file, meta) =
                    open_file_mode(&parent, &name, true, Mode::from_raw_mode(0o666))?;
                if !leases.seen.insert((meta.dev(), meta.ino())) {
                    return Err(invalid("payload files alias on this filesystem"));
                }
                if large && entry.length() == 0 {
                    return Ok(Some(Payload::Empty(Identity::from_metadata(&meta))));
                }
                if let Err(error) = file.set_len(entry.length()) {
                    let _ = unlinkat(&parent, name.as_os_str(), AtFlags::empty());
                    return Err(error);
                }
                Payload::new(file, large, entry.length() > 0).map(Some)
            })();
            files.push(opened.map_err(|error: io::Error| {
                io::Error::new(
                    error.kind(),
                    format!("payload {}: {error}", OsStr::from_bytes(path).display()),
                )
            })?);
        }
        Ok(files)
    }
    pub(in crate::engine) fn reject_existing(
        &self,
        root: &File,
        layout: &Layout<'_>,
    ) -> io::Result<()> {
        // All multi-file paths share the torrent root.
        if layout.is_multi_file() {
            let first = self.paths[0].split(|&b| b == b'/').next().unwrap();
            match open_directory(root, OsStr::from_bytes(first)) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                result => drop(result?),
            }
        }
        let mut last = None;
        for (path, file) in self.paths.iter().zip(layout.files()) {
            if file.kind() == FileKind::Padding {
                continue;
            }
            if let Some(parent) = optional_parent(&mut last, root, path)?
                && stored_name(parent, path)?.is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!(
                        "payload {}: file already exists; choose another output directory",
                        OsStr::from_bytes(path).display()
                    ),
                ));
            }
        }
        Ok(())
    }
    pub(super) fn complete_files(
        &self,
        root: &File,
        layout: &Layout<'_>,
        lease: bool,
    ) -> io::Result<Option<Vec<Option<Payload>>>> {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let large = Self::large(layout);
        // Only stop later batches: an earlier path may determine the error.
        let stop = AtomicUsize::new(self.paths.len());
        let scan = |start: usize, batch: &mut [Option<Payload>]| {
            let mut last = None;
            for (i, slot) in batch.iter_mut().enumerate() {
                if start > stop.load(Relaxed) {
                    return Ok(false);
                }
                let path = &self.paths[start + i];
                let entry = &layout.files()[start + i];
                if entry.kind() != FileKind::Data {
                    continue;
                }
                let parent = match batch_parent(&mut last, root, path, false) {
                    Ok(parent) => parent,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                    Err(e) => return Err(e),
                };
                if stored_name(parent, path)?.as_deref() != Some(filename(path)) {
                    return Ok(false);
                }
                let file = read_only_file(parent, filename(path), true)?;
                if check_file(&file, entry.length()).is_err() {
                    return Ok(false);
                }
                if lease {
                    super::lock_shared(&file)?;
                }
                *slot = Some(if large {
                    Payload::new(file, true, false)?
                } else {
                    let identity = Identity::from_metadata(&file.metadata()?);
                    Payload::Seed(file, identity)
                });
            }
            Ok(true)
        };
        self.open_batches(large, |start, batch| {
            let result = scan(start, batch);
            if !matches!(result, Ok(true)) {
                stop.fetch_min(start, Relaxed);
            }
            result
        })
    }
    pub(super) fn large(layout: &Layout<'_>) -> bool {
        layout
            .files()
            .iter()
            .filter(|f| f.kind() == FileKind::Data)
            .count()
            > super::file::PIN_LIMIT
    }
    pub(super) fn open_writable(
        &self,
        root: &File,
        path: &[u8],
        identity: Identity,
    ) -> io::Result<File> {
        let parent = parent(root, path, false)?;
        let name = stored_name(&parent, path)?.ok_or_else(|| invalid("missing payload file"))?;
        let (file, _) = open_file_mode(&parent, name, false, Mode::empty())?;
        identity.check(&file)?;
        Ok(file)
    }
    pub(super) fn open_seed_file(&self, root: &File, index: usize) -> io::Result<File> {
        let path = &self.paths[index];
        read_only_file(&parent(root, path, false)?, filename(path), true)
    }
    pub(super) fn finish_at(&self, payload: &File, index: u32, opened: &File) -> io::Result<()> {
        let path = self
            .paths
            .get(index as usize)
            .ok_or_else(|| invalid("invalid file"))?;
        let parent = parent(payload, path, false)?;
        if stored_name(&parent, path)?.as_deref() == Some(partial_name(path).as_os_str()) {
            let stat = statat(&parent, partial_name(path), AtFlags::SYMLINK_NOFOLLOW)?;
            let meta = rustix::fs::fstat(opened)?;
            if stat.st_dev != meta.st_dev || stat.st_ino != meta.st_ino {
                return Err(invalid("partial payload changed before rename"));
            }
            renameat_with(
                &parent,
                partial_name(path),
                &parent,
                filename(path),
                RenameFlags::NOREPLACE,
            )?;
        }
        Ok(())
    }
    pub(in crate::engine) fn remove_at(&self, payload: &File) -> io::Result<()> {
        let large = self.paths.len() > super::file::PIN_LIMIT;
        let _directories = self.lease_directories(payload, false, large)?;
        let mut leases = Vec::new();
        let mut last = None;
        // Validate all surviving payloads before any deletion. Missing parents
        // are permitted only for interrupted cleanup; symlinks are never followed.
        for path in &self.paths {
            if let Some(parent) = optional_parent(&mut last, payload, path)? {
                let Some(name) = stored_name(parent, path)? else {
                    continue;
                };
                match read_only_file(parent, &name, false) {
                    Ok(file) => {
                        super::lock(&file)?;
                        if !large {
                            leases.push(file);
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
        let mut directories = BTreeSet::new();
        last = None;
        for path in &self.paths {
            if let Some(parent) = optional_parent(&mut last, payload, path)?
                && let Some(name) = stored_name(parent, path)?
            {
                if large {
                    let file = read_only_file(parent, &name, false)?;
                    super::lock(&file)?;
                    remove_file(parent, name)?;
                } else {
                    remove_file(parent, name)?;
                }
            }
            for (index, &byte) in path.iter().enumerate() {
                if byte == b'/' {
                    directories.insert(&path[..index]);
                }
            }
        }
        // Lexicographic reverse order visits descendants before their parents.
        for path in directories.into_iter().rev() {
            if let Some(parent) = optional_parent(&mut last, payload, path)? {
                match unlinkat(parent, filename(path), AtFlags::REMOVEDIR) {
                    Ok(()) | Err(rustix::io::Errno::NOENT | rustix::io::Errno::NOTEMPTY) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(())
    }
}
fn read_only_file(parent: &File, name: &OsStr, follow_symlinks: bool) -> io::Result<File> {
    let mut flags =
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::CLOEXEC;
    if !follow_symlinks {
        flags |= rustix::fs::OFlags::NOFOLLOW;
    }
    let file: File = rustix::fs::openat(parent, name, flags, Mode::empty())?.into();
    if !file.metadata()?.is_file() {
        return Err(invalid("destination requires regular files"));
    }
    Ok(file)
}
fn partial_name(path: &[u8]) -> std::ffi::OsString {
    let mut name = filename(path).to_owned();
    name.push(".part");
    name
}
fn stored_name(parent: &File, path: &[u8]) -> io::Result<Option<std::ffi::OsString>> {
    let mut found = None;
    for name in [filename(path).to_owned(), partial_name(path)] {
        match statat(parent, &name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) if found.is_some() => {
                return Err(invalid("both final and partial payload names exist"));
            }
            Ok(_) => found = Some(name),
            Err(rustix::io::Errno::NOENT) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(found)
}
fn component(bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty()
        || bytes.len() > 255
        || bytes == b"."
        || bytes == b".."
        || bytes.iter().any(|b| matches!(b, 0 | b'/' | b'\\' | b':'))
    {
        return Err(invalid("unsafe payload path component"));
    }
    Ok(())
}
fn filename(path: &[u8]) -> &OsStr {
    OsStr::from_bytes(path.rsplit(|&b| b == b'/').next().expect("validated path"))
}
// Consecutive siblings need only one descriptor-relative directory walk.
fn batch_parent<'a, 'p>(
    last: &'a mut Option<(&'p [u8], File)>,
    root: &File,
    path: &'p [u8],
    create: bool,
) -> io::Result<&'a File> {
    let prefix = &path[..path.len() - filename(path).len()];
    if last.as_ref().is_none_or(|(prev, _)| *prev != prefix) {
        *last = Some((prefix, parent(root, path, create)?));
    }
    Ok(&last.as_ref().unwrap().1)
}
fn parent(directory: &File, path: &[u8], create: bool) -> io::Result<File> {
    let mut parent = directory.try_clone()?;
    let mut components = path.split(|&b| b == b'/').peekable();
    while let Some(part) = components.next() {
        if components.peek().is_none() {
            break;
        }
        let name = OsStr::from_bytes(part);
        if create {
            match mkdirat(&parent, name, Mode::from_raw_mode(0o777)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let child = open_directory(&parent, name)?;
        parent = child;
    }
    Ok(parent)
}
fn optional_parent<'a, 'p>(
    last: &'a mut Option<(&'p [u8], File)>,
    directory: &File,
    path: &'p [u8],
) -> io::Result<Option<&'a File>> {
    match batch_parent(last, directory, path, false) {
        Ok(parent) => Ok(Some(parent)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
