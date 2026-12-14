//! Validated byte paths, opened one component at a time beneath a caller-owned directory.
use super::{Lease, check_file, file_id::file_id, filesystem, invalid};
use crate::protocol::metainfo::{FileKind, Layout, OwnedMetainfo};
use std::{collections::BTreeSet, fs::File, io, ops::Deref};

const MAX_PATH: usize = 4096;
const MAX_DEPTH: usize = 32;
// Conservative component budget, including room for payload `.part` names.
const NAME_BYTES: usize = 244;

pub(super) fn safe_name(raw: &[u8]) -> io::Result<Vec<u8>> {
    use sha1::{Digest, Sha1};
    if raw.is_empty() || raw == b"." || raw == b".." || raw.iter().any(|b| matches!(b, 0 | b'/')) {
        return Err(invalid("unsafe payload path component"));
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
    files: Vec<Option<Lease>>,
    seen: BTreeSet<(u64, u64)>,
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
        Self::validated(
            paths
                .iter()
                .zip(meta.layout().files())
                .filter(|(_, file)| file.kind() == FileKind::Data)
                .map(|(path, _)| path.clone())
                .collect(),
        )?;
        Ok(Self { paths })
    }
    pub(super) fn validated(paths: Vec<Vec<u8>>) -> io::Result<Self> {
        let mut unique = BTreeSet::new();
        for path in &paths {
            if path.is_empty()
                || path.len() > MAX_PATH
                || path.split(|&b| b == b'/').count() > MAX_DEPTH
            {
                return Err(invalid("payload path exceeds length/depth policy"));
            }
            for part in path.split(|&b| b == b'/') {
                component(part)?;
            }
            if !unique.insert(path.as_slice()) {
                return Err(invalid("duplicate payload path"));
            }
        }
        let partials: Vec<Vec<u8>> = paths
            .iter()
            .map(|p| [p.as_slice(), b".part"].concat())
            .collect();
        for partial in &partials {
            component(filename(partial).as_bytes())?;
            if partial.len() > MAX_PATH || !unique.insert(partial.as_slice()) {
                return Err(invalid("partial payload path collision"));
            }
        }
        for path in paths.iter().chain(&partials) {
            for (index, &byte) in path.iter().enumerate() {
                if byte == b'/' && unique.contains(&path[..index]) {
                    return Err(invalid("payload file/directory collision"));
                }
            }
        }
        #[cfg(windows)]
        super::windows_names::validate(paths.iter().chain(&partials).map(|path| text(path)))?;
        Ok(Self { paths })
    }
    #[cfg(windows)]
    fn check_root(&self, root: &File, layout: &Layout<'_>, writable: bool) -> io::Result<()> {
        super::windows_names::check_root(
            root,
            self.paths
                .iter()
                .zip(layout.files())
                .filter(|(_, file)| file.kind() == FileKind::Data)
                .map(|(path, _)| text(path)),
            writable,
        )
    }
    pub(super) fn files_at(
        &self,
        payload: &File,
        layout: &Layout<'_>,
        create: bool,
    ) -> io::Result<Vec<Option<Lease>>> {
        #[cfg(windows)]
        if !create {
            self.check_root(payload, layout, true)?;
        }
        let mut files = Vec::with_capacity(self.paths.len());
        let mut seen = BTreeSet::new();
        for (path, entry) in self.paths.iter().zip(layout.files()) {
            let opened = (|| {
                if entry.kind() != FileKind::Data {
                    return Ok(None);
                }
                // A crash may lose unsynced directory entries. Bound downloads
                // can recreate missing files; their new fingerprint forces recheck.
                let parent = parent(payload, path, true)?;
                let (final_exists, partial_exists) = names(&parent, path)?;
                let both = final_exists && partial_exists;
                let existing = if both && !create && cfg!(windows) {
                    Some(filename(path).to_owned())
                } else {
                    stored_name(path, final_exists, partial_exists)?
                };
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
                let file = filesystem::open_writable(&parent, &name, missing)?;
                if !seen.insert(file_id(&file)?) {
                    return Err(invalid("payload files alias on this filesystem"));
                }
                let file = Lease::exclusive(file)?;
                if missing {
                    if let Err(error) = file.set_len(entry.length()) {
                        let _ = filesystem::remove_file(&parent, &name);
                        return Err(error);
                    }
                } else if both {
                    check_file(&file, entry.length())?;
                    let partial = partial_name(path);
                    require_matching_partial(&parent, &partial, &file)?;
                    filesystem::remove_file(&parent, &partial)?;
                } else if !create
                    && entry.length() > 0
                    && name == partial_name(path)
                    && file.metadata()?.len() == 0
                {
                    // Recovery owns this partial via DestinationBinding; finish
                    // sizing if an earlier crash landed between openat and set_len.
                    file.set_len(entry.length())?;
                } else {
                    check_file(&file, entry.length())?;
                }
                Ok(Some(file))
            })();
            files.push(opened.map_err(|error: io::Error| {
                io::Error::new(error.kind(), format!("payload {}: {error}", text(path)))
            })?);
        }
        Ok(files)
    }
    /// Open and exclusively lock every pre-existing payload file before a
    /// writable binding is recorded. Refuses symlinks, non-regular files,
    /// hard-linked files (`nlink > 1`), and aliased inodes.
    pub(super) fn lease_existing_for_adopt_partial(
        &self,
        root: &File,
        layout: &Layout<'_>,
    ) -> io::Result<PartialLeases> {
        #[cfg(windows)]
        self.check_root(root, layout, true)?;
        let mut leased = Vec::with_capacity(self.paths.len());
        let mut seen = BTreeSet::new();
        for (path, entry) in self.paths.iter().zip(layout.files()) {
            let opened = (|| {
                if entry.kind() != FileKind::Data {
                    return Ok(None);
                }
                let Some(parent) = optional_parent(root, path)? else {
                    return Ok(None);
                };
                let (final_exists, partial_exists) = names(&parent, path)?;
                let Some(name) = stored_name(path, final_exists, partial_exists)? else {
                    return Ok(None);
                };
                let file = Lease::exclusive(filesystem::open_writable(&parent, &name, false)?)?;
                if !seen.insert(super::file_id::single_link_id(&file)?) {
                    return Err(invalid("payload files alias on this filesystem"));
                }
                Ok(Some(file))
            })();
            leased.push(opened.map_err(|error: io::Error| {
                io::Error::new(error.kind(), format!("payload {}: {error}", text(path)))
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
    ) -> io::Result<Vec<Option<Lease>>> {
        let mut files = Vec::with_capacity(self.paths.len());
        for ((path, entry), existing) in self.paths.iter().zip(layout.files()).zip(leases.files) {
            let opened = (|| {
                if entry.kind() != FileKind::Data {
                    return Ok(None);
                }
                if let Some(file) = existing {
                    let meta = file.metadata()?;
                    if !meta.is_file() {
                        return Err(invalid("destination requires regular files"));
                    }
                    if meta.len() != entry.length() {
                        file.set_len(entry.length())?;
                    }
                    return Ok(Some(file));
                }
                let parent = parent(payload, path, true)?;
                let (final_exists, partial_exists) = names(&parent, path)?;
                if final_exists || partial_exists {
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
                let file = filesystem::open_writable(&parent, &name, true)?;
                if !leases.seen.insert(file_id(&file)?) {
                    return Err(invalid("payload files alias on this filesystem"));
                }
                let file = Lease::exclusive(file)?;
                if let Err(error) = file.set_len(entry.length()) {
                    let _ = filesystem::remove_file(&parent, &name);
                    return Err(error);
                }
                Ok(Some(file))
            })();
            files.push(opened.map_err(|error: io::Error| {
                io::Error::new(error.kind(), format!("payload {}: {error}", text(path)))
            })?);
        }
        Ok(files)
    }
    pub(in crate::engine) fn reject_existing(
        &self,
        root: &File,
        layout: &Layout<'_>,
    ) -> io::Result<()> {
        #[cfg(windows)]
        self.check_root(root, layout, true)?;
        for (path, file) in self.paths.iter().zip(layout.files()) {
            if file.kind() == FileKind::Padding {
                continue;
            }
            if let Some(parent) = optional_parent(root, path)?
                && names(&parent, path)? != (false, false)
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!(
                        "payload {}: file already exists; choose another output directory",
                        text(path)
                    ),
                ));
            }
        }
        Ok(())
    }
    pub(in crate::engine) fn complete_files(
        &self,
        root: &File,
        layout: &Layout<'_>,
    ) -> io::Result<Option<Vec<Option<File>>>> {
        #[cfg(windows)]
        self.check_root(root, layout, false)?;
        let mut files = Vec::with_capacity(self.paths.len());
        for (path, entry) in self.paths.iter().zip(layout.files()) {
            if entry.kind() != FileKind::Data {
                files.push(None);
                continue;
            }
            let parent = match parent(root, path, false) {
                Ok(parent) => parent,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e),
            };
            let (final_exists, partial_exists) = names(&parent, path)?;
            if final_exists && partial_exists {
                return Err(invalid("both final and partial payload names exist"));
            }
            if !final_exists {
                return Ok(None);
            }
            let file = filesystem::read_only_file(&parent, filename(path), true)?;
            if check_file(&file, entry.length()).is_err() {
                return Ok(None);
            }
            files.push(Some(file));
        }
        Ok(Some(files))
    }
    pub(super) fn open_seed_file(&self, root: &File, index: usize) -> io::Result<File> {
        let path = &self.paths[index];
        let parent = parent(root, path, false)?;
        filesystem::read_only_file(&parent, filename(path), true)
    }
    pub(super) fn finish_at(&self, payload: &File, index: u32, file: &File) -> io::Result<()> {
        let path = self
            .paths
            .get(index as usize)
            .ok_or_else(|| invalid("invalid file"))?;
        let parent = parent(payload, path, false)?;
        let partial = partial_name(path);
        let (final_exists, partial_exists) = names(&parent, path)?;
        if !final_exists && partial_exists {
            filesystem::publish(&parent, &partial, filename(path), file)?;
        } else if final_exists && partial_exists {
            return Err(invalid("both final and partial payload names exist"));
        }
        Ok(())
    }
    pub(in crate::engine) fn remove_at(&self, payload: &File) -> io::Result<()> {
        #[cfg(windows)]
        super::windows_names::check_root(payload, self.paths.iter().map(|path| text(path)), true)?;
        let mut leases = Vec::new();
        let mut directories = BTreeSet::new();
        // Validate all surviving payloads before any deletion. Missing parents
        // are permitted only for interrupted cleanup; symlinks are never followed.
        for path in &self.paths {
            for (index, &byte) in path.iter().enumerate() {
                if byte == b'/' {
                    directories.insert(&path[..index]);
                }
            }
            if let Some(parent) = optional_parent(payload, path)? {
                let (final_exists, partial_exists) = names(&parent, path)?;
                let both = cfg!(windows) && final_exists && partial_exists;
                let name = if both {
                    filename(path).to_owned()
                } else if let Some(name) = stored_name(path, final_exists, partial_exists)? {
                    name
                } else {
                    continue;
                };
                match filesystem::read_only_file(&parent, &name, false) {
                    Ok(file) => {
                        let lease = Lease::exclusive(file)?;
                        let partial = if both {
                            let partial = partial_name(path);
                            require_matching_partial(&parent, &partial, &lease)?;
                            Some(partial)
                        } else {
                            None
                        };
                        leases.push((path, name, partial, lease));
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
        for (path, name, partial, lease) in &leases {
            if let Some(parent) = optional_parent(payload, path)? {
                if let Some(partial) = partial {
                    require_matching_partial(&parent, partial, lease)?;
                    filesystem::remove_file(&parent, partial)?;
                }
                filesystem::remove_file(&parent, name)?;
            }
        }
        // NTFS can defer deletion until the last handle closes.
        drop(leases);
        // Lexicographic reverse order visits descendants before their parents.
        for path in directories.into_iter().rev() {
            if let Some(parent) = optional_parent(payload, path)? {
                filesystem::remove_directory(&parent, filename(path))?;
            }
        }
        Ok(())
    }
}
fn require_matching_partial(parent: &File, partial: &str, final_file: &File) -> io::Result<()> {
    let other = filesystem::read_only_file(parent, partial, false)?;
    if file_id(final_file)? != file_id(&other)? {
        return Err(invalid(
            "final and partial payload names refer to different files",
        ));
    }
    Ok(())
}
fn partial_name(path: &[u8]) -> String {
    format!("{}.part", filename(path))
}
fn names(parent: &File, path: &[u8]) -> io::Result<(bool, bool)> {
    Ok((
        filesystem::exists(parent, filename(path))?,
        filesystem::exists(parent, &partial_name(path))?,
    ))
}
fn stored_name(
    path: &[u8],
    final_exists: bool,
    partial_exists: bool,
) -> io::Result<Option<String>> {
    match (final_exists, partial_exists) {
        (true, true) => Err(invalid("both final and partial payload names exist")),
        (true, false) => Ok(Some(filename(path).to_owned())),
        (false, true) => Ok(Some(partial_name(path))),
        (false, false) => Ok(None),
    }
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
fn text(path: &[u8]) -> &str {
    std::str::from_utf8(path).expect("normalized payload path")
}
fn filename(path: &[u8]) -> &str {
    text(path.rsplit(|&b| b == b'/').next().expect("validated path"))
}
struct Parent {
    directory: File,
    #[cfg(windows)]
    _ancestors: Vec<File>,
}
impl Deref for Parent {
    type Target = File;

    fn deref(&self) -> &File {
        &self.directory
    }
}
fn parent(directory: &File, path: &[u8], create: bool) -> io::Result<Parent> {
    let mut parent = Parent {
        directory: directory.try_clone()?,
        #[cfg(windows)]
        _ancestors: Vec::new(),
    };
    let mut components = path.split(|&b| b == b'/').peekable();
    while let Some(part) = components.next() {
        if components.peek().is_none() {
            break;
        }
        let name = text(part);
        if create {
            filesystem::create_directory(&parent, name)?;
        }
        let child = filesystem::open_directory(&parent, name)?;
        #[cfg(windows)]
        parent._ancestors.push(parent.directory);
        parent.directory = child;
    }
    Ok(parent)
}
fn optional_parent(directory: &File, path: &[u8]) -> io::Result<Option<Parent>> {
    match parent(directory, path, false) {
        Ok(parent) => Ok(Some(parent)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
