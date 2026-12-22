//! Named payloads whose relative paths and resume are retained by the caller.
//! Removal is restricted to recorded paths.
use super::*;
use std::{
    collections::HashMap,
    os::unix::fs::MetadataExt,
    sync::{Arc, LazyLock, Mutex, Weak},
};

type CreateLocks = HashMap<(u64, u64), Weak<Mutex<()>>>;

fn create_lock(root: &File) -> io::Result<Arc<Mutex<()>>> {
    static LOCKS: LazyLock<Mutex<CreateLocks>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    let meta = root.metadata()?;
    let key = (meta.dev(), meta.ino());
    let mut locks = LOCKS.lock().unwrap();
    locks.retain(|_, entry| entry.strong_count() > 0);
    if let Some(existing) = locks.get(&key).and_then(Weak::upgrade) {
        return Ok(existing);
    }
    let lock = Arc::new(Mutex::new(()));
    locks.insert(key, Arc::downgrade(&lock));
    Ok(lock)
}

/// Check complete existing payload without creating or modifying files.
///
/// `root` is the parent download directory. Paths use spill's normalized
/// disk names, including the torrent root for multi-file layouts. Missing,
/// incorrectly sized, partial (`.part`) or corrupt files fail verification;
/// directory symlinks beneath `root` and non-regular files are rejected, while
/// leaf file symlinks to regular files are followed read-only. Padding files
/// are not read. Hybrids with missing v2 layers are checked using SHA-1.
///
/// This blocks and stops at the first failure. It does not use networking,
/// acquire payload leases, or read/write resume data. Keep files unchanged
/// during the scan: it is not a filesystem snapshot. Async callers should
/// use `spawn_blocking`.
///
/// Check `downloads/NAME` (or `downloads/NAME/` for a directory torrent)
/// before adding it to a session:
///
/// ```no_run
/// use spill::engine::{parse_owned, provisioning};
/// use std::path::Path;
///
/// let bytes = std::fs::read("example.torrent")?;
/// let meta = parse_owned(&bytes)?;
/// provisioning::verify(Path::new("downloads"), &meta)?;
/// println!("Verified {}", meta.info_hash());
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn verify(root: &std::path::Path, meta: &OwnedMetainfo) -> io::Result<()> {
    let root = File::open(root)?;
    if !root.metadata()?.is_dir() {
        return Err(invalid("output is not a directory"));
    }
    let paths = PayloadPaths::new(meta)?;
    let files = paths
        .complete_files(&root, meta.layout(), false)?
        .ok_or_else(|| invalid("payload is missing, partial or incorrectly sized"))?;
    verify_content_cancellable(meta, &root, &paths, &files, false, &|| false)
}

/// Remove writable payload files recorded in `binding` beneath `root`.
/// Read-only adopted bindings are left untouched and return `Ok(())`.
pub fn remove(root: &std::path::Path, binding: &DestinationBinding) -> io::Result<()> {
    if binding.is_read_only() {
        return Ok(());
    }
    let root = File::open(root)?;
    binding.payload_paths()?.remove_at(&root)
}

/// Record writable paths before creating payloads so interrupted creation
/// can be reopened for recovery. Complete existing seeds stay read-only.
pub(in crate::engine) fn open_cancellable(
    root: File,
    meta: &OwnedMetainfo,
    record: impl FnOnce(&DestinationBinding) -> io::Result<()>,
    canceled: impl Fn() -> bool,
) -> io::Result<FileStorage> {
    check_canceled(&canceled)?;
    if !root.metadata()?.is_dir() {
        return Err(invalid("output is not a directory"));
    }
    let paths = PayloadPaths::new(meta)?;
    if let Some(files) = paths.complete_files(&root, meta.layout(), true)? {
        let binding = paths.binding(meta, true);
        let sink = finish_read_only(root, paths, meta, files, binding, true, &canceled)?;
        record(sink.binding())?;
        return Ok(sink);
    }
    create_at(root, meta, paths, record, canceled)
}

pub(in crate::engine) fn create(
    root: File,
    meta: &OwnedMetainfo,
    record: impl FnOnce(&DestinationBinding) -> io::Result<()>,
    canceled: impl Fn() -> bool,
) -> io::Result<FileStorage> {
    create_at(root, meta, PayloadPaths::new(meta)?, record, canceled)
}

fn create_at(
    root: File,
    meta: &OwnedMetainfo,
    paths: PayloadPaths,
    record: impl FnOnce(&DestinationBinding) -> io::Result<()>,
    canceled: impl Fn() -> bool,
) -> io::Result<FileStorage> {
    let lock = create_lock(&root)?;
    let _guard = lock.lock().unwrap();
    check_canceled(&canceled)?;
    // A conflicting writer must not leave us with delete authority.
    let large = PayloadPaths::large(meta.layout());
    let directory = paths.lease_directories(&root, false, large)?;
    paths.reject_existing(&root, meta.layout())?;
    let binding = paths.binding(meta, false);
    record(&binding)?;
    check_canceled(&canceled)?;
    open_writable(root, meta, paths, binding, directory, large, true)
}

/// Opt-in writable adoption of an existing partial folder: checks every
/// pre-existing regular, single-link file before recording a
/// writable binding (granting write and delete authority), resizes mismatched
/// files in place, and creates missing files as `.part` so storage recovery
/// verifies every piece and downloads only what is missing.
pub(in crate::engine) fn adopt_partial_cancellable(
    root: File,
    meta: &OwnedMetainfo,
    record: impl Fn(&DestinationBinding) -> io::Result<()>,
    canceled: impl Fn() -> bool,
) -> io::Result<FileStorage> {
    let lock = create_lock(&root)?;
    let _guard = lock.lock().unwrap();
    check_canceled(&canceled)?;
    if !root.metadata()?.is_dir() {
        return Err(invalid("output is not a directory"));
    }
    adopt_partial(root, meta, record, canceled, None)
}

/// Resume an interrupted partial adoption whose writable binding was recorded
/// before sizing/creation finished and no resume checkpoint exists yet.
pub(in crate::engine) fn resume_adopt_partial(
    root: File,
    meta: &OwnedMetainfo,
    binding: &DestinationBinding,
    record: impl Fn(&DestinationBinding) -> io::Result<()>,
    canceled: impl Fn() -> bool,
) -> io::Result<FileStorage> {
    let lock = create_lock(&root)?;
    let _guard = lock.lock().unwrap();
    check_canceled(&canceled)?;
    if !root.metadata()?.is_dir() {
        return Err(invalid("output is not a directory"));
    }
    if !binding.is_adopt_partial() {
        return Err(invalid("binding is not a partial adoption"));
    }
    adopt_partial(root, meta, record, canceled, Some(binding))
}

fn adopt_partial(
    root: File,
    meta: &OwnedMetainfo,
    record: impl Fn(&DestinationBinding) -> io::Result<()>,
    canceled: impl Fn() -> bool,
    pending: Option<&DestinationBinding>,
) -> io::Result<FileStorage> {
    let paths = PayloadPaths::new(meta)?;
    let mut binding = paths.binding(meta, false);
    if let Some(pending) = pending {
        check_binding(&binding, pending)?;
    }
    let large = PayloadPaths::large(meta.layout());
    let mut directory = paths.lease_directories(&root, false, large)?;
    let leases = paths.lease_existing_for_adopt_partial(&root, meta.layout(), large)?;
    check_canceled(&canceled)?;
    if pending.is_none() {
        binding.adopt_partial = true;
        record(&binding)?;
        binding.adopt_partial = false;
    }
    if directory.torrent.is_none() {
        directory.torrent = paths.lease_directory(&root, true, large)?;
    }
    let files = paths.finish_adopt_partial(&root, meta.layout(), leases, large)?;
    record(&binding)?;
    Ok(
        FileStorage::named(meta.clone(), files, root, paths, directory, false)
            .with_binding(binding, None),
    )
}

/// Probe final files without creating payloads, then verify once under the
/// shared leases on the payload files.
pub(in crate::engine) fn adopt_complete_cancellable(
    root: File,
    meta: &OwnedMetainfo,
    canceled: impl Fn() -> bool,
) -> io::Result<Option<FileStorage>> {
    check_canceled(&canceled)?;
    if !root.metadata()?.is_dir() {
        return Err(invalid("output is not a directory"));
    }
    let paths = PayloadPaths::new(meta)?;
    let Some(files) = paths.complete_files(&root, meta.layout(), true)? else {
        paths.reject_existing(&root, meta.layout())?;
        return Ok(None);
    };
    let binding = paths.binding(meta, true);
    finish_read_only(root, paths, meta, files, binding, true, &canceled).map(Some)
}

/// Reopen an existing binding without hashing. This does NOT grant piece
/// availability: the caller must run fingerprint-based storage recovery (or
/// explicit recheck) before advertising/uploading.
pub(in crate::engine) fn reopen_for_recovery(
    root: File,
    meta: &OwnedMetainfo,
    binding: &DestinationBinding,
    canceled: impl Fn() -> bool,
) -> io::Result<FileStorage> {
    check_canceled(&canceled)?;
    if !root.metadata()?.is_dir() {
        return Err(invalid("output is not a directory"));
    }
    let paths = PayloadPaths::new(meta)?;
    let expected = paths.binding(meta, binding.is_read_only());
    check_binding(&expected, binding)?;
    if binding.is_read_only() {
        let files = paths
            .complete_files(&root, meta.layout(), true)?
            .ok_or_else(|| invalid("seed payload is incomplete"))?;
        return finish_read_only(root, paths, meta, files, expected, false, &canceled);
    }
    let large = PayloadPaths::large(meta.layout());
    let directory = paths.lease_directories(&root, true, large)?;
    open_writable(root, meta, paths, expected, directory, large, false)
}

fn open_writable(
    root: File,
    meta: &OwnedMetainfo,
    paths: PayloadPaths,
    binding: DestinationBinding,
    mut directory: paths::DirectoryLeases,
    large: bool,
    create: bool,
) -> io::Result<FileStorage> {
    if directory.torrent.is_none() {
        directory.torrent = paths.lease_directory(&root, true, large)?;
    }
    let files = paths.files_at(&root, meta.layout(), create, large)?;
    Ok(
        FileStorage::named(meta.clone(), files, root, paths, directory, false)
            .with_binding(binding, None),
    )
}

fn finish_read_only(
    root: File,
    paths: PayloadPaths,
    meta: &OwnedMetainfo,
    files: Vec<Option<file::Payload>>,
    binding: DestinationBinding,
    verify: bool,
    canceled: &dyn Fn() -> bool,
) -> io::Result<FileStorage> {
    check_canceled(canceled)?;
    let directory = paths.lease_directories(&root, false, false)?;
    let verified_resume = if verify {
        verify_content_cancellable(meta, &root, &paths, &files, true, canceled)?;
        check_canceled(canceled)?;
        let fingerprint = file::fingerprint(&files)?;
        let count = meta.layout().piece_count();
        let mut bits = vec![255; count.div_ceil(8) as usize];
        if !count.is_multiple_of(8)
            && let Some(last) = bits.last_mut()
        {
            *last <<= 8 - count % 8;
        }
        let resume = crate::protocol::resume::encode(meta, &bits, &fingerprint)?;
        Some(resume)
    } else {
        None
    };
    Ok(
        FileStorage::named(meta.clone(), files, root, paths, directory, true)
            .with_binding(binding, verified_resume),
    )
}

fn check_binding(expected: &DestinationBinding, binding: &DestinationBinding) -> io::Result<()> {
    if binding.is_read_only() != expected.is_read_only() || binding.paths() != expected.paths() {
        return Err(invalid("download destination paths changed"));
    }
    Ok(())
}
