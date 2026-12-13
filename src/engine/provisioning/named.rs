//! Named payloads whose relative paths and resume are retained by the caller.
//! Removal is restricted to recorded paths.
use super::*;
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex, Weak},
};

type CreateLocks = HashMap<(u64, u64), Weak<Mutex<()>>>;

fn create_lock(root: &File) -> io::Result<Arc<Mutex<()>>> {
    static LOCKS: LazyLock<Mutex<CreateLocks>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    let key = file_id::file_id(root)?;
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
/// directory symlinks beneath `root` and non-regular files are rejected. Unix
/// follows leaf file symlinks read-only; Windows rejects all payload reparse points.
/// Padding files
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
    let root = open_root(root)?;
    let files = PayloadPaths::new(meta)?
        .complete_files(&root, meta.layout())?
        .ok_or_else(|| invalid("payload is missing, partial or incorrectly sized"))?;
    verify_content_cancellable(meta, |index| files[index].as_ref(), &|| false)
}

/// Remove writable payload files recorded in `binding` beneath `root`.
/// Read-only adopted bindings are left untouched and return `Ok(())`.
pub fn remove(root: &std::path::Path, binding: &DestinationBinding) -> io::Result<()> {
    if binding.is_read_only() {
        return Ok(());
    }
    let root = open_root(root)?;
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
    if let Some(sink) = adopt_complete_cancellable(root.try_clone()?, meta, &canceled)? {
        record(sink.binding())?;
        return Ok(sink);
    }
    create(root, meta, record, canceled)
}

pub(in crate::engine) fn create(
    root: File,
    meta: &OwnedMetainfo,
    record: impl FnOnce(&DestinationBinding) -> io::Result<()>,
    canceled: impl Fn() -> bool,
) -> io::Result<FileStorage> {
    let lock = create_lock(&root)?;
    let _guard = lock.lock().unwrap();
    check_canceled(&canceled)?;
    check_writable_size(meta)?;
    PayloadPaths::new(meta)?.reject_existing(&root, meta.layout())?;
    record(&DestinationBinding::new(meta, false)?)?;
    open_bound(root, meta, None, true, &canceled)
}

/// Opt-in writable adoption of an existing partial folder: opens and exclusively
/// leases every pre-existing regular, single-link file before recording a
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
    check_writable_size(meta)?;
    let paths = PayloadPaths::new(meta)?;
    let leases = paths.lease_existing_for_adopt_partial(&root, meta.layout())?;
    check_canceled(&canceled)?;
    let pending = DestinationBinding::new_adopt_partial(meta)?;
    record(&pending)?;
    let files = paths.finish_adopt_partial(&root, meta.layout(), leases)?;
    let finalized = DestinationBinding::new(meta, false)?;
    record(&finalized)?;
    Ok(FileStorage::named(meta.clone(), files, root)?.with_binding(finalized, None))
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
    check_binding(meta, Some(binding), false)?;
    check_writable_size(meta)?;
    let paths = PayloadPaths::new(meta)?;
    let leases = paths.lease_existing_for_adopt_partial(&root, meta.layout())?;
    check_canceled(&canceled)?;
    let files = paths.finish_adopt_partial(&root, meta.layout(), leases)?;
    let finalized = DestinationBinding::new(meta, false)?;
    record(&finalized)?;
    Ok(FileStorage::named(meta.clone(), files, root)?.with_binding(finalized, None))
}

/// Probe final files without creating payloads, then verify once under the
/// shared leases on the payload files.
pub(in crate::engine) fn adopt_complete_cancellable(
    root: File,
    meta: &OwnedMetainfo,
    canceled: impl Fn() -> bool,
) -> io::Result<Option<FileStorage>> {
    check_canceled(&canceled)?;
    let paths = PayloadPaths::new(meta)?;
    let Some(files) = paths.complete_files(&root, meta.layout())? else {
        paths.reject_existing(&root, meta.layout())?;
        return Ok(None);
    };
    finish_read_only(root, paths, meta, files, None, true, &canceled).map(Some)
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
    open_bound(root, meta, Some(binding), false, &canceled)
}

fn open_bound(
    root: File,
    meta: &OwnedMetainfo,
    binding: Option<&DestinationBinding>,
    verify: bool,
    canceled: &dyn Fn() -> bool,
) -> io::Result<FileStorage> {
    check_canceled(canceled)?;
    let paths = PayloadPaths::new(meta)?;
    if binding.is_some_and(DestinationBinding::is_read_only) {
        let files = paths
            .complete_files(&root, meta.layout())?
            .ok_or_else(|| invalid("seed payload is incomplete"))?;
        return finish_read_only(root, paths, meta, files, binding, verify, canceled);
    }
    if binding.is_some() {
        check_writable_size(meta)?;
    }
    let record = check_binding(meta, binding, false)?;
    let files = paths.files_at(&root, meta.layout(), binding.is_none())?;
    Ok(FileStorage::named(meta.clone(), files, root)?.with_binding(record, None))
}

fn finish_read_only(
    root: File,
    paths: PayloadPaths,
    meta: &OwnedMetainfo,
    files: Vec<Option<File>>,
    binding: Option<&DestinationBinding>,
    verify: bool,
    canceled: &dyn Fn() -> bool,
) -> io::Result<FileStorage> {
    let files = files
        .into_iter()
        .map(|file| {
            check_canceled(canceled)?;
            file.map(Lease::shared).transpose()
        })
        .collect::<io::Result<Vec<_>>>()?;
    let record = check_binding(meta, binding, true)?;
    let identities = FileStorage::seed_identities(&files)?;
    let verified_resume = if verify {
        verify_content_cancellable(meta, |index| files[index].as_deref(), canceled)?;
        check_canceled(canceled)?;
        if identities != FileStorage::seed_identities(&files)? {
            return Err(invalid("seed payload changed during verification"));
        }
        let count = meta.layout().piece_count();
        let mut bits = vec![255; count.div_ceil(8) as usize];
        if !count.is_multiple_of(8)
            && let Some(last) = bits.last_mut()
        {
            *last <<= 8 - count % 8;
        }
        let fingerprint = FileStorage::seed_fingerprint(&identities);
        let resume = crate::protocol::resume::encode(meta, &bits, &fingerprint)?;
        Some(resume)
    } else {
        None
    };
    Ok(
        FileStorage::read_only(meta.clone(), files, root, paths, identities)?
            .with_binding(record, verified_resume),
    )
}

fn check_writable_size(_meta: &OwnedMetainfo) -> io::Result<()> {
    #[cfg(windows)]
    if _meta
        .layout()
        .files()
        .iter()
        .filter(|file| file.kind() == FileKind::Data)
        .map(|file| file.length())
        .sum::<u64>()
        > 1 << 30
    {
        return Err(invalid(
            "Windows writable payloads are limited to 1 GiB per destination",
        ));
    }
    Ok(())
}

fn check_binding(
    meta: &OwnedMetainfo,
    binding: Option<&DestinationBinding>,
    read_only: bool,
) -> io::Result<DestinationBinding> {
    let expected = DestinationBinding::new(meta, read_only)?;
    if let Some(binding) = binding {
        if binding.is_read_only() != expected.is_read_only() || binding.paths() != expected.paths()
        {
            return Err(invalid("download destination paths changed"));
        }
        return Ok(binding.clone());
    }
    Ok(expected)
}
