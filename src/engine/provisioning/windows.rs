use super::{file_id::file_id, invalid};
use oscall::{BorrowedHandle, fs as at};
use std::{
    fs::File,
    io,
    os::windows::{
        ffi::OsStrExt,
        fs::MetadataExt,
        io::{AsHandle, OwnedHandle},
    },
    path::Path,
};
use winx::file::{AccessMode, Flags, ShareMode};

fn handle(file: &File) -> BorrowedHandle<'_> {
    file.as_handle().into()
}

fn check_open(file: File, name: &str) -> io::Result<File> {
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(invalid(
            "payload reparse points are not supported on Windows",
        ));
    }
    // The kernel also accepts short names that are not aliases under ordinal comparison.
    let path = winx::file::get_file_path(&file)?;
    let actual = path.file_name().expect("opened child has a name");
    let actual: Vec<_> = actual.encode_wide().collect();
    let requested: Vec<_> = name.encode_utf16().collect();
    if !super::windows_names::compare(&actual, &requested).is_eq() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("payload {name}: short filename aliases are not supported"),
        ));
    }
    Ok(file)
}

pub(super) fn open_directory(parent: &File, name: &str) -> io::Result<File> {
    let file = cap_primitives::fs::open_dir_nofollow(parent, Path::new(name))?;
    check_open(file, name)
}

pub(super) fn create_directory(parent: &File, name: &str) -> io::Result<()> {
    match at::create_dir_at(handle(parent), name).map_err(io::Error::from) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

fn open_file(parent: &File, name: &str, write: bool, create: bool) -> io::Result<File> {
    let options = at::OpenOptions::new()
        .read(true)
        .write(write)
        .create_new(create)
        .no_follow(true);
    let file = OwnedHandle::from(at::open_at(handle(parent), name, &options)?).into();
    check_open(file, name)
}

pub(super) fn open_writable(parent: &File, name: &str, create: bool) -> io::Result<File> {
    open_file(parent, name, true, create)
}

pub(super) fn read_only_file(
    parent: &File,
    name: &str,
    _follow_symlinks: bool,
) -> io::Result<File> {
    open_file(parent, name, false, false)
}

pub(super) fn exists(parent: &File, name: &str) -> io::Result<bool> {
    match at::symlink_metadata_at(handle(parent), name).map_err(io::Error::from) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) fn publish(
    parent: &File,
    partial: &str,
    final_name: &str,
    payload: &File,
) -> io::Result<()> {
    // Metadata-only access does not enforce delete sharing on NTFS.
    let pin = winx::file::reopen_file(
        payload.as_handle(),
        AccessMode::FILE_READ_DATA,
        ShareMode::FILE_SHARE_READ | ShareMode::FILE_SHARE_WRITE,
        Flags::empty(),
    )?;
    let candidate = read_only_file(parent, partial, false)?;
    if file_id(&candidate)? != file_id(payload)? {
        return Err(invalid(
            "partial payload name no longer refers to the leased file",
        ));
    }
    let parent_handle = handle(parent);
    at::hard_link_at(parent_handle, partial, parent_handle, final_name)?;
    drop(candidate);
    drop(pin);
    remove_file(parent, partial)
}

pub(super) fn remove_file(parent: &File, name: &str) -> io::Result<()> {
    match at::remove_file_at(handle(parent), name).map_err(io::Error::from) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

pub(super) fn remove_directory(parent: &File, name: &str) -> io::Result<()> {
    match at::remove_dir_at(handle(parent), name).map_err(io::Error::from) {
        Ok(()) => Ok(()),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
            ) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}
