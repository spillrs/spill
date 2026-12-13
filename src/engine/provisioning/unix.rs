use super::invalid;
use rustix::fs::{
    AtFlags, FileType, Mode, OFlags, RenameFlags, mkdirat, openat, renameat_with, statat, unlinkat,
};
use std::{fs::File, io};

pub(super) fn open_directory(parent: &File, name: &str) -> io::Result<File> {
    Ok(openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into())
}

pub(super) fn create_directory(parent: &File, name: &str) -> io::Result<()> {
    match mkdirat(parent, name, Mode::from_raw_mode(0o777)) {
        Ok(()) | Err(rustix::io::Errno::EXIST) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn open_writable(parent: &File, name: &str, create: bool) -> io::Result<File> {
    if !create {
        let stat = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(invalid("destination requires regular files"));
        }
    }
    let mut flags =
        OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    if create {
        flags |= OFlags::CREATE | OFlags::EXCL;
    }
    let file: File = openat(parent, name, flags, Mode::from_raw_mode(0o666))?.into();
    if !file.metadata()?.is_file() {
        return Err(invalid("destination requires regular files"));
    }
    Ok(file)
}

pub(super) fn read_only_file(parent: &File, name: &str, follow_symlinks: bool) -> io::Result<File> {
    let mut flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC;
    if !follow_symlinks {
        flags |= OFlags::NOFOLLOW;
    }
    let file: File = openat(parent, name, flags, Mode::empty())?.into();
    if !file.metadata()?.is_file() {
        return Err(invalid("destination requires regular files"));
    }
    Ok(file)
}

pub(super) fn exists(parent: &File, name: &str) -> io::Result<bool> {
    match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(true),
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn publish(
    parent: &File,
    partial: &str,
    final_name: &str,
    _payload: &File,
) -> io::Result<()> {
    renameat_with(parent, partial, parent, final_name, RenameFlags::NOREPLACE)?;
    Ok(())
}

pub(super) fn remove_file(parent: &File, name: &str) -> io::Result<()> {
    match unlinkat(parent, name, AtFlags::empty()) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn remove_directory(parent: &File, name: &str) -> io::Result<()> {
    match unlinkat(parent, name, AtFlags::REMOVEDIR) {
        Ok(()) | Err(rustix::io::Errno::NOENT | rustix::io::Errno::NOTEMPTY) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
