use std::{
    fs::{File, OpenOptions},
    io,
    path::Path,
};

#[cfg(unix)]
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
};

pub(crate) struct Lock {
    _file: File,
    #[cfg(windows)]
    _directory: clack_private_fs::PrivateDirectory,
}

pub(crate) fn prepare(directory: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::create_dir_all(directory)?;
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
    }
    #[cfg(windows)]
    clack_private_fs::create_dir_all(directory)
}

pub(crate) fn lock(directory: &Path) -> io::Result<Lock> {
    #[cfg(windows)]
    let private = clack_private_fs::require_private_directory(directory)?;
    let path = directory.join("daemon.lock");
    #[cfg(unix)]
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(&path)?;
    #[cfg(windows)]
    let file = match new_file(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            clack_private_fs::require_private_file(&path)?;
            OpenOptions::new().read(true).write(true).open(&path)?
        }
        Err(error) => return Err(error),
    };
    #[cfg(unix)]
    let result = rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive)
        .map_err(io::Error::from);
    #[cfg(windows)]
    let result = file.try_lock().map_err(io::Error::from);
    result.map_err(|error| {
        if error.kind() == io::ErrorKind::WouldBlock {
            io::Error::new(
                io::ErrorKind::AddrInUse,
                format!(
                    "state directory {} is already locked by another spill daemon",
                    directory.display()
                ),
            )
        } else {
            io::Error::new(
                error.kind(),
                format!("cannot lock {}: {error}", path.display()),
            )
        }
    })?;
    Ok(Lock {
        _file: file,
        #[cfg(windows)]
        _directory: private,
    })
}

pub(crate) fn new_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    return fs::DirBuilder::new().mode(0o700).create(path);
    #[cfg(windows)]
    clack_private_fs::create_dir(path)
}

pub(crate) fn new_file(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    return OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path);
    #[cfg(windows)]
    clack_private_fs::create_new_file(path)
}

pub(crate) fn open_log(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        Ok(file)
    }
    #[cfg(windows)]
    {
        match new_file(path) {
            Ok(file) => drop(file),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                clack_private_fs::require_private_file(path)?
            }
            Err(error) => return Err(error),
        }
        OpenOptions::new().append(true).open(path)
    }
}

#[cfg(windows)]
pub(crate) fn check_catalog(path: &Path) -> io::Result<()> {
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut candidate = path.as_os_str().to_owned();
        candidate.push(suffix);
        match clack_private_fs::require_private_file(Path::new(&candidate)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
