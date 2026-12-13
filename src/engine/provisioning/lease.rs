use std::{fs::File, io, ops::Deref};

#[cfg(windows)]
use file_guard::{FileGuard, Lock, try_lock};
#[cfg(unix)]
use rustix::fs::{FlockOperation, flock};

pub(super) struct Lease {
    #[cfg(unix)]
    file: File,
    #[cfg(windows)]
    file: FileGuard<Box<File>>,
}

impl Lease {
    pub(super) fn exclusive(file: File) -> io::Result<Self> {
        #[cfg(unix)]
        {
            flock(&file, FlockOperation::NonBlockingLockExclusive)?;
            Ok(Self { file })
        }
        #[cfg(windows)]
        Self::acquire(file, Lock::Exclusive)
    }

    pub(super) fn shared(file: File) -> io::Result<Self> {
        #[cfg(unix)]
        {
            flock(&file, FlockOperation::NonBlockingLockShared)?;
            Ok(Self { file })
        }
        #[cfg(windows)]
        Self::acquire(file, Lock::Shared)
    }

    #[cfg(windows)]
    fn acquire(file: File, mode: Lock) -> io::Result<Self> {
        // Synchronous handles only. The mandatory range is beyond the largest
        // admitted payload, so it cannot block ordinary data reads or writes.
        let file = try_lock(Box::new(file), mode, 1 << 50, 1)?;
        Ok(Self { file })
    }
}

impl Deref for Lease {
    type Target = File;

    fn deref(&self) -> &File {
        &self.file
    }
}
