//! Session-wide file handles for verified, immutable seed payloads.
use super::paths::PayloadPaths;
use std::{
    collections::{HashMap, VecDeque},
    fs::{File, Metadata},
    io,
    os::unix::fs::{FileExt, MetadataExt},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

const SHARDS: usize = 32;
const FILES_PER_SHARD: usize = 16;

#[derive(Default)]
pub(in crate::engine) struct Pool {
    next_seed: AtomicU64,
    shards: [Mutex<VecDeque<Entry>>; SHARDS],
    roots: Mutex<HashMap<(u64, u64), Weak<File>>>,
}
impl Pool {
    fn share_root(&self, root: File) -> io::Result<Arc<File>> {
        let meta = root.metadata()?;
        let key = (meta.dev(), meta.ino());
        let mut roots = self.roots.lock().unwrap();
        if let Some(shared) = roots.get(&key).and_then(Weak::upgrade) {
            return Ok(shared);
        }
        let shared = Arc::new(root);
        roots.insert(key, Arc::downgrade(&shared));
        Ok(shared)
    }
}
struct Entry {
    key: (u64, usize),
    file: Arc<File>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Identity {
    pub(super) fingerprint: [u8; 40],
}
impl Identity {
    pub(super) fn check(self, file: &File) -> io::Result<()> {
        if Self::from_metadata(&file.metadata()?) != self {
            return Err(io::Error::other("payload changed; recheck required"));
        }
        Ok(())
    }
    pub(super) fn from_metadata(m: &Metadata) -> Self {
        let mut fingerprint = [0; 40];
        for (slot, value) in fingerprint.as_chunks_mut::<8>().0.iter_mut().zip([
            m.len().to_le_bytes(),
            m.mtime().to_le_bytes(),
            m.mtime_nsec().to_le_bytes(),
            m.dev().to_le_bytes(),
            m.ino().to_le_bytes(),
        ]) {
            *slot = value;
        }
        Self { fingerprint }
    }
}

pub(super) struct SeedFiles {
    pool: Arc<Pool>,
    seed: u64,
    root: Arc<File>,
    paths: PayloadPaths,
    pub(super) identities: Vec<Option<Identity>>,
}
impl SeedFiles {
    pub(super) fn new(
        pool: Arc<Pool>,
        root: File,
        paths: PayloadPaths,
        identities: Vec<Option<Identity>>,
    ) -> io::Result<Self> {
        let root = pool.share_root(root)?;
        let seed = pool.next_seed.fetch_add(1, Ordering::Relaxed);
        Ok(Self {
            pool,
            seed,
            root,
            paths,
            identities,
        })
    }
    pub(super) fn read(&self, index: usize, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        let Some(identity) = self.identities[index] else {
            return Ok(());
        };
        let key = (self.seed, index);
        let mut shard = self.pool.shards[(self.seed as usize ^ index) % SHARDS]
            .lock()
            .unwrap();
        let entry = if let Some(position) = shard.iter().position(|entry| entry.key == key) {
            shard.remove(position).expect("cached file")
        } else {
            // Evict before opening so reads cannot exceed the descriptor budget.
            if shard.len() == FILES_PER_SHARD {
                shard.pop_front();
            }
            let file = self.paths.open_seed_file(&self.root, index)?;
            super::lock_shared(&file)?;
            if Identity::from_metadata(&file.metadata()?) != identity {
                return Err(io::Error::other("seed payload changed; recheck required"));
            }
            Entry {
                key,
                file: Arc::new(file),
            }
        };
        let file = entry.file.clone();
        shard.push_back(entry);
        drop(shard);
        file.read_exact_at(bytes, offset)
    }
}
impl Drop for SeedFiles {
    fn drop(&mut self) {
        for shard in &self.pool.shards {
            shard
                .lock()
                .unwrap()
                .retain(|entry| entry.key.0 != self.seed);
        }
        if Arc::strong_count(&self.root) == 1 {
            self.pool
                .roots
                .lock()
                .unwrap()
                .retain(|_, weak| weak.strong_count() > 0);
        }
    }
}
