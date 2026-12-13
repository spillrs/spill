//! Session-wide file handles for verified, immutable seed payloads.
use super::{
    Lease,
    file_id::{self, Identity},
    io_at,
    paths::PayloadPaths,
};
use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    io,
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
        let key = file_id::file_id(&root)?;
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
    file: Arc<Lease>,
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
            let file = Lease::shared(self.paths.open_seed_file(&self.root, index)?)?;
            if Identity::from_file(&file)? != identity {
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
        io_at::read_exact(&file, bytes, offset)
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
