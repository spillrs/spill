//! Verified torrent pieces backed by an S3 destination and a trusted checkpoint.

use super::object::{GuardMode, ObjectStorage, ReadGuard};
use crate::{
    engine::{core::live::Buffered, torrent::telemetry::S3Status},
    protocol::{identity::TorrentIdentity, metainfo::OwnedMetainfo},
};
use std::{
    collections::BTreeMap,
    fmt, io,
    sync::{Arc, Mutex},
};

/// S3 destination. Share one storage client across torrents to share its assembly
/// budget and GET concurrency cap. The prefix must be reserved for spill.
#[derive(Clone, Debug)]
pub struct RemoteDestination {
    pub storage: ObjectStorage,
    pub prefix: String,
    pub persistence: RemotePersistence,
    pub completed_announces: Vec<([u8; 20], bool)>,
}

/// Non-secret checkpoint identity. Restore only against the same destination.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RemoteBinding {
    pub layout_version: u32,
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub info_hash: String,
    pub guard_mode: GuardMode,
}

/// Atomically replace this header and upsert only the changed piece guards.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RemoteHeader {
    pub binding: RemoteBinding,
    /// BitTorrent bit order, including zero spare bits.
    pub verified: Vec<u8>,
}

/// Durable data for a verified, non-padding piece.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RemotePiece {
    pub guard: ReadGuard,
    pub temporary_root: Option<[u8; 32]>,
}

/// Atomically persist the header and changed records. When the third argument
/// is false, discard all temporary roots in the same transaction.
pub type RemoteCommit =
    Arc<dyn Fn(RemoteHeader, BTreeMap<u32, RemotePiece>, bool) -> io::Result<()> + Send + Sync>;
/// Load the current acknowledged checkpoint header, or `None` for a new torrent.
pub type RemoteLoad = Arc<dyn Fn() -> io::Result<Option<RemoteHeader>> + Send + Sync>;
/// Look up one guard in the current acknowledged snapshot.
pub type RemotePieceLookup = Arc<dyn Fn(u32) -> io::Result<Option<RemotePiece>> + Send + Sync>;

/// Stop-safe callbacks, invoked on the blocking pool. `load` returns no header
/// for a new torrent. Guards are read lazily and must come from the same
/// trusted snapshot as the header. Padding-only pieces have no guard.
#[derive(Clone, Default)]
pub struct RemotePersistence {
    pub commit: Option<RemoteCommit>,
    pub load: Option<RemoteLoad>,
    pub piece: Option<RemotePieceLookup>,
}

impl fmt::Debug for RemotePersistence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemotePersistence")
            .field("commit", &self.commit.is_some())
            .field("load", &self.load.is_some())
            .field("piece", &self.piece.is_some())
            .finish()
    }
}

impl RemoteDestination {
    /// Validate resolved metainfo before persisting an add request.
    pub fn validate(&self, meta: &OwnedMetainfo) -> io::Result<()> {
        let required = u64::from(meta.layout().piece_length()).min(meta.layout().total_length());
        let limit = u64::from(self.storage.assembly().bytes / 2);
        if required > limit {
            return Err(input(format!(
                "remote piece exceeds assembly limit: required {required} bytes, configured {limit} bytes"
            )));
        }
        Ok(())
    }

    /// Download every verified piece of a complete remote torrent from S3 into
    /// local files beneath `output_dir`, checking object guards and piece hashes.
    ///
    /// Fails without overwriting existing files. On error or cancellation,
    /// removes any files created during this call.
    pub async fn extract(
        self,
        meta: &OwnedMetainfo,
        output_dir: &std::path::Path,
        mut cancel: tokio::sync::watch::Receiver<bool>,
        mut on_piece: impl FnMut(u32, u32) + Send,
    ) -> io::Result<()> {
        let count = meta.layout().piece_count();
        let remote = Remote::new(self, meta);
        let mut load_job = None;
        let verified = remote.load(count, &mut load_job).await?;
        let have = verified.iter().map(|b| b.count_ones()).sum::<u32>();
        if have != count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("remote torrent is incomplete ({have}/{count} verified pieces)"),
            ));
        }
        if *cancel.borrow() {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }
        std::fs::create_dir_all(output_dir)?;
        let root = std::fs::File::open(output_dir)?;
        let create_meta = meta.clone();
        let storage = tokio::task::spawn_blocking(move || {
            crate::engine::provisioning::create(root, &create_meta, |_| Ok(()), || false)
        })
        .await
        .map_err(io::Error::other)??;
        let binding = storage.binding().clone();
        let storage = Arc::new(storage);
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(*cancel.borrow());
        let mut in_flight = tokio::task::JoinSet::<io::Result<u32>>::new();
        let result: io::Result<()> = async {
            let mut files = crate::engine::core::file_progress::FileProgress::new(
                meta,
                &vec![0u8; count.div_ceil(8) as usize],
            );
            let initial_complete = files.complete();
            if !initial_complete.is_empty() {
                let target = Arc::clone(&storage);
                tokio::task::spawn_blocking(move || {
                    for file in initial_complete {
                        target.finish_file(file)?;
                    }
                    Ok::<(), io::Error>(())
                })
                .await
                .map_err(io::Error::other)??;
            }
            let piece_len = u64::from(meta.layout().piece_length())
                .min(meta.layout().total_length())
                .max(1);
            let concurrency = (u64::from(remote.destination.storage.assembly().bytes) / piece_len)
                .clamp(1, 16) as usize;
            let mut next_piece = 0u32;
            let mut done = 0u32;
            loop {
                while next_piece < count && in_flight.len() < concurrency && !*stop_rx.borrow() {
                    let index = next_piece;
                    next_piece += 1;
                    let data_end = meta.layout().piece_data_end(index).expect("piece extent");
                    if data_end == 0 {
                        let finished_files = files.changed(meta, index);
                        if !finished_files.is_empty() {
                            let target = Arc::clone(&storage);
                            tokio::task::spawn_blocking(move || {
                                for file in finished_files {
                                    target.finish_file(file)?;
                                }
                                Ok::<(), io::Error>(())
                            })
                            .await
                            .map_err(io::Error::other)??;
                        }
                        done += 1;
                        on_piece(done, count);
                        continue;
                    }
                    let range = meta.layout().piece_range(index).expect("piece");
                    let full_len = range.end - range.start;
                    let get = remote.read(index, 0, data_end, data_end, false, stop_rx.clone());
                    let target = Arc::clone(&storage);
                    let piece_meta = meta.clone();
                    let stop = stop_rx.clone();
                    in_flight.spawn(async move {
                        let bytes = get.await?;
                        if *stop.borrow() {
                            return Err(io::Error::from(io::ErrorKind::Interrupted));
                        }
                        tokio::task::spawn_blocking(move || {
                            if !verify_piece(&piece_meta, index, &bytes, full_len)? {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!("S3 piece {index} failed hash verification"),
                                ));
                            }
                            let block = crate::engine::core::SharedBlock::from_shared(
                                Arc::new(bytes),
                                0..data_end as usize,
                            );
                            target.write_batch(vec![(index, 0, block)])?;
                            Ok(index)
                        })
                        .await
                        .map_err(io::Error::other)?
                    });
                }
                if in_flight.is_empty() {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = cancel.wait_for(|&c| c), if !*stop_rx.borrow() => {
                        stop_tx.send_replace(true);
                        return Err(io::Error::from(io::ErrorKind::Interrupted));
                    }
                    Some(finished) = in_flight.join_next() => {
                        let index = finished.map_err(io::Error::other)??;
                        let finished_files = files.changed(meta, index);
                        if !finished_files.is_empty() {
                            let target = Arc::clone(&storage);
                            tokio::task::spawn_blocking(move || {
                                for file in finished_files {
                                    target.finish_file(file)?;
                                }
                                Ok::<(), io::Error>(())
                            })
                            .await
                            .map_err(io::Error::other)??;
                        }
                        done += 1;
                        on_piece(done, count);
                    }
                }
            }
            let target = Arc::clone(&storage);
            let files = 0..meta.layout().files().len();
            tokio::task::spawn_blocking(move || target.sync_data(files))
                .await
                .map_err(io::Error::other)??;
            Ok(())
        }
        .await;
        if result.is_err() {
            stop_tx.send_replace(true);
            while in_flight.join_next().await.is_some() {}
        }
        drop(storage);
        if result.is_err() {
            let dir = output_dir.to_path_buf();
            let _ = tokio::task::spawn_blocking(move || {
                crate::engine::provisioning::remove(&dir, &binding)
            })
            .await;
        }
        result
    }
}

fn verify_piece(meta: &OwnedMetainfo, index: u32, data: &[u8], full_len: u64) -> io::Result<bool> {
    const ZERO: [u8; 16_384] = [0; 16_384];
    let mut hasher = crate::protocol::metainfo::hash::PieceHasher::new(meta, index);
    hasher.update(data);
    let mut padding = full_len - data.len() as u64;
    while padding != 0 {
        let take = padding.min(ZERO.len() as u64) as usize;
        hasher.update(&ZERO[..take]);
        padding -= take as u64;
    }
    hasher
        .finish()
        .map(|(passed, _)| passed)
        .map_err(|error| crate::engine::profile::AdmissionError::Metainfo(error).into())
}

pub(in crate::engine) struct Remote {
    destination: RemoteDestination,
    binding: RemoteBinding,
    persistence: Arc<RemotePersistence>,
    deltas: BTreeMap<u32, RemotePiece>,
    pub(super) stats: Arc<Mutex<S3Status>>,
}

pub(super) enum UploadOutcome {
    Canceled,
    Failed,
    Verified(Option<RemotePiece>),
}

impl Remote {
    pub(in crate::engine) fn new(mut destination: RemoteDestination, meta: &OwnedMetainfo) -> Self {
        let binding = RemoteBinding {
            layout_version: 1,
            endpoint: destination.storage.endpoint().to_owned(),
            bucket: destination.storage.bucket().to_owned(),
            prefix: destination.prefix.trim_matches('/').to_owned(),
            info_hash: match meta.info_hash() {
                TorrentIdentity::V1(v1) => v1.to_string(),
                TorrentIdentity::V2(v2) => format!("v2-{v2}"),
                TorrentIdentity::Hybrid(v1, v2) => format!("hybrid-{v1}-{v2}"),
            },
            guard_mode: destination.storage.mode(),
        };
        let persistence = Arc::new(std::mem::take(&mut destination.persistence));
        Self {
            destination,
            binding,
            persistence,
            deltas: BTreeMap::new(),
            stats: Arc::default(),
        }
    }

    pub(super) async fn load(
        &self,
        count: u32,
        job: &mut Option<tokio::task::JoinHandle<io::Result<Vec<u8>>>>,
    ) -> io::Result<Vec<u8>> {
        let persistence = self.persistence.clone();
        let binding = self.binding.clone();
        crate::engine::run_blocking(job, move || {
            let bytes = count.div_ceil(8) as usize;
            let Some(header) = persistence.load.as_ref().expect("remote load")()? else {
                return Ok(vec![0; bytes]);
            };
            if header.binding != binding
                || header.verified.len() != bytes
                || (!count.is_multiple_of(8)
                    && header.verified[bytes - 1] & (0xff >> (count % 8)) != 0)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid remote checkpoint binding or bitmap",
                ));
            }
            Ok(header.verified)
        })
        .await
    }

    pub(super) async fn save(
        &mut self,
        verified: &[u8],
        retain_piece_roots: bool,
        job: &mut Option<tokio::task::JoinHandle<io::Result<()>>>,
    ) -> io::Result<()> {
        let persistence = self.persistence.clone();
        let header = RemoteHeader {
            binding: self.binding.clone(),
            verified: verified.to_vec(),
        };
        let deltas = self.deltas.clone();
        let result = crate::engine::run_blocking(job, move || {
            persistence.commit.as_ref().expect("remote commit")(header, deltas, retain_piece_roots)
        })
        .await;
        if result.is_ok() {
            self.deltas.clear();
        }
        result
    }

    pub(super) fn record(&mut self, index: u32, record: Option<RemotePiece>) {
        if let Some(record) = record {
            self.destination
                .storage
                .cache_guard(self.key(index), record.guard.clone());
            self.deltas.insert(index, record);
        }
    }

    pub(super) fn root_lookup(&self) -> impl Fn(u32) -> io::Result<[u8; 32]> + use<> {
        let persistence = self.persistence.clone();
        move |index| {
            persistence.piece.as_ref().expect("remote piece lookup")(index)?
                .and_then(|piece| piece.temporary_root)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "remote hybrid piece root missing",
                    )
                })
        }
    }

    pub(super) fn needs_checkpoint(&self) -> bool {
        self.deltas.len() >= 1024
    }

    pub(super) fn budget(&self) -> Arc<super::assembly::Budget> {
        self.destination.storage.assembly().clone()
    }

    pub(super) fn read_window(&self) -> usize {
        self.destination.storage.read_window()
    }

    pub(super) fn proof_budget(&self) -> Arc<tokio::sync::Semaphore> {
        self.destination.storage.proof_bytes().clone()
    }

    pub(super) fn upload(
        &self,
        index: u32,
        meta: OwnedMetainfo,
        buffered: Buffered,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> impl Future<Output = io::Result<(u32, UploadOutcome)>> + use<> {
        let client = self.destination.storage.clone();
        let key = self.key(index);
        let stats = self.stats.clone();
        async move {
            let body = tokio::task::spawn_blocking(move || {
                let end = meta.layout().piece_data_end(index).expect("piece extent");
                buffered.verified_prefix(&meta, index, end)
            })
            .await
            .map_err(io::Error::other)??;
            if *cancel.borrow() {
                return Ok((index, UploadOutcome::Canceled));
            }
            let Some(body) = body else {
                return Ok((index, UploadOutcome::Failed));
            };
            let guard = if body.bytes.is_empty() {
                None
            } else {
                match client.put(&key, body.bytes, &stats, cancel.clone()).await {
                    Ok(guard) => Some(RemotePiece {
                        guard,
                        temporary_root: body.temporary_root,
                    }),
                    Err(error)
                        if error.kind() == io::ErrorKind::Interrupted && *cancel.borrow() =>
                    {
                        return Ok((index, UploadOutcome::Canceled));
                    }
                    Err(error) => return Err(error),
                }
            };
            Ok((index, UploadOutcome::Verified(guard)))
        }
    }

    pub(super) fn read(
        &self,
        index: u32,
        offset: u32,
        length: u32,
        end: u32,
        proof: bool,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> impl Future<Output = io::Result<Vec<u8>>> + use<> {
        let client = self.destination.storage.clone();
        let key = self.key(index);
        let stats = self.stats.clone();
        let pending = self
            .deltas
            .get(&index)
            .map(|piece| piece.guard.clone())
            .or_else(|| client.cached_guard(&key));
        let persistence = self.persistence.clone();
        async move {
            if offset >= end {
                return Ok(vec![0; length as usize]);
            }
            let guard = match pending {
                Some(guard) => guard,
                None => {
                    let guard = tokio::task::spawn_blocking(move || {
                        persistence.piece.as_ref().expect("remote piece lookup")(index)
                    })
                    .await
                    .map_err(io::Error::other)??
                    .map(|piece| piece.guard)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "remote piece guard missing")
                    })?;
                    client.cache_guard(key.clone(), guard.clone());
                    guard
                }
            };
            if *cancel.borrow() {
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let mut bytes = tokio::select! {
                biased;
                _ = cancel.wait_for(|&canceled| canceled) => {
                    return Err(io::Error::from(io::ErrorKind::Interrupted));
                }
                result = client.get(
                    &key,
                    &guard,
                    end,
                    offset..offset + length.min(end - offset),
                    &stats,
                    proof,
                ) => result?,
            };
            bytes.resize(length as usize, 0);
            Ok(bytes)
        }
    }

    fn key(&self, index: u32) -> String {
        let prefix = &self.binding.prefix;
        let slash = if prefix.is_empty() { "" } else { "/" };
        format!(
            "{prefix}{slash}pieces/v1/{}/{index}",
            self.binding.info_hash
        )
    }
}

fn input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}
