//! One file-storage-owning task and a byte-bounded block queue. Commands run to
//! completion even if their observers disappear. Closing then joining drains I/O.
use crate::engine::core::file_progress::FileProgress;

use crate::engine::profile::{AdmissionError, MAX_UPLOAD_READS, Profile};
use crate::engine::torrent::{Persistence, telemetry::StorageStatus};
use crate::engine::{
    bitfield::{clear, has, set},
    core::{
        ConnectionId, SharedBlock,
        live::{self, Epoch},
    },
    provisioning::FileStorage,
};
use crate::protocol::{
    merkle,
    metainfo::{
        FileKind, OwnedMetainfo, PieceVerification,
        hash::{PieceAccumulator, PieceHasher},
    },
    peer::hash::HashRequest,
    resume,
};
use std::{
    collections::{BTreeMap, HashMap},
    io,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::{Mutex, Notify, Semaphore, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
};
use tracing::Instrument;

mod object_writer;

pub(in crate::engine) enum Storage {
    Local(Arc<FileStorage>, Recovery),
    Remote(Box<super::remote::Remote>),
}

pub(in crate::engine) enum Recovery {
    Full,
    Resume(Vec<u8>),
    Scan(Vec<u32>),
}

// Preserve two-way write/hash overlap for common pieces without letting the
// metainfo's admitted piece size determine each job's allocation.
const MAX_BUFFERED_HASH_BYTES: usize = 4 * 1024 * 1024;
pub(in crate::engine) const RECHECK_CONCURRENCY: usize = 4;
const MAX_SYNC_JOBS: usize = 16;
pub(in crate::engine) const UPLOAD_READ_CONCURRENCY: usize = 128;

enum ReadResult {
    Block {
        index: u32,
        offset: u32,
        length: u32,
        bytes: io::Result<Vec<u8>>,
    },
    Leaves {
        id: ConnectionId,
        request: HashRequest,
        leaves: io::Result<Vec<[u8; 32]>>,
    },
}
enum Command {
    Write(u32, u32, Arc<Epoch>, SharedBlock),
    Hash(u32, Arc<Epoch>),
    Hashed(u32, bool),
    Read(u32, u32, u32),
    Leaves(ConnectionId, HashRequest, u32),
    ReadDone(ReadResult),
    Flush,
}
pub(in crate::engine) enum Output {
    Written(Vec<u32>),
    Hashed {
        index: u32,
        verified: bool,
    },
    Read {
        index: u32,
        offset: u32,
        length: u32,
        block: Option<SharedBlock>,
    },
    Leaves {
        id: ConnectionId,
        request: HashRequest,
        leaves: Vec<[u8; 32]>,
    },
    Flushed,
    Error(io::Error),
}
#[derive(Default)]
struct Jobs {
    inline: Option<JoinHandle<io::Result<()>>>,
    fingerprint: Option<JoinHandle<io::Result<Vec<u8>>>>,
    changed: Option<JoinHandle<io::Result<Vec<u32>>>>,
    seed_storage: Option<JoinHandle<io::Result<FileStorage>>>,
    layers: Option<JoinHandle<io::Result<Option<OwnedMetainfo>>>>,
    recovery: JoinSet<(u32, io::Result<Option<bool>>)>,
    syncs: JoinSet<io::Result<()>>,
    hashes: JoinSet<io::Result<(u32, bool)>>,
    reads: JoinSet<ReadResult>,
}
impl Jobs {
    async fn drain(&mut self) -> io::Result<()> {
        let mut result = crate::engine::join_blocking(&mut self.inline).await;
        result = result.and(crate::engine::join_blocking(&mut self.fingerprint).await);
        result = result.and(crate::engine::join_blocking(&mut self.changed).await);
        result = result.and(crate::engine::join_blocking(&mut self.seed_storage).await);
        result = result.and(crate::engine::join_blocking(&mut self.layers).await);
        while let Some(job) = self.syncs.join_next().await {
            result = result.and(job.map_err(io::Error::other).and_then(|r| r));
        }
        while let Some(job) = self.recovery.join_next().await {
            result = result.and(job.map_err(io::Error::other).and_then(
                |(_, passed)| match passed {
                    Err(e)
                        if !matches!(
                            e.kind(),
                            io::ErrorKind::UnexpectedEof | io::ErrorKind::NotFound
                        ) =>
                    {
                        Err(e)
                    }
                    _ => Ok(()),
                },
            ));
        }
        while let Some(job) = self.hashes.join_next().await {
            result = result.and(job.map_err(io::Error::other).and_then(|r| r).map(|_| ()));
        }
        while let Some(job) = self.reads.join_next().await {
            result = result.and(job.map_err(io::Error::other).and_then(|read| match read {
                ReadResult::Block { bytes, .. } => bytes.map(|_| ()),
                ReadResult::Leaves { leaves, .. } => leaves.map(|_| ()),
            }));
        }
        result
    }
}
pub(in crate::engine) struct Writer {
    commands: Option<mpsc::Sender<Command>>,
    outputs: mpsc::Receiver<Output>,
    ready: Option<oneshot::Receiver<io::Result<Vec<u8>>>>,
    task: Option<JoinHandle<io::Result<()>>>,
    error: Option<Arc<io::Error>>,
    jobs: Arc<Mutex<Jobs>>,
    pending: usize,
    epochs: HashMap<u32, Arc<Epoch>>,
    pub(in crate::engine) assembly: Option<(Arc<super::assembly::Budget>, usize)>,
    cancel_recovery: Arc<AtomicBool>,
    cancel_tx: watch::Sender<bool>,
    cancel_changed: Arc<Notify>,
    capacity_changed: Arc<Notify>,
    observation: Arc<StdMutex<StorageStatus>>,
    s3_stats: Option<Arc<StdMutex<crate::engine::torrent::telemetry::S3Status>>>,
}
impl Writer {
    pub(in crate::engine) fn spawn(
        storage: Storage,
        mut meta: OwnedMetainfo,
        profile: Profile,
        persistence: Persistence,
        rechecks: Arc<Semaphore>,
        upload_reads: Arc<Semaphore>,
    ) -> Self {
        let capacity = profile.write_queue_bytes / crate::engine::profile::BLOCK_LEN as usize;
        let (commands, mut incoming) = mpsc::channel(capacity);
        let (results, outputs) = mpsc::channel(8);
        let (ready_tx, ready) = oneshot::channel();
        let cancel_recovery = Arc::new(AtomicBool::new(false));
        let canceled = cancel_recovery.clone();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let worker_cancel_tx = cancel_tx.clone();
        let cancel_changed = Arc::new(Notify::new());
        let cancel_notify = cancel_changed.clone();
        let capacity_changed = Arc::new(Notify::new());
        let changed = capacity_changed.clone();
        let assembly = match &storage {
            Storage::Local(..) => None,
            Storage::Remote(remote) => Some((remote.budget(), remote.read_window())),
        };
        let s3_stats = match &storage {
            Storage::Local(..) => None,
            Storage::Remote(remote) => Some(remote.stats.clone()),
        };
        let jobs = Arc::new(Mutex::new(Jobs::default()));
        let worker_jobs = jobs.clone();
        let observation = Arc::new(StdMutex::new(StorageStatus {
            operation: "recovery",
            since: tokio::time::Instant::now().into_std(),
            hashes_in_flight: 0,
            reads_in_flight: 0,
            s3: None,
        }));
        let observed = observation.clone();
        let task = tokio::spawn(async move {
            // The handle retains these jobs if this worker unwinds.
            let mut jobs = worker_jobs.lock().await;
            let mut result: io::Result<()> = match storage {
                Storage::Remote(remote) => {
                    object_writer::run(
                        *remote,
                        meta,
                        persistence.resolved.expect("writer metadata acknowledgement"),
                        &mut jobs,
                        object_writer::Channels {
                            incoming: &mut incoming,
                            results: &results,
                            ready: ready_tx,
                            canceled: &canceled,
                            cancel_tx: &worker_cancel_tx,
                            cancel_rx: cancel_rx.clone(),
                            cancel_notify: &cancel_notify,
                            changed: &changed,
                            observed: &observed,
                        },
                    )
                    .await
                }
                Storage::Local(mut storage, recovery) => async {
                    let checkpoint: Arc<dyn Fn(Vec<u8>) -> io::Result<()> + Send + Sync> =
                        persistence.checkpoint.expect("writer checkpoint").into();
                    let resolved: Arc<dyn Fn(OwnedMetainfo) -> io::Result<()> + Send + Sync> =
                        persistence
                            .resolved
                            .expect("writer metadata acknowledgement")
                            .into();
                let Some(mut progress) = recover(
                    &storage, &meta, recovery, (&canceled, cancel_rx.clone()), &rechecks, &mut jobs, &observed,
                ).await? else {
                    // Do not checkpoint a partial scan: unchecked candidates must
                    // remain subject to the previous fingerprint on the next run.
                    return Ok(());
                };
                let mut files = FileProgress::new(&meta, &progress.verified);
                if !storage.is_read_only() {
                    let complete = files.complete();
                    if !complete.is_empty() {
                        let destination = storage.clone();
                        let stop = canceled.clone();
                        operation(&observed, "finish_file");
                        crate::engine::run_blocking(&mut jobs.inline, move || {
                            for index in complete {
                                if stop.load(Ordering::Relaxed) {
                                    return Ok(());
                                }
                                destination.finish_file(index)?;
                            }
                            Ok(())
                        })
                        .await?;
                        if canceled.load(Ordering::Relaxed) {
                            return Ok(());
                        }
                    }
                }
                if storage.is_read_only()
                    && storage.has_seed_pool()
                    && progress.verified.iter().map(|b| b.count_ones()).sum::<u32>() == meta.layout().piece_count()
                {
                    let mut seed = Arc::into_inner(storage).expect("recovery jobs joined");
                    operation(&observed, "seed_file_pool");
                    storage = Arc::new(crate::engine::run_blocking(&mut jobs.seed_storage, move || {
                        seed.pool_seed_files()?;
                        Ok(seed)
                    }).await?);
                }
                let Jobs { inline, fingerprint, hashes, reads, layers, seed_storage, syncs, .. } = &mut *jobs;
                let mut live = live::Live::new(&meta);
                let mut pool_pending = false;
                let _ = ready_tx.send(Ok(progress.verified.clone()));
                let mut save_due: Option<tokio::time::Instant> = None;
                let mut closing = false;
                let mut pending_hash = None;
                let mut pending_read = None;
                let mut pending_command = None;
                loop {
                    if progress.dirty {
                        save_due.get_or_insert_with(|| {
                            tokio::time::Instant::now() + crate::engine::profile::RESUME_INTERVAL
                        });
                    } else {
                        save_due = None;
                    }
                    {
                        let mut status = observed.lock().unwrap();
                        status.hashes_in_flight = hashes.len();
                        status.reads_in_flight = reads.len();
                    }
                    operation(&observed, if layers.is_some() { "layers" } else if !hashes.is_empty() { "hash" } else if !reads.is_empty() { "read" } else { "idle" });
                    if closing && hashes.is_empty() && reads.is_empty() { break; }
                    if pool_pending
                        && storage.has_seed_pool()
                        && hashes.is_empty()
                        && reads.is_empty()
                        && layers.is_none()
                        && Arc::strong_count(&storage) == 1
                    {
                        pool_pending = false;
                        let mut seed = Arc::into_inner(storage).expect("unique completed storage");
                        operation(&observed, "seed_file_pool");
                        storage = Arc::new(
                            crate::engine::run_blocking(seed_storage, move || {
                                seed.pool_seed_files()?;
                                Ok(seed)
                            })
                            .await?,
                        );
                    }
                    let command = tokio::select! {
                        biased;
                        result = async { layers.as_mut().expect("layer job").await }, if layers.is_some() => {
                            layers.take();
                            if let Some(complete) = result.map_err(io::Error::other)?? {
                                let callback = resolved.clone();
                                let published = complete.clone();
                                operation(&observed, "metadata_checkpoint");
                                crate::engine::run_blocking(inline, move || callback(published)).await?;
                                meta = complete;
                                save(&storage, &meta, &progress, &checkpoint, fingerprint, inline, &observed).await?;
                                progress.dirty = false;
                            }
                            continue;
                        },
                        result = hashes.join_next(), if !hashes.is_empty() => {
                            let (index, passed) = result.expect("hash job").map_err(io::Error::other)??;
                            Command::Hashed(index, passed)
                        },
                        result = reads.join_next(), if !reads.is_empty() => {
                            Command::ReadDone(result.expect("read job").map_err(io::Error::other)?)
                        },
                        _ = async {
                            tokio::time::sleep_until(save_due.expect("dirty save deadline")).await
                        }, if save_due.is_some() => {
                            save(&storage, &meta, &progress, &checkpoint, fingerprint, inline, &observed).await?;
                            progress.dirty = false;
                            save_due = None;
                            continue;
                        }
                        () = async {}, if pending_hash.is_some() && hashes.len() < 2 => {
                            let (index, epoch) = pending_hash.take().expect("pending hash");
                            Command::Hash(index, epoch)
                        }
                        () = async {}, if pending_read.is_some() && reads.len() < MAX_UPLOAD_READS => {
                            pending_read.take().expect("pending read")
                        }
                        () = async {}, if pending_command.is_some() && pending_hash.is_none() && pending_read.is_none() => {
                            pending_command.take().expect("batched command")
                        }
                        command = incoming.recv(), if !closing && pending_hash.is_none() && pending_read.is_none() => match command {
                            Some(command) => { changed.notify_one(); command },
                            None => { closing = true; continue; }
                        },
                    };
                    live.prune();
                    operation(&observed, match &command {
                        Command::Write(..) => "write",
                        Command::Hash(..) => "hash",
                        Command::Hashed(..) => "finish_file",
                        Command::Read(..) | Command::ReadDone(..) => "read",
                        Command::Leaves(..) => "leaves",
                        Command::Flush => "sync",
                    });
                    let output = match command {
                        Command::Write(index, offset, epoch, bytes) => {
                            let mut blocks = vec![(index, offset, epoch, bytes)];
                            while blocks.len() < capacity.min(64) {
                                match incoming.try_recv() {
                                    Ok(Command::Write(index, offset, epoch, bytes)) => blocks.push((index, offset, epoch, bytes)),
                                    Ok(command) => { pending_command = Some(command); break; }
                                    Err(_) => break,
                                }
                            }
                            changed.notify_one();
                            let writes = blocks.iter().map(|(index, offset, _, bytes)| (*index, *offset, bytes.clone())).collect();
                            let destination = storage.clone();
                            crate::engine::run_blocking(inline, move || destination.write_batch(writes)).await?;
                            progress.synced = false;
                            // Retain only successfully written blocks; Hash is a
                            // FIFO barrier behind all writes of this attempt.
                            let mut written = Vec::with_capacity(blocks.len());
                            for (index, offset, epoch, bytes) in blocks {
                                written.push(index);
                                live.record(&meta, index, offset, &epoch, bytes);
                            }
                            progress.dirty = true;
                            Some(Output::Written(written))
                        }
                        Command::Hash(index, epoch) if hashes.len() == 2 => {
                            // Preserve FIFO without buffering a third hash. Writes
                            // ahead of this command can run with both hash jobs.
                            pending_hash = Some((index, epoch));
                            None
                        }
                        Command::Hash(index, epoch) => {
                            let range = meta.layout().piece_range(index)
                                .ok_or_else(|| io::Error::other("invalid hash piece"))?;
                            let len = if meta.info_hash().v1().is_none() {
                                meta.layout().piece_data_end(index).expect("v2 piece data") as usize
                            } else {
                                (range.end - range.start) as usize
                            };
                            if let Some(buffered) = live.take(&meta, index, &epoch) {
                                let metainfo = meta.clone();
                                hashes.spawn_blocking(move || Ok::<_, io::Error>((index, buffered.digest(&metainfo, index)?)));
                            } else if len <= MAX_BUFFERED_HASH_BYTES {
                                live.discard(index);
                                let source = storage.clone();
                                let mut hash = PieceHasher::new(&meta, index);
                                hashes.spawn_blocking(move || {
                                    let bytes = source.read(index, 0, len)?;
                                    hash.update(&bytes);
                                    Ok((index, hash.finish().map_err(AdmissionError::Metainfo)?.0))
                                });
                            } else {
                                live.discard(index);
                                let source = storage.clone();
                                let metainfo = meta.clone();
                                hashes.spawn_blocking(move || {
                                    let hash = fold_piece(&source, &metainfo, index, crate::engine::profile::HASH_CHUNK_LEN, None)?
                                        .expect("joined download hash");
                                    Ok((index, hash.finish().map_err(AdmissionError::Metainfo)?.0))
                                });
                            }
                            None
                        }
                        Command::Hashed(index, passed) => {
                            live.complete(index);
                            if passed && !has(&progress.verified, index) {
                                set(&mut progress.verified, index);
                                let complete = files.changed(&meta, index);
                                if !complete.is_empty() {
                                    let storage = storage.clone();
                                    crate::engine::run_blocking(inline, move || {
                                        complete.into_iter().try_for_each(|file| storage.finish_file(file))
                                    }).await?;
                                }
                            }
                            progress.dirty = true;
                            Some(Output::Hashed { index, verified: passed })
                        }
                        command @ (Command::Read(..) | Command::Leaves(..)) if reads.len() == MAX_UPLOAD_READS => {
                            pending_read = Some(command);
                            None
                        }
                        Command::Read(index, offset, length) => {
                            if meta.layout().piece_range(index).is_some_and(|r| {
                                length != 0 && u64::from(offset) + u64::from(length) <= r.end - r.start
                            }) && has(&progress.verified, index) {
                                let storage = storage.clone();
                                let upload_reads = upload_reads.clone();
                                reads.spawn(async move {
                                    let _permit = upload_reads
                                        .acquire_owned()
                                        .await
                                        .expect("open upload read budget");
                                    let bytes = tokio::task::spawn_blocking(move || {
                                        storage.read(index, offset, length as usize)
                                    })
                                    .await
                                    .map_err(io::Error::other)
                                    .and_then(|r| r);
                                    ReadResult::Block {
                                        index,
                                        offset,
                                        length,
                                        bytes,
                                    }
                                });
                                continue;
                            }
                            // Availability may change while uploads are queued.
                            tracing::trace!(index, offset, length, "upload_read_rejected");
                            Some(Output::Read { index, offset, length, block: None })
                        }
                        Command::ReadDone(ReadResult::Block { index, offset, length, bytes }) => {
                            let block = SharedBlock::from_shared(Arc::new(bytes?), 0..length as usize);
                            Some(Output::Read { index, offset, length, block: Some(block) })
                        }
                        Command::Leaves(id, request, piece) => {
                            assert!(has(&progress.verified, piece), "verified leaf read");
                            let source = storage.clone();
                            let metainfo = meta.clone();
                            let upload_reads = upload_reads.clone();
                            reads.spawn(async move {
                                let _permit = upload_reads
                                    .acquire_owned()
                                    .await
                                    .expect("open upload read budget");
                                let leaves = tokio::task::spawn_blocking(move || {
                                    let length = metainfo
                                        .layout()
                                        .piece_data_end(piece)
                                        .expect("leaf piece data")
                                        as usize;
                                    let mut leaves = Vec::new();
                                    for offset in
                                        (0..length).step_by(crate::engine::profile::HASH_CHUNK_LEN)
                                    {
                                        let count = crate::engine::profile::HASH_CHUNK_LEN
                                            .min(length - offset);
                                        let bytes = source.read(piece, offset as u32, count)?;
                                        leaves.extend(
                                            bytes
                                                .chunks(crate::protocol::merkle::BLOCK_LENGTH)
                                                .map(crate::protocol::merkle::block_hash),
                                        );
                                    }
                                    Ok(validate_leaves(&metainfo, piece, leaves))
                                })
                                .await
                                .map_err(io::Error::other)
                                .and_then(|r| r);
                                ReadResult::Leaves {
                                    id,
                                    request,
                                    leaves,
                                }
                            });
                            None
                        }
                        Command::ReadDone(ReadResult::Leaves { id, request, leaves }) => {
                            Some(Output::Leaves { id, request, leaves: leaves? })
                        }
                        Command::Flush => {
                            // The core sends this once at wanted completion, after
                            // all required write/hash results. Publish completion
                            // only after payload data is durable and resume is saved.
                            let complete = progress.verified.iter().map(|b| b.count_ones()).sum::<u32>()
                                == meta.layout().piece_count();
                            if !storage.is_read_only() && !progress.synced {
                                sync_payload(&storage, &meta, syncs, &rechecks).await?;
                                progress.synced = complete;
                            }
                            save(&storage, &meta, &progress, &checkpoint, fingerprint, inline, &observed).await?;
                            progress.dirty = false;
                            start_layers(&storage, &meta, &progress.verified, layers, &rechecks, &canceled, &cancel_rx);
                            if storage.has_seed_pool() && complete {
                                pool_pending = true;
                            }
                            Some(Output::Flushed)
                        }
                    };
                    if let Some(output) = output {
                        operation(&observed, "publish");
                        let _ = results.send(output).await;
                    }
                }
                save(&storage, &meta, &progress, &checkpoint, fingerprint, inline, &observed).await?;
                Ok(())
            }
            .await,
            };
            if let Err(error) = &result {
                let operation = observed.lock().unwrap().operation;
                tracing::debug!(operation, %error, "storage_failed");
            }
            canceled.store(true, Ordering::Relaxed);
            worker_cancel_tx.send_replace(true);
            operation(&observed, "drain");
            let drained = jobs.drain().await;
            if let Err(error) = &drained {
                tracing::debug!(operation = "drain", %error, "storage_failed");
            }
            result = result.and(drained);
            {
                let mut status = observed.lock().unwrap();
                status.hashes_in_flight = 0;
                status.reads_in_flight = 0;
            }
            operation(&observed, if result.is_ok() { "stopped" } else { "failed" });
            changed.notify_one();
            match result {
                Ok(()) => Ok(()),
                Err(e) => {
                    let error = Arc::new(e);
                    let _ = results
                        .send(Output::Error(io::Error::new(error.kind(), error.clone())))
                        .await;
                    Err(io::Error::new(error.kind(), error))
                }
            }
        }.instrument(tracing::Span::current()));
        Self {
            commands: Some(commands),
            outputs,
            ready: Some(ready),
            task: Some(task),
            error: None,
            jobs,
            pending: 0,
            epochs: HashMap::new(),
            assembly,
            cancel_recovery,
            cancel_tx,
            cancel_changed,
            capacity_changed,
            observation,
            s3_stats,
        }
    }
    pub(in crate::engine) fn snapshot(&self) -> StorageStatus {
        let status = *self.observation.lock().unwrap();
        StorageStatus {
            s3: self.s3_stats.as_ref().map(|stats| *stats.lock().unwrap()),
            ..status
        }
    }
    pub(in crate::engine) async fn ready(&mut self) -> io::Result<Vec<u8>> {
        if let Some(ready) = self.ready.as_mut() {
            let result = ready.await;
            self.ready = None;
            if let Ok(result) = result {
                return result;
            }
        }
        match self.next().await {
            Err(error) => Err(error),
            Ok(_) => Err(io::Error::other("storage startup failed")),
        }
    }
    pub(in crate::engine) fn capacity(&self) -> usize {
        self.commands.as_ref().map_or(0, mpsc::Sender::capacity)
    }
    pub(in crate::engine) fn healthy(&self) -> bool {
        self.commands
            .as_ref()
            .is_some_and(|commands| !commands.is_closed())
    }
    pub(in crate::engine) fn has_job(&self) -> bool {
        self.pending != 0
    }
    fn enqueue(&mut self, command: Command, response: bool) -> io::Result<()> {
        let sender = self
            .commands
            .as_ref()
            .ok_or_else(|| io::Error::other("writer stopped"))?;
        match sender.try_send(command) {
            Ok(()) => {
                self.pending += usize::from(response);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Closed(_)) => Err(io::Error::other("writer failed")),
            Err(mpsc::error::TrySendError::Full(_)) => {
                unreachable!("core writer queue reservation");
            }
        }
    }
    pub(in crate::engine) fn reserve_epoch(
        &mut self,
        index: u32,
        assembly: Arc<super::assembly::Reservation>,
    ) {
        self.epochs.entry(index).or_insert_with(|| {
            Arc::new(Epoch {
                assembly: Some(assembly),
            })
        });
    }
    pub(in crate::engine) fn write_shared(
        &mut self,
        index: u32,
        offset: u32,
        bytes: SharedBlock,
    ) -> io::Result<()> {
        let epoch = self.epochs.entry(index).or_default().clone();
        self.enqueue(Command::Write(index, offset, epoch, bytes), true)
    }
    pub(in crate::engine) fn discard(&mut self, index: u32) {
        self.epochs.remove(&index);
        if self.assembly.is_some() {
            self.cancel_changed.notify_one();
        }
    }
    pub(in crate::engine) fn hash(&mut self, index: u32) -> io::Result<()> {
        let epoch = self.epochs.entry(index).or_default().clone();
        self.enqueue(Command::Hash(index, epoch), true)
    }
    pub(in crate::engine) fn read(
        &mut self,
        index: u32,
        offset: u32,
        length: u32,
    ) -> io::Result<()> {
        self.enqueue(Command::Read(index, offset, length), true)
    }
    pub(in crate::engine) fn leaves(
        &mut self,
        id: ConnectionId,
        request: HashRequest,
        piece: u32,
    ) -> io::Result<()> {
        self.enqueue(Command::Leaves(id, request, piece), true)
    }
    pub(in crate::engine) fn flush(&mut self) -> io::Result<()> {
        self.enqueue(Command::Flush, true)
    }
    pub(in crate::engine) fn capacity_changed(&self) -> Arc<Notify> {
        self.capacity_changed.clone()
    }
    pub(in crate::engine) async fn next(&mut self) -> io::Result<Output> {
        let output = self
            .outputs
            .recv()
            .await
            .ok_or_else(|| io::Error::other("writer output closed"))?;
        if let Output::Error(e) = output {
            return Err(e);
        }
        if let Output::Hashed { index, .. } = &output {
            self.epochs.remove(index);
        }
        let completed = match &output {
            Output::Written(blocks) => blocks.len(),
            _ => 1,
        };
        assert!(self.pending >= completed, "writer response count");
        self.pending -= completed;
        Ok(output)
    }
    pub(in crate::engine) async fn shutdown(&mut self) -> io::Result<()> {
        self.cancel_recovery.store(true, Ordering::Relaxed);
        self.cancel_tx.send_replace(true);
        self.cancel_changed.notify_one();
        self.commands.take();
        self.outputs.close();
        if let Some(task) = &mut self.task {
            let result = task.await.map_err(io::Error::other).and_then(|r| r);
            self.task = None;
            self.error = result.err().map(Arc::new);
        }
        let drained = self.jobs.lock().await.drain().await;
        if self.error.is_none() {
            self.error = drained.err().map(Arc::new);
        }
        self.error
            .as_ref()
            .map_or(Ok(()), |e| Err(io::Error::new(e.kind(), e.clone())))
    }
}
fn operation(observation: &StdMutex<StorageStatus>, name: &'static str) {
    let mut status = observation.lock().unwrap();
    if status.operation != name {
        status.operation = name;
        status.since = tokio::time::Instant::now().into_std();
    }
}
fn validate_leaves(meta: &OwnedMetainfo, piece: u32, mut leaves: Vec<[u8; 32]>) -> Vec<[u8; 32]> {
    let commitment = match meta.verification(piece).expect("piece verification") {
        PieceVerification::V2(v2) | PieceVerification::Hybrid { v2, .. } => v2,
        PieceVerification::V1(_) => unreachable!("v2 hash serving"),
    };
    leaves.resize(commitment.blocks as usize, [0; 32]);
    if merkle::root_from_layer(&leaves, 0) != commitment.layer_hash {
        // External payload edits must not turn a verified bit into a false proof.
        leaves.clear();
    }
    leaves
}
fn start_layers(
    storage: &Arc<FileStorage>,
    meta: &OwnedMetainfo,
    verified: &[u8],
    job: &mut Option<JoinHandle<io::Result<Option<OwnedMetainfo>>>>,
    rechecks: &Arc<Semaphore>,
    canceled: &Arc<AtomicBool>,
    cancel_rx: &watch::Receiver<bool>,
) {
    if job.is_some()
        || !meta.layers_pending()
        || (0..meta.layout().piece_count()).any(|piece| !has(verified, piece))
    {
        return;
    }
    let source = storage.clone();
    let pending = meta.clone();
    let rechecks = rechecks.clone();
    let canceled = canceled.clone();
    let mut cancel_rx = cancel_rx.clone();
    *job = Some(tokio::spawn(async move {
        let permit = tokio::select! {
            biased;
            _ = cancel_rx.wait_for(|&c| c) => return Ok(None),
            permit = rechecks.acquire_owned() => permit.map_err(io::Error::other)?,
        };
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rebuild_layers(&source, &pending, &canceled)
        })
        .await
        .map_err(io::Error::other)?
    }));
}

fn rebuild_layers(
    storage: &FileStorage,
    meta: &OwnedMetainfo,
    canceled: &AtomicBool,
) -> io::Result<Option<OwnedMetainfo>> {
    rebuild_layers_from_roots(meta, canceled, |piece, length, blocks| {
        let mut accumulator = PieceAccumulator::new(length, true, true);
        for offset in (0..length).step_by(crate::engine::profile::HASH_CHUNK_LEN) {
            if canceled.load(Ordering::Relaxed) {
                return Ok(None);
            }
            let count = crate::engine::profile::HASH_CHUNK_LEN.min(length - offset);
            accumulator.update(&storage.read(piece, offset as u32, count)?);
        }
        let range = meta.layout().piece_range(piece).expect("hybrid piece");
        let mut padding = range.end - range.start - length as u64;
        const ZERO: [u8; merkle::BLOCK_LENGTH] = [0; merkle::BLOCK_LENGTH];
        while padding != 0 {
            let count = padding.min(ZERO.len() as u64) as usize;
            accumulator.update(&ZERO[..count]);
            padding -= count as u64;
        }
        let (sha1, leaves) = accumulator.finish();
        // External edits must not promote stale SHA-1 verification bits.
        if sha1.as_ref() != meta.piece_hash(piece) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "payload changed while rebuilding hybrid layers",
            ));
        }
        Ok(Some(merkle::piece_hash(
            &leaves,
            blocks * merkle::BLOCK_LENGTH as u32,
        )))
    })
}

fn rebuild_layers_from_roots(
    meta: &OwnedMetainfo,
    canceled: &AtomicBool,
    mut piece_root: impl FnMut(u32, usize, u32) -> io::Result<Option<[u8; 32]>>,
) -> io::Result<Option<OwnedMetainfo>> {
    let piece_length = u64::from(meta.layout().piece_length());
    let mut layers = BTreeMap::new();
    for file in meta
        .layout()
        .files()
        .iter()
        .filter(|file| file.kind() == FileKind::Data && file.length() != 0)
    {
        let blocks = super::layer_width(file.length(), meta.layout().piece_length());
        let mut hashes = Vec::new();
        let first = file.offset() / piece_length;
        for relative in 0..file.length().div_ceil(piece_length) {
            let piece = (first + relative) as u32;
            let length = (file.length() - relative * piece_length).min(piece_length) as usize;
            if canceled.load(Ordering::Relaxed) {
                return Ok(None);
            }
            let Some(root) = piece_root(piece, length, blocks)? else {
                return Ok(None);
            };
            hashes.push(root);
        }
        // Small-file roots also need validation: SHA-1 alone did not check them.
        let root = file.pieces_root().expect("nonempty hybrid file");
        if merkle::root_from_layer(&hashes, blocks.ilog2()) != root {
            return Err(
                AdmissionError::Metainfo(crate::protocol::metainfo::Error::InvalidField(
                    "inconsistent hybrid piece commitments",
                ))
                .into(),
            );
        }
        if file.length() > piece_length {
            layers
                .entry(root)
                .or_insert_with(|| hashes.as_flattened().to_vec());
        }
    }
    if canceled.load(Ordering::Relaxed) {
        return Ok(None);
    }
    meta.with_piece_layers(&layers)
        .map(Some)
        .map_err(|error| AdmissionError::Metainfo(error).into())
}

struct LocalProgress {
    verified: Vec<u8>,
    dirty: bool,
    synced: bool,
}

async fn sync_payload(
    storage: &Arc<FileStorage>,
    meta: &OwnedMetainfo,
    jobs: &mut JoinSet<io::Result<()>>,
    rechecks: &Semaphore,
) -> io::Result<()> {
    // Let the filesystem coalesce flushes. Limit parallel barriers across
    // torrents with the same session budget as recovery scans.
    let count = meta.layout().files().len();
    let batch = count.div_ceil(MAX_SYNC_JOBS).max(512);
    let _permit = if count > batch {
        Some(rechecks.acquire().await.map_err(io::Error::other)?)
    } else {
        None
    };
    for start in (0..count).step_by(batch) {
        let destination = storage.clone();
        jobs.spawn_blocking(move || destination.sync_data(start..(start + batch).min(count)));
    }
    while let Some(job) = jobs.join_next().await {
        job.map_err(io::Error::other)??;
    }
    Ok(())
}

async fn save(
    storage: &Arc<FileStorage>,
    meta: &OwnedMetainfo,
    progress: &LocalProgress,
    checkpoint: &Arc<dyn Fn(Vec<u8>) -> io::Result<()> + Send + Sync>,
    job: &mut Option<JoinHandle<io::Result<Vec<u8>>>>,
    callback: &mut Option<JoinHandle<io::Result<()>>>,
    observation: &StdMutex<StorageStatus>,
) -> io::Result<()> {
    operation(observation, "fingerprint");
    let storage = storage.clone();
    let fingerprint = crate::engine::run_blocking(job, move || storage.fingerprint()).await?;
    let resume =
        resume::encode_checkpoint(meta, &progress.verified, &fingerprint, progress.synced)?;
    let checkpoint = checkpoint.clone();
    operation(observation, "checkpoint");
    crate::engine::run_blocking(callback, move || checkpoint(resume)).await?;
    tracing::trace!("resume_saved");
    Ok(())
}
async fn recover(
    storage: &Arc<FileStorage>,
    meta: &OwnedMetainfo,
    recovery: Recovery,
    (canceled, mut cancel_rx): (&Arc<AtomicBool>, watch::Receiver<bool>),
    rechecks: &Arc<Semaphore>,
    jobs: &mut Jobs,
    observation: &StdMutex<StorageStatus>,
) -> io::Result<Option<LocalProgress>> {
    let Jobs {
        changed: changed_job,
        recovery: jobs,
        ..
    } = jobs;
    if canceled.load(Ordering::Relaxed) {
        return Ok(None);
    }
    let count = meta.layout().piece_count();
    let empty = || vec![0; count.div_ceil(8) as usize];
    let full_scan = || (empty(), (0..count).collect(), false);
    let (mut verified, candidates, synced) = match recovery {
        Recovery::Resume(blob) => match resume::decode_checkpoint(meta, &blob) {
            Ok((saved, synced)) => {
                let storage = storage.clone();
                let changed = crate::engine::run_blocking(changed_job, move || {
                    storage.changed_since(&saved.fingerprint)
                })
                .await?;
                (saved.verified, changed, synced)
            }
            Err(error) => {
                tracing::debug!(%error, "resume_rejected");
                full_scan()
            }
        },
        Recovery::Full => full_scan(),
        Recovery::Scan(indices) => (empty(), indices, false),
    };
    for &index in &candidates {
        clear(&mut verified, index);
    }
    let trusted: u32 = verified.iter().map(|b| b.count_ones()).sum();
    // Acquire session-wide capacity before spawning, never by blocking a pool
    // thread. Each job holds its permit through the entire piece and checks
    // cancellation between bounded reads. Also bound this torrent's job set.
    let result: io::Result<Option<()>> = async {
        let mut pending = candidates.iter().copied();
        loop {
            while jobs.len() < RECHECK_CONCURRENCY {
                if canceled.load(Ordering::Relaxed) {
                    return Ok(None);
                }
                let Some(index) = pending.next() else { break };
                operation(observation, "recovery_wait");
                let permit = tokio::select! {
                    biased;
                    _ = cancel_rx.wait_for(|&c| c) => return Ok(None),
                    permit = rechecks.clone().acquire_owned() => permit.map_err(io::Error::other)?,
                };
                if canceled.load(Ordering::Relaxed) {
                    return Ok(None);
                }
                let storage = storage.clone();
                let meta = meta.clone();
                let canceled = canceled.clone();
                operation(observation, "recovery");
                jobs.spawn_blocking(move || {
                    let _permit = permit;
                    let passed = fold_piece(
                        &storage,
                        &meta,
                        index,
                        crate::engine::profile::HASH_CHUNK_LEN,
                        Some(&canceled),
                    )
                    .and_then(|hash| {
                        hash.map(|hash| {
                            hash.finish()
                                .map(|(passed, _)| passed)
                                .map_err(|error| AdmissionError::Metainfo(error).into())
                        })
                        .transpose()
                    });
                    (index, passed)
                });
            }
            let Some(result) = jobs.join_next().await else {
                return Ok(Some(()));
            };
            match result.map_err(io::Error::other)? {
                (index, Ok(Some(true))) => set(&mut verified, index),
                (index, Ok(Some(false))) => clear(&mut verified, index),
                (_, Ok(None)) => return Ok(None),
                (_, Err(e))
                    if matches!(
                        e.kind(),
                        io::ErrorKind::UnexpectedEof | io::ErrorKind::NotFound
                    ) => {}
                (_, Err(e)) => return Err(e),
            }
        }
    }
    .await;
    if result.is_err() {
        canceled.store(true, Ordering::Relaxed);
    }
    if result?.is_none() || canceled.load(Ordering::Relaxed) {
        return Ok(None);
    }
    tracing::debug!(
        rechecked_pieces = candidates.len(),
        trusted_pieces = trusted,
        "storage_recovered"
    );
    Ok(Some(LocalProgress {
        verified,
        dirty: !candidates.is_empty(),
        synced: synced && trusted == count,
    }))
}
fn fold_piece(
    storage: &FileStorage,
    meta: &OwnedMetainfo,
    index: u32,
    chunk_len: usize,
    canceled: Option<&AtomicBool>,
) -> io::Result<Option<PieceHasher>> {
    let range = meta
        .layout()
        .piece_range(index)
        .ok_or_else(|| io::Error::other("invalid hash piece"))?;
    let len = if matches!(
        meta.verification(index).expect("piece verification"),
        PieceVerification::V2(_)
    ) {
        meta.layout().piece_data_end(index).expect("piece data end") as usize
    } else {
        (range.end - range.start) as usize
    };
    let mut hash = PieceHasher::new(meta, index);
    let mut offset = 0;
    while offset < len {
        if canceled.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Ok(None);
        }
        let count = chunk_len.min(len - offset);
        let bytes = storage.read(index, offset as u32, count)?;
        hash.update(&bytes);
        offset += count;
    }
    Ok(Some(hash))
}
