use super::*;
use crate::engine::storage::remote::{Remote, UploadOutcome};

type Commit = io::Result<(u32, UploadOutcome)>;

pub(super) struct Channels<'a> {
    pub(super) incoming: &'a mut mpsc::Receiver<Command>,
    pub(super) results: &'a mpsc::Sender<Output>,
    pub(super) ready: oneshot::Sender<io::Result<Vec<u8>>>,
    pub(super) canceled: &'a Arc<AtomicBool>,
    pub(super) cancel_tx: &'a watch::Sender<bool>,
    pub(super) cancel_rx: watch::Receiver<bool>,
    pub(super) cancel_notify: &'a Notify,
    pub(super) changed: &'a Notify,
    pub(super) observed: &'a StdMutex<StorageStatus>,
}

fn is_permanent_remote_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::InvalidData
            | io::ErrorKind::NotFound
            | io::ErrorKind::PermissionDenied
            | io::ErrorKind::InvalidInput
    )
}

pub(super) async fn run(
    mut remote: Remote,
    mut meta: OwnedMetainfo,
    resolved: Box<dyn Fn(OwnedMetainfo) -> io::Result<()> + Send + Sync>,
    jobs: &mut Jobs,
    channels: Channels<'_>,
) -> io::Result<()> {
    let Channels {
        incoming,
        results,
        ready,
        canceled,
        cancel_tx,
        cancel_rx,
        cancel_notify,
        changed,
        observed,
    } = channels;
    let read_window = remote.read_window();
    let count = meta.layout().piece_count();
    let mut verified = remote.load(count, &mut jobs.fingerprint).await?;
    if canceled.load(Ordering::Relaxed) {
        return Ok(());
    }
    let _ = ready.send(Ok(verified.clone()));
    let mut live = live::Live::remote(&meta);
    let mut remaining = count - verified.iter().map(|byte| byte.count_ones()).sum::<u32>();
    let canceled = Arc::clone(canceled);
    let resolved = Arc::new(resolved);
    let mut puts = JoinSet::<Commit>::new();
    let mut reads = JoinSet::new();
    let mut dirty = false;
    let result = async {
        let interval = crate::engine::profile::RESUME_INTERVAL;
        let mut checkpoint_due: Option<tokio::time::Instant> = None;
        let mut closing = false;
        loop {
            if dirty {
                checkpoint_due.get_or_insert_with(|| tokio::time::Instant::now() + interval);
            } else {
                checkpoint_due = None;
            }
            {
                let mut status = observed.lock().unwrap();
                status.hashes_in_flight = puts.len();
                status.reads_in_flight = reads.len();
            }
            operation(
                observed,
                if !puts.is_empty() {
                    "put"
                } else if !reads.is_empty() {
                    "get"
                } else {
                    "idle"
                },
            );
            if closing && puts.is_empty() && reads.is_empty() {
                break;
            }
            if remaining == 0
                && meta.layers_pending()
                && jobs.layers.is_none()
                && !canceled.load(Ordering::Relaxed)
            {
                if dirty {
                    remote.save(&verified, true, &mut jobs.inline).await?;
                    dirty = false;
                }
                let lookup = remote.root_lookup();
                let pending = meta.clone();
                let canceled = canceled.clone();
                jobs.layers = Some(tokio::task::spawn_blocking(move || {
                    rebuild_layers_from_roots(&pending, &canceled, |piece, _, _| {
                        lookup(piece).map(Some)
                    })
                }));
            }
            let output = tokio::select! {
                biased;
                done = async { jobs.layers.as_mut().expect("layer job").await }, if jobs.layers.is_some() => {
                    jobs.layers.take();
                    if let Some(complete) = done.map_err(io::Error::other)?? {
                        let publish = complete.clone();
                        let resolved = resolved.clone();
                        crate::engine::run_blocking(&mut jobs.inline, move || resolved(publish)).await?;
                        meta = complete;
                        remote.save(&verified, false, &mut jobs.inline).await?;
                    }
                    None
                }
                done = puts.join_next(), if !puts.is_empty() => {
                    match done.expect("PUT job").map_err(io::Error::other)? {
                        Ok((index, UploadOutcome::Verified(guard))) => {
                            live.complete(index);
                            assert!(!has(&verified, index));
                            remote.record(index, guard);
                            set(&mut verified, index);
                            remaining -= 1;
                            dirty = true;
                            if remote.needs_checkpoint() {
                                remote.save(&verified, meta.layers_pending(), &mut jobs.inline).await?;
                                dirty = false;
                            }
                            Some(Output::Hashed { index, verified: true })
                        }
                        Ok((index, UploadOutcome::Failed)) => {
                            live.complete(index);
                            Some(Output::Hashed { index, verified: false })
                        }
                        Ok((index, UploadOutcome::Canceled)) => {
                            live.complete(index);
                            None
                        }
                        Err(error) => {
                            if canceled.load(Ordering::Relaxed) {
                                None
                            } else {
                                return Err(error);
                            }
                        }
                    }
                }
                done = reads.join_next(), if !reads.is_empty() => {
                    match done.expect("GET job").map_err(io::Error::other)? {
                        ReadResult::Block { index, offset, length, bytes } => match bytes {
                            Ok(bytes) => {
                                let block = SharedBlock::from_shared(Arc::new(bytes), 0..length as usize);
                                Some(Output::Read { index, offset, length, block: Some(block) })
                            }
                            Err(error) if error.kind() == io::ErrorKind::Interrupted && canceled.load(Ordering::Relaxed) => None,
                            Err(error) if !is_permanent_remote_error(&error) => {
                                tracing::warn!(piece = index, offset, length, %error, "remote_read_failed");
                                Some(Output::Read { index, offset, length, block: None })
                            }
                            Err(error) => return Err(error),
                        },
                        ReadResult::Leaves { id, request, leaves } => match leaves {
                            Ok(leaves) => Some(Output::Leaves { id, request, leaves }),
                            Err(error) if error.kind() == io::ErrorKind::Interrupted && canceled.load(Ordering::Relaxed) => None,
                            Err(error) if !is_permanent_remote_error(&error) => {
                                tracing::warn!(%error, "remote_proof_read_failed");
                                Some(Output::Leaves { id, request, leaves: Vec::new() })
                            }
                            Err(error) => return Err(error),
                        },
                    }
                }
                _ = async {
                    tokio::time::sleep_until(checkpoint_due.expect("dirty remote checkpoint deadline")).await
                }, if checkpoint_due.is_some() => {
                    operation(observed, "remote_checkpoint");
                    remote.save(&verified, meta.layers_pending(), &mut jobs.inline).await?;
                    dirty = false;
                    checkpoint_due = None;
                    None
                }
                () = cancel_notify.notified(), if !closing => {
                    live.prune();
                    if canceled.load(Ordering::Relaxed) {
                        closing = true;
                        cancel_tx.send_replace(true);
                    }
                    None
                }
                command = incoming.recv(), if !closing => {
                    let Some(command) = command else {
                        closing = true;
                        if canceled.load(Ordering::Relaxed) {
                            cancel_tx.send_replace(true);
                        }
                        continue;
                    };
                    changed.notify_one();
                    live.prune();
                    match command {
                        Command::Write(index, offset, epoch, bytes) => {
                            live.record(&meta, index, offset, &epoch, bytes);
                            Some(Output::Written(vec![index]))
                        }
                        Command::Hash(index, epoch) => {
                            let buffered = live.take(&meta, index, &epoch)
                                .expect("remote picker reserved a complete assembly");
                            let upload = remote.upload(index, meta.clone(), buffered, cancel_rx.clone());
                            puts.spawn(async move {
                                let _assembly = epoch.assembly.clone().expect("reserved remote piece");
                                drop(epoch);
                                upload.await
                            });
                            None
                        }
                        Command::Read(index, offset, length) => {
                            let layout = meta.layout();
                            let usable = has(&verified, index) && layout.piece_range(index).is_some_and(|range|
                                length != 0 && u64::from(offset) + u64::from(length) <= range.end - range.start);
                            if usable {
                                assert!(reads.len() < read_window);
                                let get = remote.read(index, offset, length, layout.piece_data_end(index).expect("read extent"), false, cancel_rx.clone());
                                reads.spawn(async move { ReadResult::Block { index, offset, length, bytes: get.await } });
                                None
                            } else {
                                Some(Output::Read { index, offset, length, block: None })
                            }
                        }
                        Command::Leaves(id, request, piece) => {
                            assert!(has(&verified, piece) && reads.len() < read_window);
                            let len = meta.layout().piece_data_end(piece).expect("proof extent");
                            let get = remote.read(piece, 0, len, len, true, cancel_rx.clone());
                            let budget = remote.proof_budget();
                            let metainfo = meta.clone();
                            let mut cancel = cancel_rx.clone();
                            reads.spawn(async move {
                                let leaves = async {
                                    let _permit = tokio::select! {
                                        biased;
                                        _ = cancel.wait_for(|&c| c) => {
                                            return Err(io::Error::from(io::ErrorKind::Interrupted));
                                        }
                                        permit = budget.acquire_many_owned(len) => {
                                            permit.expect("open proof budget")
                                        }
                                    };
                                    let bytes = get.await?;
                                    if *cancel.borrow() {
                                        return Err(io::Error::from(io::ErrorKind::Interrupted));
                                    }
                                    tokio::task::spawn_blocking(move || {
                                        let leaves = bytes.chunks(merkle::BLOCK_LENGTH).map(merkle::block_hash).collect();
                                        validate_leaves(&metainfo, piece, leaves)
                                    }).await.map_err(io::Error::other)
                                }.await;
                                ReadResult::Leaves { id, request, leaves }
                            });
                            None
                        }
                        Command::Flush => {
                            operation(observed, "remote_checkpoint");
                            remote.save(&verified, meta.layers_pending(), &mut jobs.inline).await?;
                            dirty = false;
                            Some(Output::Flushed)
                        }
                        _ => unreachable!("remote writer command"),
                    }
                }
            };
            if let Some(output) = output {
                let _ = results.send(output).await;
            }
        }
        Ok(())
    }
    .await;
    if canceled.load(Ordering::Relaxed) || result.is_err() {
        cancel_tx.send_replace(true);
    }
    // Join every in-flight task (including nested spawn_blocking jobs) before returning.
    while let Some(done) = puts.join_next().await {
        if let Ok(Ok((index, UploadOutcome::Verified(guard)))) = done {
            assert!(!has(&verified, index));
            remote.record(index, guard);
            set(&mut verified, index);
            dirty = true;
        }
    }
    while reads.join_next().await.is_some() {}
    // Preserve already-PUT pieces even if a later PUT or permanent GET error stops the writer.
    if dirty {
        let save = remote
            .save(&verified, meta.layers_pending(), &mut jobs.inline)
            .await;
        return result.and(save);
    }
    result
}
