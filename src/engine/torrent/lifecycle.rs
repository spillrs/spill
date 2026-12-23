use super::*;
use crate::engine::{
    provisioning::{self, FileStorage},
    selection::FilePriority,
    storage::writer::{Recovery, Storage, Writer},
};
use std::fs::File;
use tokio::sync::Semaphore;

#[derive(Clone)]
pub(super) struct Metadata {
    pub metainfo: Option<OwnedMetainfo>,
    pub file_priorities: Option<Vec<crate::engine::selection::FilePriority>>,
    pub acknowledged: bool,
    pub error: Option<Arc<io::Error>>,
}

#[derive(Default)]
pub(super) struct Resources {
    metadata: metadata::Resources,
    preparation: Option<JoinHandle<io::Result<Option<FileStorage>>>>,
    acknowledgement: Option<JoinHandle<io::Result<()>>>,
    runtime: runtime::Resources,
}
impl Resources {
    pub(super) async fn drain(&mut self) -> io::Result<()> {
        let metadata = self.metadata.drain().await;
        let acknowledgement = crate::engine::join_blocking(&mut self.acknowledgement).await;
        let preparation = crate::engine::join_blocking(&mut self.preparation).await;
        let runtime = self.runtime.drain().await;
        metadata.and(acknowledgement).and(preparation).and(runtime)
    }
}

pub(super) struct Context {
    pub bandwidth: crate::engine::bandwidth::Throttle,
    pub networking: Networking,
    pub rechecks: Arc<Semaphore>,
    pub upload_reads: Arc<Semaphore>,
    pub requests: watch::Receiver<()>,
    pub file_priorities: watch::Receiver<Option<crate::engine::selection::FileSelection>>,
    pub picking_policy: watch::Receiver<(bool, bool)>,
    pub tracker_tiers: watch::Receiver<TrackerTiersUpdate>,
    pub direct_peers: tokio::sync::mpsc::Receiver<Vec<std::net::SocketAddr>>,
    pub stop: watch::Receiver<bool>,
    pub status: watch::Sender<TorrentStatus>,
    pub seeding_since: Arc<observation::SeedingTimer>,
    pub metadata: watch::Sender<Metadata>,
    pub recovery: Arc<std::sync::Mutex<Option<RecoveryState>>>,
    pub inspection: Inspection,
    pub retirement: crate::engine::session::Retirement,
}

pub(super) async fn run(
    resources: &mut Resources,
    mut options: TorrentOptions,
    mut context: Context,
) -> io::Result<()> {
    let stopped = || {
        context
            .status
            .send_modify(|s| s.progress.exit = Some(TorrentExit::StopRequested));
        Ok(())
    };
    if *context.stop.borrow() {
        return stopped();
    }
    let has_metadata_persistence = options.persistence.resolved.is_some();
    let callback = options.persistence.resolved.take();
    let metadata = context.metadata.clone();
    let status = context.status.clone();
    let resolved: Arc<dyn Fn(OwnedMetainfo) -> io::Result<()> + Send + Sync> =
        Arc::new(move |meta| {
            if let Some(callback) = &callback {
                callback(meta.clone())?;
            }
            status.send_modify(|s| s.progress.layers_pending = meta.layers_pending());
            metadata.send_modify(|m| {
                m.metainfo = Some(meta);
                m.acknowledged = true;
            });
            Ok(())
        });
    let (meta, selection) = match &options.source {
        TorrentSource::Metainfo(meta) => (
            meta.clone(),
            crate::engine::selection::FileSelection::from_priorities(
                meta.layout(),
                &options.settings.file_priorities,
            )?,
        ),
        TorrentSource::Magnet(magnet) => {
            context
                .status
                .send_modify(|s| s.progress.phase = TorrentPhase::ResolvingMetadata);
            let Networking::Online(network) = &mut context.networking else {
                unreachable!("online magnet");
            };
            let result = network
                .resolve(
                    &mut resources.metadata,
                    magnet,
                    (context.inspection == Inspection::RequirePieceLayers)
                        .then_some(&context.retirement),
                    &options,
                    context.bandwidth.clone(),
                    &mut context.direct_peers,
                    context.stop.clone(),
                    &context.status,
                )
                .await;
            let meta = match result {
                Err(error)
                    if error.kind() == io::ErrorKind::Interrupted && *context.stop.borrow() =>
                {
                    return stopped();
                }
                other => other?,
            };
            assert!(magnet.info_hash().matches_info_bytes(meta.info_bytes()));
            let serving =
                options.run != RunPolicy::Recheck && context.inspection == Inspection::None;
            if !serving {
                resources.metadata.drain().await?;
                context.networking = Networking::Recheck;
            }
            context.retirement.resolve(meta.info_hash(), serving)?;
            if options.settings.file_priorities.is_empty()
                && let Some(ranges) = magnet.select_only()
            {
                options.settings.file_priorities =
                    crate::engine::selection::FileSelection::select_only(meta.layout(), ranges)
                        .file_priorities()
                        .to_vec();
            }
            let selection = crate::engine::selection::FileSelection::from_priorities(
                meta.layout(),
                &options.settings.file_priorities,
            )?;
            context.metadata.send_modify(|m| {
                m.metainfo = Some(meta.clone());
                m.file_priorities = Some(selection.file_priorities().to_vec());
            });
            let callback = resolved.clone();
            let pending = meta.clone();
            let result = crate::engine::run_blocking(&mut resources.acknowledgement, move || {
                callback(pending)
            })
            .await;
            if let Err(error) = result {
                let error = Arc::new(error);
                context
                    .metadata
                    .send_modify(|m| m.error = Some(error.clone()));
                return Err(io::Error::new(error.kind(), error));
            }
            (meta, selection)
        }
    };
    context.status.send_modify(|s| {
        s.identity = meta.info_hash();
        s.progress.metadata_ready = true;
        s.progress.info_validated = true;
        s.progress.layers_pending = meta.layers_pending();
        s.progress.total_bytes = meta.layout().total_length();
    });
    if context.inspection != Inspection::None {
        context
            .status
            .send_modify(|s| s.progress.exit = Some(TorrentExit::MetadataResolved));
        return Ok(());
    }
    if *context.stop.borrow() {
        return stopped();
    }
    if meta.is_private() {
        options.settings.dht = false;
        options.settings.pex = false;
        options.settings.announce_all_tiers = false;
    }
    let peer_id = match resources.metadata.peer_id {
        Some(peer_id) => peer_id,
        None => crate::engine::identity::generate_peer_id()?,
    };
    context
        .status
        .send_modify(|s| s.progress.phase = TorrentPhase::PreparingDestination);
    let destination = match options.destination {
        Destination::Remote(mut destination) => {
            destination.validate(&meta)?;
            if meta.layers_pending() && !has_metadata_persistence {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "remote hybrid layer rebuild requires a metainfo persistence callback",
                ));
            }
            let completed = std::mem::take(&mut destination.completed_announces);
            let remote = crate::engine::storage::remote::Remote::new(destination, &meta);
            let resolved = resolved.clone();
            resources.runtime.writer = Some(Writer::spawn(
                Storage::Remote(Box::new(remote)),
                meta.clone(),
                options.profile,
                Persistence {
                    resolved: Some(Box::new(move |meta| resolved(meta))),
                    ..Default::default()
                },
                context.rechecks.clone(),
                context.upload_reads.clone(),
            ));
            (None, completed)
        }
        local => (Some(local), Vec::new()),
    };
    let completed_announces = if let Some(destination) = destination.0 {
        let fresh = matches!(destination, Destination::Create(_));
        let selected = matches!(destination, Destination::AdoptSelected(_));
        let prepared_meta = meta.clone();
        let recovery = context.recovery.clone();
        let binding_callback = options.persistence.binding.take();
        let stopping = context.stop.clone();
        let prepared = crate::engine::run_blocking(&mut resources.preparation, move || {
            let cancelled = std::cell::Cell::new(false);
            let canceled = || {
                let stop = *stopping.borrow();
                if stop {
                    cancelled.set(true);
                }
                stop
            };
            let record = |binding: &DestinationBinding| {
                {
                    let mut guard = recovery.lock().unwrap();
                    if let Some(state) = guard.as_mut() {
                        state.binding = binding.clone();
                    } else {
                        *guard = Some(RecoveryState {
                            binding: binding.clone(),
                            resume: None,
                            completed_announces: Vec::new(),
                        });
                    }
                }
                if let Some(callback) = binding_callback.as_ref() {
                    callback(binding.clone())?;
                }
                Ok(())
            };
            let result = (|| match destination {
                Destination::Open(root) => provisioning::open_cancellable(
                    File::open(root)?,
                    &prepared_meta,
                    record,
                    canceled,
                ),
                Destination::Create(root) => {
                    provisioning::create(File::open(root)?, &prepared_meta, record, canceled)
                }
                Destination::Adopt(root) => {
                    let storage = provisioning::adopt_complete_cancellable(
                        File::open(root)?,
                        &prepared_meta,
                        canceled,
                    )?
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "seed payload is incomplete")
                    })?;
                    record(storage.binding())?;
                    Ok(storage)
                }
                Destination::AdoptPartial(root) | Destination::AdoptSelected(root) => {
                    provisioning::adopt_partial_cancellable(
                        File::open(root)?,
                        &prepared_meta,
                        record,
                        canceled,
                    )
                }
                Destination::Recover { root, state } => {
                    if state.binding.is_adopt_partial() && state.resume.is_none() {
                        provisioning::resume_adopt_partial(
                            File::open(root)?,
                            &prepared_meta,
                            &state.binding,
                            record,
                            canceled,
                        )
                    } else {
                        provisioning::reopen_for_recovery(
                            File::open(root)?,
                            &prepared_meta,
                            &state.binding,
                            canceled,
                        )
                    }
                }
                Destination::Remote(_) => unreachable!("remote skips local provisioning"),
            })();
            // Only the provisioning cancellation probe marks this, not callback errors.
            match result {
                Err(_) if cancelled.get() => Ok(None),
                other => other.map(Some),
            }
        })
        .await;
        let Some(mut storage) = prepared? else {
            return stopped();
        };
        let (resume, completed_announces) = {
            let recovery = context.recovery.lock().unwrap();
            let state = recovery.as_ref().expect("recorded destination");
            (
                storage
                    .verified_resume()
                    .map(<[u8]>::to_vec)
                    .or_else(|| state.resume.clone()),
                state.completed_announces.clone(),
            )
        };
        if *context.stop.borrow() {
            drop(storage);
            return stopped();
        }
        let recovery = context.recovery.clone();
        let checkpoint = options.persistence.checkpoint;
        if let Networking::Online(network) = &context.networking {
            storage.set_seed_pool(network.seed_files.clone());
        }
        let scan = if options.run == RunPolicy::Recheck {
            Recovery::Full
        } else if fresh {
            Recovery::Scan(Vec::new())
        } else if selected {
            Recovery::Scan(
                selection
                    .piece_priorities()
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &p)| (p != FilePriority::Skip).then_some(i as u32))
                    .collect(),
            )
        } else {
            resume.map_or(Recovery::Full, Recovery::Resume)
        };
        resources.runtime.writer = Some(Writer::spawn(
            Storage::Local(Arc::new(storage), scan),
            meta.clone(),
            options.profile,
            Persistence {
                checkpoint: Some(Box::new(move |resume| {
                    if let Some(callback) = &checkpoint {
                        callback(resume.clone())?;
                    }
                    recovery
                        .lock()
                        .unwrap()
                        .as_mut()
                        .expect("recorded destination")
                        .resume = Some(resume);
                    Ok(())
                })),
                resolved: Some(Box::new(move |meta| resolved(meta))),
                ..Default::default()
            },
            context.rechecks,
            context.upload_reads,
        ));
        completed_announces
    } else {
        destination.1
    };
    let recovery = context.recovery.clone();
    let announce = options.persistence.completion_announce;
    let mut initial_peers = options.initial_peers;
    if !meta.is_private() {
        for peer in std::mem::take(&mut resources.metadata.direct_peers) {
            if initial_peers.len() >= crate::engine::profile::MAX_QUEUED {
                break;
            }
            if !initial_peers.contains(&peer) {
                initial_peers.push(peer);
            }
        }
    }
    let runtime_options = RuntimeOptions {
        reannounce: context.requests,
        file_priorities: context.file_priorities,
        picking_policy: context.picking_policy,
        tracker_tiers: context.tracker_tiers,
        completed_announces,
        announce_checkpoint: Arc::new(move |hash, delivered| {
            if let Some(callback) = &announce {
                callback(hash, delivered)?;
            }
            if let Some(state) = recovery.lock().unwrap().as_mut() {
                state.record_announce(hash, delivered);
            }
            Ok(())
        }),
        settings: options.settings,
        metainfo: meta,
        profile: options.profile,
        initial_peers,
        lsd_peers: std::mem::take(&mut resources.metadata.lsd_peers),
        dht: None,
        run: options.run,
        log_peer_endpoints: options.log_peer_endpoints,
        no_progress_timeout: options.no_progress_timeout,
        diagnostics: options.diagnostics,
        selection,
        peer_id,
        bandwidth: context.bandwidth,
    };
    resources.runtime.transfer = resources.metadata.shell.take();
    resources.runtime.progress = resources.metadata.progress.take();
    runtime::run(
        &mut resources.runtime,
        runtime_options,
        context.networking,
        context.direct_peers,
        context.stop,
        context.status,
        context.metadata,
        context.seeding_since,
    )
    .await
}
