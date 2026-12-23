//! Intent reconciliation across admitted torrents; every admitted owner is joined.
use crate::{
    catalog::{self, Catalog, Intent, Row},
    config::Config,
};
use serde_json::{Value, json};
use spill::engine::{
    session::Session,
    torrent::{
        Destination, Persistence, RecoveryState, RunPolicy, TorrentHandle, TorrentOptions,
        TorrentPhase, TorrentSource,
    },
};
use spill::protocol::identity::TorrentIdentity;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    io,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::{
    sync::{Notify, watch},
    time::Instant,
};

const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Default)]
pub struct Events {
    dirty: Mutex<HashSet<String>>,
    notify: Notify,
}
impl Events {
    fn mark(&self, id: &str) {
        self.dirty.lock().unwrap().insert(id.to_owned());
        self.notify.notify_one();
    }
    fn wake(&self) {
        self.notify.notify_one();
    }
    fn take(&self) -> Vec<String> {
        self.dirty.lock().unwrap().drain().collect()
    }
    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

enum CheckpointState {
    Unchanged,
    Dirty,
    Flushed,
}

struct Running {
    handle: TorrentHandle,
    watcher: tokio::task::AbortHandle,
    recheck: bool,
    counters: catalog::Counters,
    complete: bool,
    previous: spill::engine::torrent::TorrentProgress,
    saved: Instant,
    checkpoint_due: Option<Instant>,
    seed_deadline: Option<Instant>,
    /// Cleanup was not proven; its failure is recorded once and the session
    /// admits nothing more until restart.
    quarantined: bool,
}
impl Running {
    fn live_counters(&self, p: &spill::engine::torrent::TorrentProgress) -> catalog::Counters {
        let mut c = self.counters;
        let downloaded = p.downloaded_bytes - self.previous.downloaded_bytes;
        let uploaded = p.uploaded_bytes - self.previous.uploaded_bytes;
        c.downloaded += downloaded;
        c.uploaded += uploaded;
        c.hash_failed_bytes += p.hash_failed_bytes - self.previous.hash_failed_bytes;
        c.hash_failed_pieces += p.hash_failed_pieces - self.previous.hash_failed_pieces;
        if downloaded != 0 {
            c.last_download_at = Some(catalog::now());
        }
        if uploaded != 0 {
            c.last_upload_at = Some(catalog::now());
        }
        c.seed_seconds +=
            p.seeding_duration.as_secs_f64() - self.previous.seeding_duration.as_secs_f64();
        c
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.watcher.abort();
    }
}
pub struct Supervisor {
    pub config: Config,
    pub db: Catalog,
    session: Session,
    remote: Option<spill::engine::storage::object::ObjectStorage>,
    logging: Arc<crate::logging::Health>,
    events: Arc<Events>,
    checkpoint_deadlines: BTreeSet<(Instant, String)>,
    seed_deadlines: BTreeSet<(Instant, String)>,
    retry_deadlines: BTreeSet<(u64, String)>,
    failure_recording_failed: bool,
    running: HashMap<String, Running>,
    version_dir_cleanups: HashMap<String, std::path::PathBuf>,
    pub shutdown: watch::Sender<bool>,
}
fn inferred_completion(p: &spill::engine::torrent::TorrentProgress) -> Option<bool> {
    (p.recovered && (p.completed || p.wanted_verified_bytes < p.wanted_bytes))
        .then_some(p.completed)
}
fn seed_goal(row: &Row, complete: bool, counters: &catalog::Counters) -> bool {
    row.intent == Intent::Run
        && complete
        && ((row.settings.seed_time != 0 && counters.seed_seconds >= row.settings.seed_time as f64)
            || (row.settings.seed_ratio > 0.0
                && row.progress.data_bytes > 0
                && counters.uploaded as f64
                    >= row.progress.data_bytes as f64 * row.settings.seed_ratio))
}
fn seed_deadline(row: &Row, running: &Running) -> Option<Instant> {
    if row.intent != Intent::Run
        || running.recheck
        || running.quarantined
        || !running.complete
        || row.settings.seed_time == 0
        || running.previous.phase != TorrentPhase::Seeding
    {
        return None;
    }
    let remaining = (row.settings.seed_time as f64 - running.counters.seed_seconds).max(0.0);
    Some(Instant::now() + Duration::from_secs_f64(remaining))
}
fn spawn_watcher(
    mut handle: TorrentHandle,
    id: String,
    events: Arc<Events>,
) -> tokio::task::AbortHandle {
    tokio::spawn(async move {
        while handle.changed().await {
            events.mark(&id);
        }
        events.mark(&id);
    })
    .abort_handle()
}
fn io_error(e: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(e)
}
fn cleanup_empty_version_dir(output_dir: &std::path::Path, expected_parent: &std::path::Path) {
    if output_dir.parent() == Some(expected_parent) && std::fs::remove_dir(output_dir).is_ok() {
        let _ = std::fs::remove_dir(expected_parent);
    }
}
fn ipv6_dual_stack_unavailable(error: &io::Error) -> bool {
    if matches!(
        error.kind(),
        io::ErrorKind::AddrNotAvailable | io::ErrorKind::Unsupported
    ) {
        return true;
    }
    match error.raw_os_error() {
        #[cfg(unix)]
        Some(
            libc::EAFNOSUPPORT
            | libc::EPROTONOSUPPORT
            | libc::ENOPROTOOPT
            | libc::EOPNOTSUPP
            | libc::EPFNOSUPPORT,
        ) => true,
        #[cfg(windows)]
        Some(10042 | 10043 | 10045 | 10046 | 10047 | 10049) => true,
        _ => false,
    }
}
pub(crate) async fn bind_session(
    mut network: spill::engine::session::NetworkOptions,
    limits: spill::engine::session::Limits,
    allow_ipv4_fallback: bool,
) -> io::Result<Session> {
    match Session::bind(network.clone(), limits).await {
        Ok(session) => Ok(session),
        Err(error)
            if allow_ipv4_fallback
                && network.listen.is_ipv6()
                && network.listen.ip().is_unspecified()
                && (ipv6_dual_stack_unavailable(&error)
                    || error.kind() == io::ErrorKind::AddrInUse) =>
        {
            let fallback = std::net::SocketAddr::from(([0, 0, 0, 0], network.listen.port()));
            tracing::warn!(
                requested = %network.listen,
                fallback = %fallback,
                %error,
                "dual_stack_listen_unavailable_falling_back_to_ipv4"
            );
            network.listen = fallback;
            Session::bind(network, limits)
                .await
                .map_err(|fallback_error| {
                    io::Error::new(
                        fallback_error.kind(),
                        format!("{fallback}: {fallback_error}"),
                    )
                })
        }
        Err(error) => Err(error),
    }
}
impl Supervisor {
    pub async fn new(
        config: Config,
        db: Catalog,
        logging: Arc<crate::logging::Health>,
    ) -> io::Result<Self> {
        let remote = config
            .remote_storage
            .as_ref()
            .map(crate::remote_storage::Config::open)
            .transpose()?;
        let total = config.active_downloads + config.active_seeds;
        let limits = spill::engine::session::Limits {
            torrents: total,
            // Additional online seeds must not raise the live transport budget.
            peers: config.session_peers.unwrap_or(total.min(64) * config.peers),
            payload_bytes: total * config.write_queue_bytes,
            metadata_memory_bytes: config.metadata_memory_bytes,
            ..Default::default()
        };
        let mapping = config.port_mapping.then(|| {
            config
                .port_mapping_gateway
                .clone()
                .unwrap_or(spill::engine::session::port_map::Gateway::Discover)
        });
        let network = spill::engine::session::NetworkOptions {
            listen: config.listen.address,
            utp: config.utp,
            peer_encryption: config.peer_encryption,
            allow_local_network: config.allow_local_network,
            lsd: config.allow_local_network,
            port_mapping: mapping,
            dht: Some(spill::engine::session::DhtOptions {
                saved: db.load_dht().map_err(io_error)?,
                routers: config.dht_bootstrap.clone(),
            }),
        };
        let session = bind_session(network, limits, !config.listen.explicit).await?;
        session.set_bandwidth_limits(config.session_download_limit, config.session_upload_limit);
        Ok(Self {
            config,
            db,
            session,
            remote,
            logging,
            events: Arc::new(Events::default()),
            checkpoint_deadlines: BTreeSet::new(),
            seed_deadlines: BTreeSet::new(),
            retry_deadlines: BTreeSet::new(),
            failure_recording_failed: false,
            running: HashMap::new(),
            version_dir_cleanups: HashMap::new(),
            shutdown: watch::channel(false).0,
        })
    }
    pub fn events(&self) -> Arc<Events> {
        self.events.clone()
    }
    pub(crate) fn session(&self) -> Session {
        self.session.clone()
    }
    pub(crate) fn register_version_dir_cleanup(
        &mut self,
        id: String,
        version_parent: std::path::PathBuf,
    ) {
        self.version_dir_cleanups.insert(id, version_parent);
    }
    pub fn listen_addr(&self) -> std::net::SocketAddr {
        self.session.local_addr()
    }
    fn next_deadline(&self) -> Option<Instant> {
        let checkpoint = self.checkpoint_deadlines.first().map(|&(at, _)| at);
        let seed = self.seed_deadlines.first().map(|&(at, _)| at);
        let retry = self.retry_deadlines.first().map(|&(retry_at, _)| {
            let now_unix = catalog::now();
            if retry_at <= now_unix {
                Instant::now()
            } else {
                Instant::now() + Duration::from_secs(retry_at - now_unix)
            }
        });
        [checkpoint, seed, retry].into_iter().flatten().min()
    }
    fn clear_deadlines(&mut self, id: &str, running: &mut Running) {
        if let Some(at) = running.seed_deadline.take() {
            self.seed_deadlines.remove(&(at, id.to_owned()));
        }
        if let Some(at) = running.checkpoint_due.take() {
            self.checkpoint_deadlines.remove(&(at, id.to_owned()));
        }
    }
    fn set_seed_deadline(&mut self, id: &str, at: Option<Instant>) {
        let running = self.running.get_mut(id).expect("running execution");
        if running.seed_deadline == at {
            return;
        }
        if let Some(old) = running.seed_deadline.take() {
            self.seed_deadlines.remove(&(old, id.to_owned()));
        }
        if let Some(at) = at {
            running.seed_deadline = Some(at);
            self.seed_deadlines.insert((at, id.to_owned()));
        }
    }
    fn set_checkpoint_due(&mut self, id: &str, at: Option<Instant>) {
        let running = self.running.get_mut(id).expect("running execution");
        if running.checkpoint_due == at {
            return;
        }
        if let Some(old) = running.checkpoint_due.take() {
            self.checkpoint_deadlines.remove(&(old, id.to_owned()));
        }
        if let Some(at) = at {
            running.checkpoint_due = Some(at);
            self.checkpoint_deadlines.insert((at, id.to_owned()));
        }
    }
    fn flush_checkpoint_batch(&mut self, batch: &[(String, catalog::Counters, Option<bool>)]) {
        if !batch.is_empty()
            && let Err(e) = self.db.checkpoint_batch(batch)
        {
            tracing::warn!(error = %e, count = batch.len(), "checkpoint_batch_failed");
            let retry = Instant::now() + CHECKPOINT_INTERVAL;
            for (id, _, _) in batch {
                if self.running.contains_key(id) {
                    self.set_checkpoint_due(id, Some(retry));
                }
            }
        }
    }
    pub fn is_running(&self, id: &str) -> bool {
        self.running.contains_key(id)
    }
    pub fn is_running_transfer(&self, id: &str) -> bool {
        self.running
            .get(id)
            .is_some_and(|running| !running.recheck && !running.quarantined)
    }
    pub async fn stop(&mut self, id: &str) -> io::Result<()> {
        self.stop_inner(id, false).await
    }
    async fn stop_inner(&mut self, id: &str, pause_finished_recheck: bool) -> io::Result<()> {
        if let Some(mut running) = self.running.remove(id) {
            running.watcher.abort();
            self.clear_deadlines(id, &mut running);
            let result = running.handle.stop().await;
            let outcome = running.handle.outcome().await;
            if !outcome.cleanup_complete {
                let first = !running.quarantined;
                running.quarantined = true;
                self.running.insert(id.to_owned(), running);
                if first {
                    let error = result.as_ref().expect_err("unproven cleanup must fail");
                    self.db.failure(id, error).map_err(io_error)?;
                }
                return result;
            }
            let mut batch = Vec::new();
            Self::sample_into(&self.db, id, &mut running, true, &mut batch)?;
            self.db.checkpoint_batch(&batch).map_err(io_error)?;
            if running.recheck && outcome.recheck_finished {
                self.db
                    .checkpoint(id, |c| c.complete = outcome.wanted_complete)
                    .map_err(io_error)?;
                if pause_finished_recheck {
                    self.db.intent(id, Intent::Paused).map_err(io_error)?;
                }
            }
            if let Err(error) = result {
                self.db.failure(id, &error).map_err(io_error)?;
            }
        }
        Ok(())
    }
    fn sample_into(
        db: &Catalog,
        id: &str,
        running: &mut Running,
        force_save: bool,
        batch: &mut Vec<(String, catalog::Counters, Option<bool>)>,
    ) -> io::Result<CheckpointState> {
        let p = running.handle.snapshot().progress;
        let complete = inferred_completion(&p);
        if p.ready && !running.previous.ready {
            db.recovered(id).map_err(io_error)?;
        }
        let transfer_changed = p.downloaded_bytes != running.previous.downloaded_bytes
            || p.uploaded_bytes != running.previous.uploaded_bytes
            || p.hash_failed_bytes != running.previous.hash_failed_bytes
            || p.hash_failed_pieces != running.previous.hash_failed_pieces;
        running.counters = running.live_counters(&p);
        running.previous = p;
        let complete_changed = complete.is_some_and(|complete| complete != running.complete);
        let due = (transfer_changed || running.checkpoint_due.is_some())
            && running.saved.elapsed() >= CHECKPOINT_INTERVAL;
        if force_save || running.previous.joined || due || complete_changed {
            // Resume data and announce delivery belong to engine callbacks.
            batch.push((id.to_owned(), running.counters, complete));
            running.saved = Instant::now();
            if let Some(complete) = complete {
                running.complete = complete;
            }
            Ok(CheckpointState::Flushed)
        } else if transfer_changed {
            Ok(CheckpointState::Dirty)
        } else {
            Ok(CheckpointState::Unchanged)
        }
    }
    pub async fn remove(&mut self, id: &str, delete: bool) -> io::Result<bool> {
        let result = self.remove_inner(id, delete).await;
        if result.is_err() {
            self.retry_deadlines
                .insert((catalog::now() + 1, id.to_owned()));
            self.events.wake();
        }
        result
    }
    async fn remove_inner(&mut self, id: &str, delete: bool) -> io::Result<bool> {
        self.stop(id).await?;
        let row = self
            .db
            .row(id)
            .map_err(io_error)?
            .ok_or(io::ErrorKind::NotFound)?;
        let version_parent = if delete {
            self.version_dir_cleanups
                .get(id)
                .cloned()
                .or_else(|| self.db.owned_subscription_version_parent(id).ok().flatten())
        } else {
            None
        };
        let deleted = if delete && (row.created_files.is_some() || version_parent.is_some()) {
            let binding = row.created_files.clone();
            let deleted = binding.as_ref().is_some_and(|b| !b.is_read_only());
            let output_dir = row.output_dir.clone();
            tokio::task::spawn_blocking(move || {
                if let Some(binding) = binding {
                    match spill::engine::provisioning::remove(&output_dir, &binding) {
                        Ok(()) => Ok(()),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                        Err(error) => Err(error),
                    }?;
                }
                if let Some(parent) = version_parent {
                    cleanup_empty_version_dir(&output_dir, &parent);
                }
                Ok::<(), io::Error>(())
            })
            .await
            .map_err(io_error)??;
            deleted
        } else {
            false
        };
        self.db.delete(id).map_err(io_error)?;
        self.version_dir_cleanups.remove(id);
        Ok(deleted)
    }
    pub fn view(&self, row: &Row, summary: bool) -> Value {
        let running = self.running.get(&row.id);
        let snapshot = running.map(|r| (r.handle.snapshot(), r.recheck));
        let (phase, status) = snapshot
            .as_ref()
            .map(|(snap, recheck)| {
                (
                    crate::observation::phase(snap, *recheck),
                    (!matches!(
                        snap.progress.phase,
                        TorrentPhase::Starting | TorrentPhase::PreparingDestination
                    ))
                    .then_some(snap),
                )
            })
            .unwrap_or_else(|| {
                let phase = match row.intent {
                    Intent::Paused => "paused",
                    Intent::Run if row.retry_at > catalog::now() => "retrying",
                    _ => "queued",
                };
                (phase, None)
            });
        let has_meta = row.parsed.is_some();
        let wanted_bytes = status
            .filter(|s| s.progress.metadata_ready)
            .map(|s| s.progress.wanted_bytes)
            .or_else(|| has_meta.then_some(row.progress.wanted_bytes));
        let wanted_verified_bytes = status
            .filter(|s| s.progress.metadata_ready)
            .map(|s| s.progress.wanted_verified_bytes)
            .or_else(|| has_meta.then_some(row.progress.wanted_verified_bytes));
        let completed = status
            .and_then(|s| inferred_completion(&s.progress))
            .unwrap_or(row.checkpoint.complete);
        let verified = status
            .map(|s| s.progress.verified_bytes)
            .unwrap_or(row.progress.verified_bytes);
        let acquisition = snapshot.as_ref().map(|(snap, _)| &snap.progress);
        let meta = row.meta().ok();
        let counters = running
            .zip(snapshot.as_ref())
            .map_or(row.checkpoint.counters, |(r, (snap, _))| {
                r.live_counters(&snap.progress)
            });
        let transfer = status.map(if summary {
            crate::observation::transfer_summary
        } else {
            crate::observation::transfer
        });
        let tracker_message = status
            .as_ref()
            .and_then(|s| s.diagnostics.as_ref())
            .and_then(|d| {
                d.trackers
                    .iter()
                    .filter(|t| t.active)
                    .find_map(|t| t.warning.as_ref())
            });
        let tracker_error = status
            .as_ref()
            .and_then(|s| s.diagnostics.as_ref())
            .and_then(|d| {
                let mut checked = Vec::new();
                d.trackers.iter().find_map(|tracker| {
                    if checked.contains(&tracker.swarm) {
                        return None;
                    }
                    checked.push(tracker.swarm);
                    let swarm = || d.trackers.iter().filter(|t| t.swarm == tracker.swarm);
                    if swarm().any(|t| t.active && t.state == "Success") {
                        return None;
                    }
                    swarm()
                        .filter(|t| t.active)
                        .find_map(|t| t.error.as_ref())
                        .or_else(|| swarm().find_map(|t| t.error.as_ref()))
                })
            });
        let settings = if summary {
            json!({
                "download_limit": row.settings.download_limit,
                "upload_limit": row.settings.upload_limit,
                "seed_ratio": row.settings.seed_ratio,
                "seed_time": row.settings.seed_time,
                "sequential": row.settings.sequential,
                "prioritize_first_last": row.settings.prioritize_first_last,
                "trackers": row.settings.trackers,
                "announce_all_tiers": row.settings.announce_all_tiers,
                "dht": row.settings.dht,
                "pex": row.settings.pex,
                "web_seeds": row.settings.web_seeds,
            })
        } else {
            json!(&row.settings)
        };
        let mut view = json!({"id":row.id,"name":meta.as_ref().map(|m|String::from_utf8_lossy(m.name()).into_owned()),
            "intent":row.intent,"state":phase,"output_dir":(!row.remote).then_some(&row.output_dir),"remote":row.remote,"settings":settings,
            "private":meta.as_ref().map(|m| m.is_private()),
            "verified_bytes":verified,"total_bytes":meta.as_ref().map(|m|m.layout().total_length()),
            "data_bytes":row.parsed.is_some().then_some(row.progress.data_bytes),
            "downloaded_bytes":counters.downloaded,"uploaded_bytes":counters.uploaded,"seed_seconds":counters.seed_seconds,
            "hash_failed_bytes":counters.hash_failed_bytes,"hash_failed_pieces":counters.hash_failed_pieces,
            "completed":completed,"wanted_bytes":wanted_bytes,"wanted_verified_bytes":wanted_verified_bytes,
            "added_at":row.added_at,"completed_at":row.checkpoint.completed_at,
            "last_download_at":counters.last_download_at,"last_upload_at":counters.last_upload_at,
            "format":match row.identity {
                TorrentIdentity::Hybrid(..) => "hybrid",
                TorrentIdentity::V1(_) => "v1",
                TorrentIdentity::V2(_) => "v2",
            },
            "v1":row.identity.v1().map(|hash| hash.to_string()),"v2":row.identity.v2().map(|hash| hash.to_string()),"metadata_ready":row.parsed.is_some(),
            "info_validated":row.parsed.is_some() || acquisition.as_ref().is_some_and(|p| p.info_validated),
            "hash_bytes":acquisition.as_ref().map_or(0, |p| p.hash_bytes),
            "hash_total_bytes":acquisition.as_ref().map_or(0, |p| p.hash_total_bytes),
            "layers_pending":meta.is_some_and(|meta| meta.layers_pending()),
            "completed_announces":row.checkpoint.completed_announces.iter().map(|(key, delivered)|
                json!({"swarm":crate::encoding::hex_key(*key),"delivered":delivered})).collect::<Vec<_>>(),
            "last_error":row.last_error,
            "tracker_error":tracker_error,"tracker_message":tracker_message,
            "retry_at":row.retry_at,"transfer":transfer});
        if !summary {
            let raw_tiers: Vec<Vec<String>> = if let Some(tiers) = &row.settings.tracker_tiers {
                tiers.clone()
            } else if let Some(meta) = meta {
                meta.tracker_tiers()
                    .into_iter()
                    .map(|tier| {
                        tier.into_iter()
                            .filter_map(|url| String::from_utf8(url).ok())
                            .collect()
                    })
                    .collect()
            } else if let Some(uri) = &row.magnet {
                spill::protocol::magnet::Magnet::parse(uri, Default::default())
                    .map(|magnet| {
                        magnet
                            .trackers()
                            .filter_map(|url| std::str::from_utf8(url).ok().map(|s| vec![s.into()]))
                            .collect()
                    })
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let mut seen = std::collections::HashSet::new();
            let effective_tiers: Vec<Vec<String>> = raw_tiers
                .into_iter()
                .map(|tier| {
                    tier.into_iter()
                        .filter(|url| {
                            spill::engine::settings::is_valid_tracker_url(url)
                                && seen.insert(url.clone())
                        })
                        .collect::<Vec<_>>()
                })
                .filter(|tier| !tier.is_empty())
                .collect();
            view.as_object_mut()
                .unwrap()
                .insert("tracker_tiers".into(), json!(effective_tiers));
        }
        view
    }
    pub fn file_verified_bytes(&self, row: &Row) -> io::Result<Vec<u64>> {
        let Some(meta) = row.parsed.as_deref() else {
            return Ok(Vec::new());
        };
        if let Some(running) = self.running.get(&row.id)
            && running.handle.snapshot().progress.recovered
            && let Some(verified) = running.handle.file_verified_bytes()
        {
            return Ok(verified);
        }
        let layout = meta.layout();
        if row.remote {
            if let Some(header) = self.db.remote_load(&row.id).map_err(io_error)? {
                return Ok(spill::engine::selection::file_verified_bytes(
                    layout,
                    &header.verified,
                ));
            }
        } else if !row.checkpoint.resume.is_empty()
            && let Ok(resume) = spill::protocol::resume::decode(meta, &row.checkpoint.resume)
        {
            return Ok(spill::engine::selection::file_verified_bytes(
                layout,
                &resume.verified,
            ));
        }
        Ok(vec![0; layout.files().len()])
    }
    pub fn add_peers(&self, id: &str, peers: &[std::net::SocketAddr]) -> io::Result<()> {
        let running = self
            .running
            .get(id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "torrent is not running"))?;
        running.handle.add_peers(peers)
    }
    pub async fn reannounce(
        &self,
        hash: spill::protocol::identity::TorrentIdentity,
    ) -> io::Result<()> {
        let observer = self
            .session
            .torrent(hash)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "torrent is not running"))?;
        observer.reannounce();
        Ok(())
    }
    fn failure(&mut self, id: &str, error: io::Error) {
        if self.running.get(id).is_some_and(|r| r.quarantined) {
            tracing::error!(torrent_id = id, %error, "torrent_quarantined");
        } else {
            match self.db.failure(id, &error) {
                Ok(()) => {
                    if self.failure_recording_failed {
                        tracing::info!("torrent_failure_record_recovered");
                    }
                    self.failure_recording_failed = false;
                    if let Ok(Some(row)) = self.db.row(id)
                        && row.retry_at > 0
                    {
                        self.retry_deadlines.insert((row.retry_at, id.to_owned()));
                    }
                }
                Err(catalog_error) => {
                    if !self.failure_recording_failed {
                        tracing::error!(torrent_id = id, %error, %catalog_error, "torrent_failure_record_failed");
                    }
                    self.failure_recording_failed = true;
                }
            }
        }
    }
    pub async fn save_dht(&self) {
        let result = async {
            if let Some(saved) = self.session.dht_state().await? {
                self.db.save_dht(saved).map_err(io_error)?;
            }
            Ok::<_, io::Error>(())
        }
        .await;
        if let Err(e) = result {
            tracing::warn!(error = %e, "dht_state_save_failed");
        }
    }
    fn sample_running(
        &mut self,
        id: &str,
        batch: &mut Vec<(String, catalog::Counters, Option<bool>)>,
        goal_reached: &mut Vec<String>,
    ) -> io::Result<bool> {
        let was_complete = self.running[id].complete;
        let sampled = {
            let running = self.running.get_mut(id).expect("running execution");
            Self::sample_into(&self.db, id, running, false, batch)
        };
        match sampled {
            Err(e) => {
                self.failure(id, e);
                return Ok(false);
            }
            Ok(CheckpointState::Dirty) => {
                let running = &self.running[id];
                if running.checkpoint_due.is_none() {
                    let due = running.saved + CHECKPOINT_INTERVAL;
                    self.set_checkpoint_due(id, Some(due));
                }
            }
            Ok(CheckpointState::Flushed) => {
                let running = &self.running[id];
                let next = (running.previous.phase == TorrentPhase::Seeding)
                    .then(|| running.saved + CHECKPOINT_INTERVAL);
                self.set_checkpoint_due(id, next);
            }
            Ok(CheckpointState::Unchanged) => {
                let running = &self.running[id];
                if running.previous.phase == TorrentPhase::Seeding
                    && running.checkpoint_due.is_none()
                {
                    let due = running.saved + CHECKPOINT_INTERVAL;
                    self.set_checkpoint_due(id, Some(due));
                }
            }
        }
        let complete_changed = self.running[id].complete != was_complete;
        if let Some(row) = self.db.row(id).map_err(io_error)? {
            let running = &self.running[id];
            if !running.recheck && seed_goal(&row, running.complete, &running.counters) {
                goal_reached.push(id.to_owned());
            } else {
                let deadline = seed_deadline(&row, running);
                self.set_seed_deadline(id, deadline);
            }
        }
        Ok(complete_changed)
    }
    async fn pause_goals(&mut self, goal_reached: Vec<String>) -> bool {
        let any = !goal_reached.is_empty();
        for id in goal_reached {
            match self.stop_inner(&id, true).await {
                Ok(()) => {
                    if let Err(e) = self.db.intent(&id, Intent::Paused) {
                        self.failure(&id, io_error(e));
                    }
                }
                Err(e) => self.failure(&id, e),
            }
        }
        any
    }
    async fn sample_dirty(&mut self) -> io::Result<bool> {
        let ids = self.events.take();
        if ids.is_empty() {
            return Ok(false);
        }
        let mut pending_checkpoints = Vec::new();
        let mut goal_reached = Vec::new();
        let mut need_reconcile = false;
        for id in ids {
            let Some(running) = self.running.get(&id) else {
                continue;
            };
            if running.quarantined {
                continue;
            }
            if running.handle.is_finished() {
                if let Err(e) = self.stop_inner(&id, true).await {
                    self.failure(&id, e);
                }
                need_reconcile = true;
                continue;
            }
            if self.sample_running(&id, &mut pending_checkpoints, &mut goal_reached)? {
                need_reconcile = true;
            }
        }
        self.flush_checkpoint_batch(&pending_checkpoints);
        if self.pause_goals(goal_reached).await {
            need_reconcile = true;
        }
        Ok(need_reconcile)
    }
    pub async fn process_events(&mut self) -> io::Result<Option<Instant>> {
        if self.sample_dirty().await? {
            self.reconcile_inner().await?;
        }
        Ok(self.next_deadline())
    }
    pub async fn on_deadline(&mut self) -> io::Result<Option<Instant>> {
        let now = Instant::now();
        let mut need_reconcile = false;
        let mut batch = Vec::new();
        while let Some(&(at, _)) = self.checkpoint_deadlines.first() {
            if at > now {
                break;
            }
            let (_, id) = self.checkpoint_deadlines.pop_first().unwrap();
            let Some(running) = self.running.get_mut(&id) else {
                continue;
            };
            running.checkpoint_due = None;
            if running.quarantined {
                continue;
            }
            if running.handle.is_finished() {
                self.events.mark(&id);
                continue;
            }
            let was_complete = running.complete;
            let result = Self::sample_into(&self.db, &id, running, true, &mut batch);
            let seeding = running.previous.phase == TorrentPhase::Seeding;
            let saved = running.saved;
            let complete_changed = running.complete != was_complete;
            let next = match result {
                Err(e) => {
                    self.failure(&id, e);
                    seeding.then(|| Instant::now() + CHECKPOINT_INTERVAL)
                }
                Ok(_) => {
                    if complete_changed {
                        self.events.mark(&id);
                        need_reconcile = true;
                    }
                    seeding.then(|| saved + CHECKPOINT_INTERVAL)
                }
            };
            self.set_checkpoint_due(&id, next);
        }
        self.flush_checkpoint_batch(&batch);

        let mut goal_reached = Vec::new();
        let mut batch = Vec::new();
        while let Some(&(at, _)) = self.seed_deadlines.first() {
            if at > now {
                break;
            }
            let (_, id) = self.seed_deadlines.pop_first().unwrap();
            let Some(running) = self.running.get_mut(&id) else {
                continue;
            };
            running.seed_deadline = None;
            if running.quarantined || running.recheck {
                continue;
            }
            if running.handle.is_finished() {
                self.events.mark(&id);
                need_reconcile = true;
                continue;
            }
            if self.sample_running(&id, &mut batch, &mut goal_reached)? {
                need_reconcile = true;
            }
        }
        self.flush_checkpoint_batch(&batch);
        if self.pause_goals(goal_reached).await {
            need_reconcile = true;
        }

        let now_unix = catalog::now();
        if need_reconcile
            || self
                .retry_deadlines
                .first()
                .is_some_and(|&(retry_at, _)| retry_at <= now_unix)
        {
            self.reconcile_inner().await?;
        }
        Ok(self.next_deadline())
    }
    pub async fn reconcile(&mut self) -> io::Result<()> {
        self.reconcile_inner().await?;
        self.events.wake();
        Ok(())
    }
    pub async fn reconcile_and_schedule(&mut self) -> io::Result<Option<Instant>> {
        self.reconcile_inner().await?;
        Ok(self.next_deadline())
    }
    async fn reconcile_inner(&mut self) -> io::Result<()> {
        let _ = self.sample_dirty().await?;
        let rows = self.db.rows().map_err(io_error)?;
        let pending_retirements = self.db.pending_retirements();
        self.retry_deadlines.clear();
        let now_unix = catalog::now();
        let (running, queued): (Vec<_>, Vec<_>) = rows
            .iter()
            .partition(|row| self.running.contains_key(&row.id));
        let (mut downloads, mut seeds) = (0, 0);
        for row in running.into_iter().chain(queued) {
            // Re-recording would keep advancing the persisted retry backoff.
            if self.running.get(&row.id).is_some_and(|r| r.quarantined) {
                continue;
            }
            if matches!(row.intent, Intent::RemoveKeep | Intent::RemoveDelete) {
                if row.retry_at > now_unix {
                    self.retry_deadlines.insert((row.retry_at, row.id.clone()));
                    continue;
                }
                if let Err(e) = self
                    .remove_inner(&row.id, row.intent == Intent::RemoveDelete)
                    .await
                {
                    self.failure(&row.id, e);
                }
                continue;
            }
            let (complete, counters) = match self.running.get(&row.id) {
                Some(r) if row.settings.seed_time != 0 && r.complete && !r.recheck => {
                    let snap = r.handle.snapshot();
                    (r.complete, r.live_counters(&snap.progress))
                }
                Some(r) => (r.complete, r.counters),
                None => (row.checkpoint.complete, row.checkpoint.counters),
            };
            let goal = seed_goal(row, complete, &counters);
            let superseded_download =
                !complete && row.intent == Intent::Run && pending_retirements.contains(&row.id);
            if row.intent == Intent::Paused || goal || superseded_download {
                match self.stop_inner(&row.id, true).await {
                    Ok(()) => {
                        if goal && let Err(e) = self.db.intent(&row.id, Intent::Paused) {
                            self.failure(&row.id, io_error(e));
                        }
                    }
                    Err(e) => self.failure(&row.id, e),
                }
                continue;
            }
            if !self.running.contains_key(&row.id) && row.retry_at > now_unix {
                self.retry_deadlines.insert((row.retry_at, row.id.clone()));
                continue;
            }
            let (used, cap) = if complete && row.intent != Intent::Recheck {
                (&mut seeds, self.config.active_seeds)
            } else {
                (&mut downloads, self.config.active_downloads)
            };
            if *used >= cap {
                if let Err(e) = self.stop_inner(&row.id, true).await {
                    self.failure(&row.id, e);
                }
                continue;
            }
            *used += 1;
            if !self.running.contains_key(&row.id) && row.retry_at <= now_unix {
                let handle = match self.start(row) {
                    Ok(handle) => handle,
                    Err(error) => {
                        self.failure(&row.id, error);
                        continue;
                    }
                };
                let watcher = spawn_watcher(handle.clone(), row.id.clone(), self.events.clone());
                self.running.insert(
                    row.id.clone(),
                    Running {
                        handle,
                        watcher,
                        recheck: row.intent == Intent::Recheck,
                        counters: row.checkpoint.counters,
                        complete: row.checkpoint.complete,
                        previous: Default::default(),
                        saved: Instant::now(),
                        checkpoint_due: None,
                        seed_deadline: None,
                        quarantined: false,
                    },
                );
            }
        }
        Ok(())
    }
    pub async fn joined_shutdown(&mut self) -> io::Result<()> {
        self.checkpoint_deadlines.clear();
        self.seed_deadlines.clear();
        self.retry_deadlines.clear();
        let draining: Vec<_> = self.running.drain().collect();
        let mut joining = tokio::task::JoinSet::new();
        for (id, running) in draining {
            running.watcher.abort();
            running.handle.request_stop();
            joining.spawn(async move {
                let result = running.handle.stop().await;
                let outcome = running.handle.outcome().await;
                (id, running, result, outcome)
            });
        }
        let mut result = Ok(());
        let mut batch = Vec::new();
        while let Some(joined) = joining.join_next().await {
            let (id, mut running, stop_result, outcome) = match joined {
                Ok(item) => item,
                Err(error) => {
                    result = Err(io::Error::other(error));
                    continue;
                }
            };
            if !outcome.cleanup_complete {
                let first = !running.quarantined;
                running.quarantined = true;
                self.running.insert(id.clone(), running);
                if first {
                    let error = stop_result
                        .as_ref()
                        .expect_err("unproven cleanup must fail");
                    if let Err(e) = self.db.failure(&id, error).map_err(io_error) {
                        result = Err(e);
                    }
                }
                if let Err(e) = stop_result {
                    result = Err(e);
                }
                continue;
            }
            if let Err(e) = Self::sample_into(&self.db, &id, &mut running, true, &mut batch) {
                result = Err(e);
            }
            if running.recheck && outcome.recheck_finished {
                if let Err(e) = self
                    .db
                    .checkpoint(&id, |c| c.complete = outcome.wanted_complete)
                    .map_err(io_error)
                {
                    result = Err(e);
                }
                if let Err(e) = self.db.intent(&id, Intent::Paused).map_err(io_error) {
                    result = Err(e);
                }
            }
            if let Err(error) = stop_result
                && let Err(e) = self.db.failure(&id, &error).map_err(io_error)
            {
                result = Err(e);
            }
        }
        if let Err(e) = self.db.checkpoint_batch(&batch).map_err(io_error) {
            result = Err(e);
        }
        if let Err(e) = self.session.shutdown().await {
            result = Err(e);
        }
        self.save_dht().await;
        result
    }
    pub fn remote_destination(&self, row: &Row) -> io::Result<Destination> {
        if let (Some(client), Some(config)) = (&self.remote, &self.config.remote_storage) {
            return Ok(Destination::Remote(crate::remote_storage::destination(
                client,
                &config.prefix,
                &self.db,
                row,
            )));
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "remote storage is not configured in this daemon",
        ))
    }
    fn start(&self, row: &Row) -> io::Result<TorrentHandle> {
        let span = tracing::info_span!("torrent", torrent_id = %row.id);
        let _entered = span.enter();
        tracing::info!(retry = row.retry_at != 0, "torrent_starting");
        let source = match &row.parsed {
            Some(meta) => TorrentSource::Metainfo(meta.as_ref().clone()),
            None => TorrentSource::Magnet(
                spill::protocol::magnet::Magnet::parse(
                    row.magnet.as_deref().expect("catalog source"),
                    Default::default(),
                )
                .map_err(io_error)?,
            ),
        };
        let destination = if row.remote {
            self.remote_destination(row)?
        } else {
            match &row.created_files {
                Some(binding) => Destination::Recover {
                    root: row.output_dir.clone(),
                    state: RecoveryState {
                        binding: binding.as_ref().clone(),
                        resume: (!row.checkpoint.resume.is_empty())
                            .then(|| row.checkpoint.resume.to_vec()),
                        completed_announces: row.checkpoint.completed_announces.clone(),
                    },
                },
                None if row.adopt_partial => Destination::AdoptPartial(row.output_dir.clone()),
                None => Destination::Open(row.output_dir.clone()),
            }
        };
        let mut options = TorrentOptions::new(source, destination);
        options.profile = self.config.profile();
        if row.checkpoint.complete && row.intent != Intent::Recheck {
            options.profile.write_queue_bytes = options
                .profile
                .write_queue_bytes
                .min(crate::config::SEED_QUEUE_BYTES);
        }
        options.settings = row.settings.transfer_settings();
        options.diagnostics = true;
        options.log_peer_endpoints = self.config.logging.peer_endpoints;
        options.run = if row.intent == Intent::Recheck {
            RunPolicy::Recheck
        } else {
            RunPolicy::Persistent
        };
        let resolved_db = self.db.clone();
        let resolved_id = row.id.clone();
        let binding_db = self.db.clone();
        let binding_id = row.id.clone();
        let checkpoint_db = self.db.clone();
        let checkpoint_id = row.id.clone();
        let announce_db = self.db.clone();
        let announce_id = row.id.clone();
        options.persistence = Persistence {
            resolved: Some(Box::new(move |meta| {
                resolved_db
                    .resolved(&resolved_id, meta)
                    .map_err(|error| match error {
                        catalog::Error::Duplicate => {
                            spill::engine::profile::AdmissionError::Duplicate.into()
                        }
                        _ => io_error(error),
                    })
            })),
            binding: Some(Box::new(move |binding| {
                binding_db.bind(&binding_id, &binding).map_err(io_error)
            })),
            checkpoint: Some(Box::new(move |resume| {
                checkpoint_db
                    .checkpoint(&checkpoint_id, |c| c.resume = Arc::from(resume))
                    .map_err(io_error)
            })),
            completion_announce: Some(Box::new(move |key, delivered| {
                announce_db
                    .checkpoint(&announce_id, |c| {
                        if let Some((_, state)) = c
                            .completed_announces
                            .iter_mut()
                            .find(|(swarm, _)| *swarm == key)
                        {
                            *state = delivered;
                        } else {
                            c.completed_announces.push((key, delivered));
                        }
                    })
                    .map_err(io_error)
            })),
        };
        self.session.admit(options)
    }
    pub fn set_torrent_bandwidth(&self, id: &str, download: u64, upload: u64) {
        if let Some(running) = self.running.get(id) {
            running.handle.set_bandwidth_limits(download, upload);
        }
    }
    pub fn set_torrent_file_priorities(
        &self,
        id: &str,
        priorities: &[spill::engine::selection::FilePriority],
    ) -> io::Result<bool> {
        let Some(running) = self.running.get(id) else {
            return Ok(false);
        };
        if running.recheck || running.quarantined {
            return Ok(false);
        }
        match running.handle.set_file_priorities(priorities) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(false),
            Err(error) => Err(error),
        }
    }
    pub fn set_torrent_picking_policy(
        &self,
        id: &str,
        sequential: bool,
        prioritize_first_last: bool,
    ) -> io::Result<bool> {
        let Some(running) = self.running.get(id) else {
            return Ok(false);
        };
        if running.recheck || running.quarantined {
            return Ok(false);
        }
        match running
            .handle
            .set_picking_policy(sequential, prioritize_first_last)
        {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(false),
            Err(error) => Err(error),
        }
    }
    pub fn set_torrent_tracker_tiers(
        &self,
        id: &str,
        tiers: Option<Vec<Vec<String>>>,
    ) -> io::Result<bool> {
        let Some(running) = self.running.get(id) else {
            return Ok(false);
        };
        if running.recheck || running.quarantined {
            return Ok(false);
        }
        match running.handle.set_tracker_tiers(tiers) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(false),
            Err(error) => Err(error),
        }
    }
    pub fn set_bandwidth(&self, download: Option<u64>, upload: Option<u64>) -> Value {
        let (current_download, current_upload) = self.session.bandwidth_limits();
        self.session.set_bandwidth_limits(
            download.unwrap_or(current_download),
            upload.unwrap_or(current_upload),
        );
        self.bandwidth()
    }
    fn bandwidth(&self) -> Value {
        let (download, upload) = self.session.bandwidth_limits();
        json!({"download_limit": download, "upload_limit": upload})
    }
    pub async fn health(&self) -> Value {
        json!({"version":env!("CARGO_PKG_VERSION"),"pid":std::process::id(),"running":self.running.len(),"listen":self.session.local_addr(),
            "web_listen":self.config.web_listen,
            "download_dir":self.config.download_dir,
            "state_dir":self.config.state_dir,
            "advertised_port":self.session.advertised_port(),
            "port_mapping":self.session.port_mapping(),"admission_closed":self.session.admission_closed(),
            "network":self.session.network_status().await,
            "bandwidth":self.bandwidth(),
            "logging":{"file_enabled":self.config.logging.file_enabled,
                "path":self.config.state_dir.join("debug.log"),
                "events_dropped":self.logging.events_dropped.load(Ordering::Relaxed),
                "write_failed":self.logging.write_failed.load(Ordering::Relaxed)}})
    }
}
