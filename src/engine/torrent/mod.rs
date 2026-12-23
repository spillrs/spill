//! One task per torrent owns discovery, peers and the picker. Storage runs in
//! one separate bounded writer task. Network consent is explicit; stop then join
//! before releasing storage or starting a replacement torrent owner.

mod admission;
mod discovery;
mod lifecycle;
mod metadata;
pub(in crate::engine) mod observation;
mod options;
mod runtime;
pub(in crate::engine) mod shell;
pub mod telemetry;

use crate::engine::{profile::Profile, provisioning::DestinationBinding};
use crate::protocol::{identity::TorrentIdentity, magnet::Magnet, metainfo::OwnedMetainfo};
use std::{
    io,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, watch},
    task::JoinHandle,
};
use tracing::Instrument;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum Inspection {
    None,
    Metadata,
    RequirePieceLayers,
}

/// Validated metainfo or a parsed magnet whose metadata the engine will resolve.
#[derive(Clone, Debug)]
pub enum TorrentSource {
    Metainfo(OwnedMetainfo),
    Magnet(Magnet),
}

/// Payload policy within an existing root directory. Existing partial files
/// require recorded recovery authority; a resume bitmap alone is insufficient.
#[derive(Clone, Debug)]
pub enum Destination {
    /// Create payload or verify and adopt an already complete read-only seed.
    Open(PathBuf),
    /// Create new payload, refusing existing files. Skip the initial piece scan
    /// unless explicitly rechecking.
    Create(PathBuf),
    /// Verify an existing read-only seed without taking write/delete authority.
    Adopt(PathBuf),
    /// Opt-in writable adoption of an existing directory or partial payload:
    /// opens existing regular files in place (resizing if needed), creates
    /// missing files as `.part`, and verifies every piece to retain matching
    /// data and download only missing or mismatched pieces.
    AdoptPartial(PathBuf),
    /// Like [`Destination::AdoptPartial`], but only check pieces overlapping
    /// the initial selection. Other pieces remain unverified. An explicit
    /// [`RunPolicy::Recheck`] still checks the entire torrent.
    AdoptSelected(PathBuf),
    /// Reopen payload authorized by a previous binding in its original root.
    Recover { root: PathBuf, state: RecoveryState },
    /// Store verified pieces as S3 objects with external checkpoint persistence.
    Remote(crate::engine::storage::remote::RemoteDestination),
}

/// Latest acknowledged recovery records. Persist the binding together with its
/// original root directory; preserve resume bytes unchanged. Treat the serialized
/// format as an opaque record tied to the spill version.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RecoveryState {
    pub binding: DestinationBinding,
    pub resume: Option<Vec<u8>>,
    /// Per-swarm completion delivery: false is pending, true is acknowledged.
    /// Keys are SHA-1 hashes or SHA-256 prefixes, not full torrent identities.
    pub completed_announces: Vec<([u8; 20], bool)>,
}

impl RecoveryState {
    /// Update or insert completion-announce delivery state for one swarm key.
    pub fn record_announce(&mut self, swarm: [u8; 20], delivered: bool) {
        if let Some((_, state)) = self
            .completed_announces
            .iter_mut()
            .find(|(key, _)| *key == swarm)
        {
            *state = delivered;
        } else {
            self.completed_announces.push((swarm, delivered));
        }
    }
}

/// Acknowledge an encoded resume checkpoint. Failure fails the execution.
pub type Checkpoint = Box<dyn Fn(Vec<u8>) -> io::Result<()> + Send + Sync>;

/// Acknowledge completion delivery for one swarm's discovery key.
pub type AnnounceCheckpoint = Box<dyn Fn([u8; 20], bool) -> io::Result<()> + Send + Sync>;

/// Optional durable-record acknowledgements; failures fail the execution.
/// Callbacks run on blocking threads and remain owned through stop. They must not
/// synchronously wait on this execution or session shutdown.
///
/// Initial metadata acknowledgement precedes destination preparation; rebuilt-layer
/// acknowledgement precedes its full-mode checkpoint. Binding acknowledgement
/// precedes file creation; checkpoint acknowledgement precedes content completion.
/// Tracker-delivery acknowledgement precedes advancing delivery state. Stop and
/// shutdown join callbacks already in progress without a hard deadline.
#[derive(Default)]
pub struct Persistence {
    /// Acknowledge magnet metainfo and background hybrid layer rebuilds.
    /// Content completion does not wait for rebuilt layers; stop can cancel the rebuild.
    pub resolved: Option<Box<dyn Fn(OwnedMetainfo) -> io::Result<()> + Send + Sync>>,
    /// Acknowledge the destination binding before creating or modifying payload files.
    /// For [`Destination::AdoptPartial`] and [`Destination::AdoptSelected`],
    /// this callback can be invoked twice: first with a
    /// pending adoption binding before sizing or creating files, and again with the finalized
    /// binding once provisioning completes. Callers should replace any previously stored binding.
    pub binding: Option<Box<dyn Fn(DestinationBinding) -> io::Result<()> + Send + Sync>>,
    pub checkpoint: Option<Checkpoint>,
    /// Persist completion delivery separately for each swarm key.
    pub completion_announce: Option<AnnounceCheckpoint>,
}

/// Execution inputs. Construct with [`Self::new`], then set policy, resource
/// budgets, discovery settings, diagnostics, and optional persistence callbacks.
pub struct TorrentOptions {
    pub source: TorrentSource,
    pub destination: Destination,
    pub profile: Profile,
    pub settings: crate::engine::settings::TorrentSettings,
    pub run: RunPolicy,
    /// Initial direct peers; must be empty for private metainfo.
    pub initial_peers: Vec<SocketAddr>,
    pub diagnostics: bool,
    pub log_peer_endpoints: bool,
    /// Optional deadline to abort an incomplete transfer after no useful progress.
    pub no_progress_timeout: Option<Duration>,
    pub persistence: Persistence,
}

/// Session authority is either fully online or absent for an offline recheck.
pub(in crate::engine) enum Networking {
    Online(Network),
    Recheck,
}
pub(in crate::engine) struct Network {
    pub(in crate::engine) seed_files: Arc<crate::engine::provisioning::seed_files::Pool>,
    pub(in crate::engine) metadata_budget: Arc<crate::engine::session::metadata_budget::Budget>,
    pub(in crate::engine) peer_slots: Arc<tokio::sync::Semaphore>,
    pub(in crate::engine) incoming:
        Arc<std::sync::Mutex<crate::engine::session::incoming::Incoming>>,
    pub(in crate::engine) advertised_port: watch::Receiver<u16>,
    pub(in crate::engine) mapping: watch::Receiver<crate::engine::session::port_map::Status>,
    pub(in crate::engine) sockets: tokio::sync::mpsc::Receiver<crate::engine::session::Inbound>,
    pub(in crate::engine) dial_queue: crate::engine::session::dial::Queue,
    pub(in crate::engine) utp: bool,
    pub(in crate::engine) families: [bool; 2],
    pub(in crate::engine) tracker_http: crate::engine::network::HttpClients,
    pub(in crate::engine) tracker_udp: crate::engine::session::udp::Transport,
    pub(in crate::engine) allow_local_network: bool,
    pub(in crate::engine) dht: Option<Arc<crate::engine::session::dht::Dht>>,
    pub(in crate::engine) lsd: Option<crate::engine::session::lsd::Handle>,
}

#[derive(Clone, Default)]
pub(in crate::engine) enum TrackerTiersUpdate {
    #[default]
    Unchanged,
    Set(Option<Vec<Vec<String>>>),
}

/// Fully constructed runtime inputs; no builder placeholders or consumed storage.
pub(in crate::engine) struct RuntimeOptions {
    pub(in crate::engine) reannounce: watch::Receiver<()>,
    pub(in crate::engine) file_priorities:
        watch::Receiver<Option<crate::engine::selection::FileSelection>>,
    pub(in crate::engine) picking_policy: watch::Receiver<(bool, bool)>,
    pub(in crate::engine) tracker_tiers: watch::Receiver<TrackerTiersUpdate>,
    pub(in crate::engine) completed_announces: Vec<([u8; 20], bool)>,
    pub(in crate::engine) announce_checkpoint:
        Arc<dyn Fn([u8; 20], bool) -> io::Result<()> + Send + Sync>,
    pub(in crate::engine) settings: crate::engine::settings::TorrentSettings,
    pub(in crate::engine) metainfo: OwnedMetainfo,
    pub(in crate::engine) profile: Profile,
    pub(in crate::engine) initial_peers: Vec<SocketAddr>,
    pub(in crate::engine) lsd_peers: Vec<([u8; 20], SocketAddr)>,
    pub(in crate::engine) dht: Option<crate::engine::session::dht::Handle>,
    run: RunPolicy,
    log_peer_endpoints: bool,
    no_progress_timeout: Option<Duration>,
    diagnostics: bool,
    selection: crate::engine::selection::FileSelection,
    pub(in crate::engine) peer_id: [u8; 20],
    bandwidth: crate::engine::bandwidth::Throttle,
}
/// Lifetime/completion policy, separate from backend durability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunPolicy {
    /// Stop after wanted completion, allowing five seconds for pending completed
    /// announces. This grace does not bound blocking callbacks or cleanup.
    UntilComplete,
    /// Explicit full verification and resume save, with no peer/discovery I/O.
    Recheck,
    /// Background service: keep serving after completion until stopped or failed.
    Persistent,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TorrentPhase {
    #[default]
    Starting,
    ResolvingMetadata,
    PreparingDestination,
    /// Pre-network resume validation and changed-piece recheck.
    Recovering,
    /// Explicit full payload verification (`RunPolicy::Recheck`).
    Checking,
    Downloading,
    Seeding,
    Stopping,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TorrentExit {
    StopRequested,
    Complete,
    NoProgress,
    Rechecked,
    Failed,
    MetadataResolved,
}

/// Terminal result, distinct from wanted-content completion. A clean incomplete
/// stop is not a successful download. Inspect `cleanup_complete` before reusing
/// a destination after failure; an I/O error can coexist with joined cleanup.
#[derive(Debug)]
pub struct TorrentOutcome {
    pub termination: TorrentExit,
    pub wanted_complete: bool,
    pub full_complete: bool,
    pub recheck_finished: bool,
    pub cleanup_complete: bool,
    pub error: Option<Arc<io::Error>>,
}
impl TorrentOutcome {
    /// Return `Ok(())` only if execution ended without error and all wanted content
    /// completed; otherwise return the execution error or an incomplete-transfer error.
    pub fn require_complete(&self) -> io::Result<()> {
        self.result()?;
        if self.wanted_complete {
            Ok(())
        } else {
            Err(self.incomplete("execution ended before wanted content completed"))
        }
    }
    fn incomplete(&self, message: &'static str) -> io::Error {
        self.result().err().unwrap_or_else(|| {
            io::Error::new(
                match self.termination {
                    TorrentExit::StopRequested => io::ErrorKind::Interrupted,
                    TorrentExit::NoProgress => io::ErrorKind::TimedOut,
                    _ => io::ErrorKind::UnexpectedEof,
                },
                message,
            )
        })
    }
    fn result(&self) -> io::Result<()> {
        self.error.as_ref().map_or(Ok(()), |error| {
            Err(io::Error::new(error.kind(), error.clone()))
        })
    }
}

/// Summary of piece-local retries. Backoff never prevents unrelated scheduling;
/// run and no-progress deadlines remain in force.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TorrentRetryStatus {
    #[default]
    Idle,
    Backoff {
        attempt: u32,
        retry_at: Instant,
    },
    Retrying {
        attempt: u32,
    },
}

/// Latest observations, not an event backlog or a durable resume record.
/// `uploaded_bytes` means socket-written payload bytes, not remote receipt.
#[derive(Clone, Debug)]
pub struct TorrentStatus {
    /// Full known hashes, including aliases learned from authenticated metainfo.
    pub identity: TorrentIdentity,
    pub progress: TorrentProgress,
    pub diagnostics: Option<Arc<TorrentDiagnostics>>,
}

#[derive(Clone, Debug, Default)]
pub struct TorrentDiagnostics {
    /// Last full diagnostic publication; none before the first sample.
    pub sampled_at: Option<Instant>,
    pub storage: Option<telemetry::StorageStatus>,
    pub holepunch: telemetry::HolepunchStatus,
    /// Most recent metadata peer rejection, retained through payload promotion.
    pub metadata_error: Option<String>,
    /// Observed uTP retransmits for this owner, retained at peer I/O close.
    pub utp_retransmits: u64,
    pub pending_contacts: usize,
    /// Free writer command slots, not bytes; zero when no writer is attached.
    pub writer_free_slots: usize,
    /// Core upload reads awaiting completion, including queued reads.
    pub upload_reads_in_flight: usize,
    /// Completed core upload reads retained until consumption or cancellation.
    pub upload_reads_finished: usize,
    pub peers: Vec<telemetry::PeerStatus>,
    pub trackers: Vec<telemetry::TrackerStatus>,
    pub web_seeds: Vec<telemetry::WebSeedStatus>,
    /// Independent lookup state for each enabled swarm.
    pub dht: Vec<telemetry::DhtStatus>,
    pub retry: TorrentRetryStatus,
}

#[derive(Clone, Debug, Default)]
pub struct TorrentProgress {
    pub phase: TorrentPhase,
    /// Validated metainfo sufficient for payload verification is available.
    pub metadata_ready: bool,
    /// Info bytes and all supplied magnet topics have passed validation.
    pub info_validated: bool,
    /// Hybrid payload uses SHA-1 until v2 layers are rebuilt from verified data.
    pub layers_pending: bool,
    /// Authenticated v2 layer bytes acquired, excluding proof siblings.
    pub hash_bytes: u64,
    pub hash_total_bytes: u64,
    pub verified_bytes: u64,
    pub total_bytes: u64,
    pub wanted_bytes: u64,
    pub wanted_verified_bytes: u64,
    pub downloaded_bytes: u64,
    /// Download verification failures only; startup/recheck failures are excluded.
    pub hash_failed_bytes: u64,
    pub hash_failed_pieces: u64,
    /// Socket-written payload bytes, not remote receipt.
    pub uploaded_bytes: u64,
    pub download_bytes_per_second: f64,
    pub upload_bytes_per_second: f64,
    /// True after writable payload files are data-synced and the completion
    /// resume checkpoint is saved. Read-only adopted seeds skip the data sync.
    pub completed: bool,
    /// Listener/discovery setup has finished; distinct from payload completion.
    pub ready: bool,
    /// Recovery has established authoritative piece availability, before discovery.
    pub recovered: bool,
    pub verified_pieces: u32,
    /// Verified piece membership, indexed by metainfo piece number.
    /// Shared immutable observation, refreshed on reporting ticks, completion
    /// and shutdown; counters remain current per piece.
    pub verified_piece_map: Arc<[bool]>,
    pub active_peers: usize,
    pub exit: Option<TorrentExit>,
    /// All owned work joined, independently of content or operational success.
    pub joined: bool,
    pub full_complete: bool,
    pub seeding_duration: Duration,
}
/// Dropping a handle does not stop its session-owned execution.
#[derive(Clone)]
pub struct TorrentHandle {
    bandwidth: crate::engine::bandwidth::Throttle,
    reannounce: watch::Sender<()>,
    file_priorities: watch::Sender<Option<crate::engine::selection::FileSelection>>,
    picking_policy: watch::Sender<(bool, bool)>,
    tracker_tiers: watch::Sender<TrackerTiersUpdate>,
    direct_peers: tokio::sync::mpsc::Sender<Vec<SocketAddr>>,
    stop: watch::Sender<bool>,
    status: watch::Receiver<TorrentStatus>,
    seeding_since: Arc<observation::SeedingTimer>,
    join: Arc<JoinBarrier>,
    hash: TorrentIdentity,
    metadata: watch::Receiver<lifecycle::Metadata>,
    recovery: Arc<std::sync::Mutex<Option<RecoveryState>>>,
    inspection: bool,
    recheck: bool,
}
impl std::fmt::Debug for TorrentHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TorrentHandle")
            .field("info_hash", &self.hash)
            .finish_non_exhaustive()
    }
}
struct JoinBarrier {
    // Keep authority alive even if the raw-cleanup finalizer itself unwinds.
    _resources: Arc<Mutex<lifecycle::Resources>>,
    state: Mutex<JoinState>,
    finished: tokio::task::AbortHandle,
}
struct JoinState {
    task: Option<JoinHandle<TorrentOutcome>>,
    outcome: Option<Arc<TorrentOutcome>>,
    status: Option<watch::Sender<TorrentStatus>>,
}
impl TorrentHandle {
    /// Identity supplied at admission, unchanged by magnet resolution.
    /// Use [`Self::snapshot`]'s identity for all learned hashes.
    pub fn info_hash(&self) -> TorrentIdentity {
        self.hash
    }
    pub fn metainfo(&self) -> Option<OwnedMetainfo> {
        self.metadata.borrow().metainfo.clone()
    }
    /// Effective file priorities once metadata is available, including BEP 53 `so=` selection.
    pub fn file_priorities(&self) -> Option<Vec<crate::engine::selection::FilePriority>> {
        self.metadata.borrow().file_priorities.clone()
    }
    /// Verified data bytes per manifest file once metadata is available,
    /// indexed like `Layout::files`. Padding and empty files report zero.
    pub fn file_verified_bytes(&self) -> Option<Vec<u64>> {
        let meta = self.metainfo()?;
        let map = self.status.borrow().progress.verified_piece_map.clone();
        Some(crate::engine::selection::file_verified_bytes_from_map(
            meta.layout(),
            &map,
        ))
    }
    /// Retain the latest acknowledged binding and checkpoints for another execution.
    /// This is an in-memory observation; use [`Persistence`] for process recovery.
    pub fn recovery(&self) -> Option<RecoveryState> {
        self.recovery.lock().unwrap().clone()
    }
    /// Wait for resolved and acknowledged metadata, or an execution failure.
    pub async fn wait_metadata(&self) -> io::Result<OwnedMetainfo> {
        let mut metadata = self.metadata.clone();
        loop {
            {
                let state = metadata.borrow();
                if let Some(error) = &state.error {
                    return Err(io::Error::new(error.kind(), error.clone()));
                }
                if state.acknowledged {
                    return Ok(state.metainfo.clone().expect("acknowledged metadata"));
                }
            }
            let outcome = tokio::select! {
                outcome = self.outcome() => outcome,
                changed = metadata.changed() => match changed {
                    Ok(()) => continue,
                    Err(_) => self.outcome().await,
                }
            };
            if metadata.borrow().acknowledged {
                continue;
            }
            return Err(outcome.incomplete("execution ended before metadata resolved"));
        }
    }
    /// Changes this execution's payload caps in bytes per second without restarting it.
    /// Zero means unlimited at the torrent level; session limits still apply.
    /// Downloads are charged when requests are sent, not when payload arrives.
    /// This does not persist caps for a later execution.
    pub fn set_bandwidth_limits(&self, download: u64, upload: u64) {
        self.bandwidth.set_local(
            tokio::time::Instant::now().into_std(),
            crate::engine::bandwidth::Limits {
                down: download,
                up: upload,
            },
        );
    }
    /// Changes this execution's file priorities without restarting it.
    /// Requires resolved metadata; rejected for metadata inspections, rechecks,
    /// or executions that are no longer running.
    /// This does not persist priorities for a later execution.
    pub fn set_file_priorities(
        &self,
        priorities: &[crate::engine::selection::FilePriority],
    ) -> io::Result<()> {
        if self.inspection {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata inspection has no payload",
            ));
        }
        if self.recheck {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "recheck cannot change file priorities",
            ));
        }
        let meta = self.metainfo().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "metadata is not available")
        })?;
        let selection =
            crate::engine::selection::FileSelection::from_priorities(meta.layout(), priorities)?;
        self.file_priorities
            .send(Some(selection))
            .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "torrent is not running"))
    }
    /// Toggles sequential piece picking on a running torrent without restarting it.
    /// Rejected for metadata inspections, rechecks, or stopped executions.
    /// This does not persist across restarts.
    pub fn set_sequential(&self, enabled: bool) -> io::Result<()> {
        self.update_picking_policy(|policy| policy.0 = enabled)
    }
    /// Toggles first/last piece priority on a running torrent without restarting it.
    /// Rejected for metadata inspections, rechecks, or stopped executions.
    /// This does not persist across restarts.
    pub fn set_prioritize_first_last(&self, enabled: bool) -> io::Result<()> {
        self.update_picking_policy(|policy| policy.1 = enabled)
    }
    /// Updates sequential and first/last piece picking atomically on a running
    /// torrent without restarting it. Rejected for metadata inspections,
    /// rechecks, or stopped executions. This does not persist across restarts.
    pub fn set_picking_policy(
        &self,
        sequential: bool,
        prioritize_first_last: bool,
    ) -> io::Result<()> {
        self.update_picking_policy(|policy| *policy = (sequential, prioritize_first_last))
    }
    fn update_picking_policy(&self, update: impl FnOnce(&mut (bool, bool))) -> io::Result<()> {
        if self.inspection {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata inspection has no payload",
            ));
        }
        if self.recheck {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "recheck cannot change picking policy",
            ));
        }
        if self.picking_policy.is_closed() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "torrent is not running",
            ));
        }
        self.picking_policy.send_if_modified(|policy| {
            let before = *policy;
            update(policy);
            *policy != before
        });
        Ok(())
    }
    /// Replaces this execution's BEP 12 tracker tiers without restarting it.
    /// `None` restores the metainfo's built-in trackers; `Some(vec![])` clears them.
    /// Rejected for metadata inspections, rechecks, or executions that are no longer running.
    /// This does not persist tracker overrides for a later execution.
    pub fn set_tracker_tiers(&self, tiers: Option<Vec<Vec<String>>>) -> io::Result<()> {
        if self.inspection {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata inspection has no payload",
            ));
        }
        if self.recheck {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "recheck cannot change tracker tiers",
            ));
        }
        if let Some(tiers) = &tiers {
            crate::engine::settings::validate_tracker_tiers(tiers)?;
        }
        self.tracker_tiers
            .send(TrackerTiersUpdate::Set(tiers))
            .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "torrent is not running"))
    }
    pub fn reannounce(&self) {
        self.reannounce.send_replace(());
    }
    /// Supply direct peer endpoints to a running torrent without restarting it.
    /// Rejected for private torrents.
    pub fn add_peers(&self, peers: &[SocketAddr]) -> io::Result<()> {
        if self.metainfo().is_some_and(|meta| meta.is_private()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "direct peers are disabled for private torrents",
            ));
        }
        if peers.len() > crate::engine::profile::MAX_QUEUED {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "too many direct peers (maximum {})",
                    crate::engine::profile::MAX_QUEUED
                ),
            ));
        }
        if peers.is_empty() {
            return Ok(());
        }
        self.direct_peers
            .try_send(peers.to_vec())
            .map_err(|error| match error {
                tokio::sync::mpsc::error::TrySendError::Full(_) => {
                    io::Error::new(io::ErrorKind::WouldBlock, "direct peer queue is full")
                }
                tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                    io::Error::new(io::ErrorKind::NotConnected, "torrent is not running")
                }
            })
    }
    /// Request terminal stop without waiting. Join cleanup before admitting a
    /// replacement that will use the same destination.
    pub fn request_stop(&self) {
        self.stop.send_replace(true);
    }
    /// Current latest-value progress, not a durable checkpoint or event history.
    pub fn snapshot(&self) -> TorrentStatus {
        let mut status = self.status.borrow().clone();
        if matches!(
            status.progress.phase,
            TorrentPhase::Seeding | TorrentPhase::Stopping
        ) {
            status.progress.seeding_duration = status
                .progress
                .seeding_duration
                .max(self.seeding_since.elapsed());
        }
        status
    }
    /// Observe the latest status; false means the final publication was consumed.
    pub async fn changed(&mut self) -> bool {
        let handle = self.clone();
        tokio::select! {
            changed = self.status.changed() => changed.is_ok(),
            _ = handle.outcome() => self.status.changed().await.is_ok(),
        }
    }
    pub fn is_finished(&self) -> bool {
        self.join.finished.is_finished()
    }
    /// Wait for selected-content completion, not termination or joined cleanup.
    /// Inspection handles have no payload and return `InvalidInput`.
    pub async fn wait_complete(&self) -> io::Result<()> {
        if self.inspection {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata inspection has no payload",
            ));
        }
        let mut status = self.status.clone();
        loop {
            if status.borrow().progress.completed {
                return Ok(());
            }
            let outcome = tokio::select! {
                outcome = self.outcome() => outcome,
                changed = status.changed() => match changed {
                    Ok(()) => continue,
                    Err(_) => self.outcome().await,
                }
            };
            if outcome.wanted_complete {
                return Ok(());
            }
            return Err(outcome.incomplete("execution ended before wanted content completed"));
        }
    }
    /// Join termination and retain its outcome. Cancellation leaves this wait
    /// joinable through another handle. Check `cleanup_complete` after failure.
    pub async fn outcome(&self) -> Arc<TorrentOutcome> {
        let mut state = self.join.state.lock().await;
        if state.outcome.is_none() {
            let result = state.task.as_mut().expect("execution task").await;
            state.task = None;
            let outcome = result.unwrap_or_else(|error| {
                let p = self.snapshot().progress;
                TorrentOutcome {
                    termination: TorrentExit::Failed,
                    wanted_complete: p.completed,
                    full_complete: p.full_complete,
                    recheck_finished: p.exit == Some(TorrentExit::Rechecked),
                    cleanup_complete: false,
                    error: Some(Arc::new(io::Error::other(error))),
                }
            });
            state
                .status
                .take()
                .expect("final status publisher")
                .send_modify(|s| {
                    s.progress.phase = TorrentPhase::Stopped;
                    s.progress.exit = Some(outcome.termination);
                    s.progress.joined = outcome.cleanup_complete;
                });
            state.outcome = Some(Arc::new(outcome));
        }
        state.outcome.as_ref().expect("terminal outcome").clone()
    }
    /// Join termination and return its error, if any. A clean incomplete stop can
    /// return `Ok`; use [`Self::wait_complete`] to require completed content.
    pub async fn join(&self) -> io::Result<()> {
        self.outcome().await.result()
    }
    /// Request stop and join termination. See [`Self::outcome`] for cleanup proof.
    pub async fn stop(&self) -> io::Result<()> {
        self.request_stop();
        self.join().await
    }
    pub(in crate::engine) fn spawn(
        options: TorrentOptions,
        bandwidth: crate::engine::bandwidth::Throttle,
        networking: Networking,
        rechecks: Arc<tokio::sync::Semaphore>,
        upload_reads: Arc<tokio::sync::Semaphore>,
        retirement: crate::engine::session::Retirement,
        inspection: Inspection,
    ) -> (Self, tokio::sync::oneshot::Sender<()>) {
        let hash = options.source.info_hash();
        let metainfo = match &options.source {
            TorrentSource::Metainfo(meta) => Some(meta.clone()),
            _ => None,
        };
        let initial = TorrentStatus {
            identity: hash,
            progress: TorrentProgress {
                metadata_ready: metainfo.is_some(),
                layers_pending: metainfo.as_ref().is_some_and(OwnedMetainfo::layers_pending),
                total_bytes: metainfo.as_ref().map_or(0, |m| m.layout().total_length()),
                ..Default::default()
            },
            diagnostics: options
                .diagnostics
                .then(|| Arc::new(TorrentDiagnostics::default())),
        };
        let recovery = Arc::new(std::sync::Mutex::new(match &options.destination {
            Destination::Recover { state, .. } => Some(state.clone()),
            _ => None,
        }));
        let file_priorities = metainfo.as_ref().map(|meta| {
            crate::engine::selection::FileSelection::from_priorities(
                meta.layout(),
                &options.settings.file_priorities,
            )
            .expect("validated file priorities")
            .file_priorities()
            .to_vec()
        });
        let (metadata, metadata_receiver) = watch::channel(lifecycle::Metadata {
            acknowledged: metainfo.is_some(),
            metainfo,
            file_priorities,
            error: None,
        });
        let (reannounce, requests) = watch::channel(());
        let (file_priorities_tx, file_priorities_rx) = watch::channel(None);
        let (picking_policy_tx, picking_policy_rx) = watch::channel((
            options.settings.sequential,
            options.settings.prioritize_first_last,
        ));
        let (tracker_tiers_tx, tracker_tiers_rx) = watch::channel(TrackerTiersUpdate::Unchanged);
        let (direct_peers, direct_peers_rx) = tokio::sync::mpsc::channel(64);
        let (stop, stopping) = watch::channel(false);
        let (status, observer) = watch::channel(initial);
        let seeding_since = Arc::new(observation::SeedingTimer::default());
        let recheck = options.run == RunPolicy::Recheck;
        let resources = Arc::new(Mutex::new(lifecycle::Resources::default()));
        let inner_resources = resources.clone();
        let inner_status = status.clone();
        let inner_seeding_since = seeding_since.clone();
        let inner_recovery = recovery.clone();
        let (start, installed) = tokio::sync::oneshot::channel();
        let resolution = retirement.clone();
        let live_bandwidth = bandwidth.clone();
        let runtime = tokio::spawn(
            async move {
                installed.await.expect("execution installed");
                lifecycle::run(
                    &mut *inner_resources.lock().await,
                    options,
                    lifecycle::Context {
                        bandwidth,
                        networking,
                        rechecks,
                        upload_reads,
                        requests,
                        file_priorities: file_priorities_rx,
                        picking_policy: picking_policy_rx,
                        tracker_tiers: tracker_tiers_rx,
                        direct_peers: direct_peers_rx,
                        stop: stopping,
                        status: inner_status,
                        seeding_since: inner_seeding_since,
                        metadata,
                        recovery: inner_recovery,
                        inspection,
                        retirement: resolution,
                    },
                )
                .await
            }
            .instrument(tracing::Span::current()),
        );
        let cleanup_resources = resources.clone();
        let terminal = status.clone();
        let task = tokio::spawn(
            async move {
                let result = runtime
                    .await
                    .unwrap_or_else(|error| Err(io::Error::other(error)));
                let drained = cleanup_resources.lock().await.drain().await;
                let result = result.and(drained);
                let p = terminal.borrow().progress.clone();
                let outcome = TorrentOutcome {
                    termination: if result.is_err() {
                        TorrentExit::Failed
                    } else {
                        p.exit.expect("terminal exit")
                    },
                    wanted_complete: p.completed,
                    full_complete: p.full_complete,
                    recheck_finished: p.exit == Some(TorrentExit::Rechecked),
                    cleanup_complete: true,
                    error: result.err().map(Arc::new),
                };
                terminal.send_modify(|s| {
                    s.progress.phase = TorrentPhase::Stopped;
                    s.progress.exit = Some(outcome.termination);
                });
                retirement.retire();
                outcome
            }
            .instrument(tracing::Span::current()),
        );
        let finished = task.abort_handle();
        (
            Self {
                hash,
                metadata: metadata_receiver,
                recovery,
                inspection: inspection != Inspection::None,
                bandwidth: live_bandwidth,
                reannounce,
                file_priorities: file_priorities_tx,
                picking_policy: picking_policy_tx,
                tracker_tiers: tracker_tiers_tx,
                direct_peers,
                stop,
                status: observer,
                seeding_since,
                recheck,
                join: Arc::new(JoinBarrier {
                    _resources: resources,
                    state: Mutex::new(JoinState {
                        task: Some(task),
                        outcome: None,
                        status: Some(status),
                    }),
                    finished,
                }),
            },
            start,
        )
    }
}
