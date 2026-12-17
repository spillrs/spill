//! Background coordinator, key storage, and per-target serialization for BEP 46 feeds.
use crate::{
    catalog::{
        self, Publication, PublicationOutcome, PublicationState, Subscription, UnpublishError,
    },
    control, encoding,
    supervisor::Supervisor,
};
use spill::{
    engine::session::dht::DhtPutReport,
    protocol::{
        dht::mutable::{MutableItem, MutableKeypair, mutable_target},
        magnet::{self, Bep46Payload, Magnet, MutableMagnet},
    },
};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, Notify, watch},
    task::JoinSet,
    time::Instant,
};

const REANNOUNCE_INTERVAL_SECS: u64 = 3600;
const REANNOUNCE_RETRY_SECS: u64 = 300;
const REPUBLISH_RETRY_SECS: u64 = 300;
const PENDING_RETRY_BASE_SECS: u64 = 2;
const PENDING_RETRY_MAX_SECS: u64 = 300;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(45);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(20);
const REANNOUNCE_TIMEOUT: Duration = Duration::from_secs(30);
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(45);
const MAX_IDLE_SLEEP: Duration = Duration::from_secs(30);
const MAX_CONCURRENT_DHT_OPS: usize = 4;
const MISSING_KEY_ERROR: &str = "missing Ed25519 key file";

pub struct PublishParams {
    pub torrent_id: String,
    pub update: Option<String>,
    pub salt: Option<String>,
    pub name: Option<String>,
    pub key_file: Option<PathBuf>,
    pub seq: Option<i64>,
    pub republish_interval_secs: Option<u64>,
}

enum RemoteDiscovery {
    Found(i64),
    Empty,
    Failed(String),
}

type WeakLockMap = std::sync::Mutex<HashMap<String, Weak<Mutex<()>>>>;

#[derive(Clone)]
pub struct Coordinator {
    supervisor: Arc<Mutex<Supervisor>>,
    // Lock order: Level 1 key_locks -> Level 2 target_locks -> Level 3 supervisor.
    key_locks: Arc<WeakLockMap>,
    target_locks: Arc<WeakLockMap>,
    immediate_polls: Arc<std::sync::Mutex<HashSet<String>>>,
    reannounce_retries: Arc<std::sync::Mutex<HashMap<String, u64>>>,
    republish_retries: Arc<std::sync::Mutex<HashMap<String, u64>>>,
    pending_retries: Arc<std::sync::Mutex<HashMap<String, (u64, u32)>>>,
    wake: Arc<Notify>,
    poll_wake: Arc<AtomicBool>,
    retirement_wake: Arc<AtomicBool>,
    has_pending_retirements: Arc<AtomicBool>,
}

impl Coordinator {
    pub fn new(supervisor: Arc<Mutex<Supervisor>>) -> Self {
        Self {
            supervisor,
            key_locks: Arc::default(),
            target_locks: Arc::default(),
            immediate_polls: Arc::default(),
            reannounce_retries: Arc::default(),
            republish_retries: Arc::default(),
            pending_retries: Arc::default(),
            wake: Arc::new(Notify::new()),
            poll_wake: Arc::new(AtomicBool::new(true)),
            retirement_wake: Arc::new(AtomicBool::new(true)),
            has_pending_retirements: Arc::new(AtomicBool::new(true)),
        }
    }

    pub fn wake_polls(&self) {
        self.poll_wake.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    pub fn request_poll(&self, target: &str) {
        self.immediate_polls
            .lock()
            .unwrap()
            .insert(target.to_owned());
        self.wake_polls();
    }

    pub fn cancel_pending_poll(&self, target: &str) {
        self.immediate_polls.lock().unwrap().remove(target);
    }

    pub fn wake_retirements(&self) {
        if self.has_pending_retirements.load(Ordering::Acquire) {
            self.retirement_wake.store(true, Ordering::Release);
            self.wake.notify_one();
        }
    }

    fn key_lock(&self, pubkey: &str) -> Arc<Mutex<()>> {
        weak_lock(&self.key_locks, pubkey)
    }

    pub fn target_lock(&self, target: &str) -> Arc<Mutex<()>> {
        weak_lock(&self.target_locks, target)
    }

    pub async fn refresh_subscription(&self, target: &str) -> Result<Subscription, control::Error> {
        self.cancel_pending_poll(target);
        let mut stop = self.supervisor.lock().await.shutdown.subscribe();
        self.poll_subscription(target, true, &mut stop)
            .await?
            .ok_or_else(|| control::Error::MissingSubscription(target.to_owned()))
    }

    pub async fn publish(&self, params: PublishParams) -> Result<Publication, control::Error> {
        if params.salt.is_some() && params.update.is_some() {
            return Err(control::Error::Invalid(
                "cannot combine --salt with --update".into(),
            ));
        }
        if params.key_file.as_ref().is_some_and(|p| !p.is_absolute()) {
            return Err(control::Error::Invalid("key_file must be absolute".into()));
        }
        if params.republish_interval_secs.is_some_and(|s| s < 60) {
            return Err(control::Error::Invalid(
                "republish_interval_secs must be at least 60".into(),
            ));
        }
        if params.seq.is_some_and(|s| s < 1) {
            return Err(control::Error::Invalid("seq must be at least 1".into()));
        }
        let parsed_salt = params
            .salt
            .as_deref()
            .map(|s| {
                magnet::parse_salt(s.as_bytes()).map_err(|e| control::Error::Invalid(e.to_string()))
            })
            .transpose()?;

        let is_update = params.update.is_some();
        let fresh_key = !is_update && params.key_file.is_none();
        let (torrent_id, info_hash, default_name, state_dir, session, mut stop, existing_meta) = {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
            let row = control::find(&supervisor.db, &params.torrent_id)?;
            let (info_hash, default_name) = validate_publishable_torrent(&row)?;
            let existing_meta = if let Some(update_id) = &params.update {
                let existing = control::find_publication(&supervisor.db, update_id)?;
                Some((
                    existing.target,
                    existing.pubkey,
                    existing.salt,
                    existing.republish_interval_secs,
                ))
            } else {
                None
            };
            (
                row.id.clone(),
                info_hash,
                default_name,
                supervisor.config.state_dir.clone(),
                supervisor.session(),
                supervisor.shutdown.subscribe(),
                existing_meta,
            )
        };

        let (kp, pubkey_hex, salt, target, seed_to_install, default_interval) =
            if let Some((existing_target, existing_pubkey, existing_salt, existing_interval)) =
                existing_meta
            {
                let (kp, seed_to_install) = if let Some(key_path) = params.key_file {
                    let (seed, kp) = load_key_file(key_path).await?;
                    if encoding::hex_key(kp.public_key()) != existing_pubkey {
                        return Err(control::Error::Invalid(
                            "key file does not match publication public key".into(),
                        ));
                    }
                    (kp, Some(seed))
                } else {
                    let kp = load_stored_key(state_dir.clone(), existing_pubkey.clone())
                        .await?
                        .ok_or_else(|| {
                            control::Error::Invalid(format!(
                                "{MISSING_KEY_ERROR}; restore it or pass --key-file"
                            ))
                        })?;
                    (kp, None)
                };
                (
                    kp,
                    existing_pubkey,
                    existing_salt,
                    existing_target,
                    seed_to_install,
                    existing_interval,
                )
            } else {
                let (seed, kp) = if let Some(key_path) = params.key_file {
                    load_key_file(key_path).await?
                } else {
                    let mut seed = [0u8; 32];
                    getrandom::fill(&mut seed).map_err(io::Error::other)?;
                    (seed, MutableKeypair::from_seed(seed))
                };
                let pubkey_hex = encoding::hex_key(kp.public_key());
                let salt = parsed_salt.unwrap_or_default();
                let target = encoding::hex_key(mutable_target(&kp.public_key(), &salt).0);
                (kp, pubkey_hex, salt, target, Some(seed), 3600)
            };

        let name = params.name.or(Some(default_name));
        let payload = Bep46Payload {
            info_hash,
            name: name.as_deref().map(|n| n.as_bytes().to_vec()),
        };
        let payload_bytes = payload
            .encode()
            .map_err(|e| control::Error::Invalid(e.to_string()))?;
        let republish_interval_secs = params.republish_interval_secs.unwrap_or(default_interval);

        // Lock ordering avoids stale CAS on concurrent updates while never holding Level 1 across
        // network I/O or inverting Level 1 -> Level 2:
        // - For --update: restore imported key (if any) under Level 1 alone, release Level 1, then
        //   hold Level 2 target_lock across BOTH remote discovery and DHT put.
        // - For new publications: run discovery unlocked first, then acquire Level 1 -> Level 2.
        let (discovery, key_guard, _target_guard, install_under_lock) = if is_update {
            if let Some(seed) = seed_to_install {
                let _key_guard = self.key_lock(&pubkey_hex).lock_owned().await;
                install_key_file(state_dir.clone(), pubkey_hex.clone(), seed).await?;
            }
            let target_guard = self.target_lock(&target).lock_owned().await;
            let discovery =
                discover_remote_seq(&session, kp.public_key(), &salt, &mut stop).await?;
            (discovery, None, target_guard, None)
        } else {
            let discovery =
                discover_remote_seq(&session, kp.public_key(), &salt, &mut stop).await?;
            let key_guard = seed_to_install.map(|_| self.key_lock(&pubkey_hex));
            let key_guard = match key_guard {
                Some(lock) => Some(lock.lock_owned().await),
                None => None,
            };
            let target_guard = self.target_lock(&target).lock_owned().await;
            (discovery, key_guard, target_guard, seed_to_install)
        };

        let (item, pending_pub) = {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
            let row = supervisor
                .db
                .row(&torrent_id)?
                .ok_or_else(|| control::Error::Missing(torrent_id.clone()))?;
            let (rechecked_ih, _) = validate_publishable_torrent(&row)?;
            if rechecked_ih != info_hash {
                return Err(control::Error::Invalid(
                    "torrent identity changed during publish".into(),
                ));
            }
            let existing_pub = supervisor.db.publication(&target)?;
            if is_update && existing_pub.is_none() {
                return Err(control::Error::MissingPublication(target.clone()));
            }
            if !is_update && existing_pub.is_some() {
                return Err(control::Error::Invalid(
                    "publication already exists for this key and salt; use --update".into(),
                ));
            }
            let local_seq = existing_pub.as_ref().map(|p| p.seq);
            let history_seq = supervisor.db.publication_max_seq(&target)?;
            let has_local_history = local_seq.is_some() || history_seq.is_some();

            let verified_remote_seq = match &discovery {
                RemoteDiscovery::Found(seq) => Some(*seq),
                RemoteDiscovery::Empty => None,
                RemoteDiscovery::Failed(msg) => {
                    if !fresh_key && !has_local_history && params.seq.is_none() {
                        return Err(control::Error::Unavailable(format!(
                            "cannot verify remote sequence for imported key ({msg}); retry when DHT is connected or pass --seq"
                        )));
                    }
                    None
                }
            };

            let max_known = [local_seq, history_seq, verified_remote_seq]
                .into_iter()
                .flatten()
                .max();
            if max_known == Some(i64::MAX) {
                return Err(control::Error::Invalid(
                    "BEP 44 sequence number exhausted; rotate key or salt".into(),
                ));
            }
            let next_seq = match params.seq {
                Some(explicit) => {
                    if let Some(max) = max_known
                        && explicit <= max
                    {
                        return Err(control::Error::Invalid(format!(
                            "seq {explicit} must be greater than existing sequence {max}"
                        )));
                    }
                    explicit
                }
                None => max_known.map_or(1, |m| m + 1),
            };
            // Never pair a freshly advanced local sequence with an older remote observation.
            let cas_seq = [verified_remote_seq, local_seq].into_iter().flatten().max();
            let item = kp
                .sign(&salt, next_seq, &payload_bytes)
                .map_err(|e| control::Error::Invalid(e.to_string()))?;
            let now = catalog::now();
            let pending_pub = Publication {
                target: target.clone(),
                pubkey: pubkey_hex.clone(),
                salt: salt.clone(),
                torrent_id: torrent_id.clone(),
                info_hash: info_hash.to_string(),
                name: name.clone(),
                seq: next_seq,
                signed_value: item.value().to_vec(),
                signature: *item.signature(),
                cas_seq,
                state: PublicationState::Pending,
                republish_interval_secs,
                created_at: existing_pub.as_ref().map_or(now, |p| p.created_at),
                last_published_at: existing_pub.and_then(|p| p.last_published_at),
                last_stored_nodes: 0,
                last_cas_conflicts: 0,
                last_seq_conflicts: 0,
                last_error: None,
            };
            (item, pending_pub)
        };

        // Install key file outside Supervisor lock while holding Level 1 + Level 2.
        if let Some(seed) = install_under_lock {
            install_key_file(state_dir, pubkey_hex, seed).await?;
        }
        // Persist exact signed item as 'pending' BEFORE DHT put, then release Level 3 and Level 1.
        {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
            supervisor.db.upsert_pending_publication(&pending_pub)?;
        }
        drop(key_guard);
        self.pending_retries.lock().unwrap().remove(&target);
        self.republish_retries.lock().unwrap().remove(&target);

        let put_result =
            dht_put_with_timeout(&session, &item, pending_pub.cas_seq, &mut stop).await;
        if *stop.borrow() {
            return Err(control::Error::Unavailable(
                "daemon is shutting down".into(),
            ));
        }
        self.record_put_result(&pending_pub, pending_pub.cas_seq, put_result, true)
            .await
            .map(|opt| opt.expect("interactive publish returns updated publication"))
    }

    pub async fn unpublish(
        &self,
        id: &str,
        delete_key: bool,
    ) -> Result<Publication, control::Error> {
        let (target, pubkey, state_dir) = {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
            let existing = control::find_publication(&supervisor.db, id)?;
            (
                existing.target,
                existing.pubkey,
                supervisor.config.state_dir.clone(),
            )
        };

        // Strict lock hierarchy: Level 1 key_lock (when deleting key) -> Level 2 target_lock.
        let _key_guard = if delete_key {
            Some(self.key_lock(&pubkey).lock_owned().await)
        } else {
            None
        };
        let _target_guard = self.target_lock(&target).lock_owned().await;

        let removed = {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
            supervisor
                .db
                .delete_publication(&target, delete_key)
                .map_err(|err| match err {
                    UnpublishError::Missing => control::Error::MissingPublication(id.to_owned()),
                    UnpublishError::KeyShared => control::Error::Invalid(
                        "cannot delete key while another active publication shares this public key"
                            .into(),
                    ),
                    UnpublishError::Catalog(e) => control::Error::Catalog(e),
                })?
        };
        self.pending_retries.lock().unwrap().remove(&target);
        self.republish_retries.lock().unwrap().remove(&target);
        if delete_key {
            delete_key_file(state_dir, pubkey).await?;
        }
        self.wake_polls();
        Ok(removed)
    }

    async fn record_put_result(
        &self,
        pub_row: &Publication,
        cas: Option<i64>,
        put_result: io::Result<DhtPutReport>,
        interactive: bool,
    ) -> Result<Option<Publication>, control::Error> {
        let target = &pub_row.target;
        let now = catalog::now();
        let (
            outcome_state,
            next_cas,
            published_at,
            stored,
            cas_c,
            seq_c,
            observed_seq,
            error_msg,
            interactive_err,
        ) = match put_result {
            Ok(report) if report.verified_conflict.is_some() => {
                let conflict = report.verified_conflict.unwrap();
                let msg = format!(
                    "verified conflicting publication at seq {}; run publish --update to resolve",
                    conflict.seq()
                );
                (
                    PublicationState::Conflict,
                    None,
                    None,
                    report.stored as u64,
                    report.cas_conflicts as u64,
                    report.seq_conflicts as u64,
                    Some(conflict.seq()),
                    Some(msg.clone()),
                    Some(control::Error::Conflict(msg)),
                )
            }
            Ok(report) if report.stored > 0 => (
                PublicationState::Published,
                None,
                Some(now),
                report.stored as u64,
                report.cas_conflicts as u64,
                report.seq_conflicts as u64,
                None,
                None,
                None,
            ),
            Ok(report) => {
                let msg = "no DHT nodes acknowledged publication".to_owned();
                (
                    pub_row.state,
                    cas,
                    None,
                    0,
                    report.cas_conflicts as u64,
                    report.seq_conflicts as u64,
                    None,
                    Some(msg.clone()),
                    Some(control::Error::Unavailable(msg)),
                )
            }
            Err(error) => {
                let msg = format!("DHT unavailable: {error}");
                (
                    pub_row.state,
                    cas,
                    None,
                    0,
                    0,
                    0,
                    None,
                    Some(msg.clone()),
                    Some(control::Error::Unavailable(msg)),
                )
            }
        };

        let db_result = {
            let supervisor = self.supervisor.lock().await;
            supervisor.db.record_publication_outcome(
                target,
                pub_row.seq,
                &PublicationOutcome {
                    state: outcome_state,
                    cas_seq: next_cas,
                    published_at,
                    stored_nodes: stored,
                    cas_conflicts: cas_c,
                    seq_conflicts: seq_c,
                    observed_seq,
                    error: error_msg.as_deref(),
                },
            )
        };

        match db_result {
            Ok(updated) => {
                if interactive_err.is_none() || outcome_state == PublicationState::Conflict {
                    self.pending_retries.lock().unwrap().remove(target);
                    self.republish_retries.lock().unwrap().remove(target);
                    if interactive && interactive_err.is_none() {
                        self.wake_polls();
                    }
                } else {
                    self.schedule_publication_retry(target, pub_row.state, now, interactive);
                }
                if let Some(err) = interactive_err {
                    if interactive {
                        return Err(err);
                    }
                    return Ok(None);
                }
                if interactive {
                    let updated = updated
                        .ok_or_else(|| control::Error::MissingPublication(target.clone()))?;
                    Ok(Some(updated))
                } else {
                    Ok(updated)
                }
            }
            Err(db_err) => {
                tracing::warn!(
                    target = %target,
                    seq = pub_row.seq,
                    error = %db_err,
                    "bep46_publication_outcome_persist_failed"
                );
                self.schedule_publication_retry(target, pub_row.state, now, interactive);
                if interactive {
                    Err(control::Error::Catalog(db_err))
                } else {
                    Ok(None)
                }
            }
        }
    }

    fn schedule_publication_retry(
        &self,
        target: &str,
        state: PublicationState,
        now: u64,
        wake: bool,
    ) {
        if state == PublicationState::Pending {
            let mut map = self.pending_retries.lock().unwrap();
            let next_attempt = map.get(target).map_or(1, |&(_, a)| a.saturating_add(1));
            let delay = PENDING_RETRY_BASE_SECS
                .saturating_mul(1u64 << next_attempt.saturating_sub(1).min(8))
                .min(PENDING_RETRY_MAX_SECS);
            map.insert(target.to_owned(), (now.saturating_add(delay), next_attempt));
        } else {
            self.republish_retries
                .lock()
                .unwrap()
                .insert(target.to_owned(), now.saturating_add(REPUBLISH_RETRY_SECS));
        }
        if wake {
            self.wake_polls();
        }
    }

    pub async fn run(self, mut stop: watch::Receiver<bool>) {
        let mut next_schedule: Option<Instant> = Some(Instant::now());
        loop {
            if *stop.borrow() {
                break;
            }
            if self.retirement_wake.swap(false, Ordering::AcqRel) {
                self.process_retirements().await;
            }

            let due = self.poll_wake.swap(false, Ordering::AcqRel)
                || next_schedule.is_some_and(|at| Instant::now() >= at);
            if due {
                next_schedule = self.run_schedule_pass(&mut stop).await;
            }
            if *stop.borrow() {
                break;
            }

            let sleep = async {
                match next_schedule {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = stop.changed() => break,
                _ = self.wake.notified() => {}
                _ = sleep => {}
            }
        }
    }

    async fn load_state(&self) -> Option<(Vec<Subscription>, Vec<Publication>)> {
        let supervisor = self.supervisor.lock().await;
        let subs = match supervisor.db.subscriptions() {
            Ok(subs) => subs,
            Err(error) => {
                tracing::warn!(%error, "bep46_list_subscriptions_failed");
                return None;
            }
        };
        let pubs = match supervisor.db.publications() {
            Ok(pubs) => pubs,
            Err(error) => {
                tracing::warn!(%error, "bep46_list_publications_failed");
                return None;
            }
        };
        Some((subs, pubs))
    }

    async fn run_schedule_pass(&self, stop: &mut watch::Receiver<bool>) -> Option<Instant> {
        let Some((mut subs, mut pubs)) = self.load_state().await else {
            return Some(Instant::now() + MAX_IDLE_SLEEP);
        };

        // Prioritize pending publication retries first so unresponsive subscriptions cannot delay them.
        let now = catalog::now();
        let due_pending: Vec<String> = {
            let pending_map = self.pending_retries.lock().unwrap();
            pubs.iter()
                .filter(|p| {
                    p.state == PublicationState::Pending
                        && pending_map
                            .get(&p.target)
                            .is_none_or(|&(retry_at, _)| now >= retry_at)
                })
                .map(|p| p.target.clone())
                .collect()
        };
        run_bounded(due_pending, stop, |target, mut stop| {
            let coord = self.clone();
            async move { coord.republish_publication(&target, &mut stop).await }
        })
        .await;
        if *stop.borrow() {
            return None;
        }

        let immediate: HashSet<String> = {
            let mut pending = self.immediate_polls.lock().unwrap();
            std::mem::take(&mut *pending)
        };
        let now = catalog::now();
        let due_polls: Vec<String> = subs
            .iter()
            .filter(|s| {
                !s.paused
                    && (immediate.contains(&s.target)
                        || s.last_checked_at
                            .is_none_or(|t| now >= t.saturating_add(s.poll_interval_secs)))
            })
            .map(|s| s.target.clone())
            .collect();
        let had_polls = !due_polls.is_empty();
        run_bounded(due_polls, stop, |target, mut stop| {
            let coord = self.clone();
            async move {
                if let Err(error) = coord.poll_subscription(&target, false, &mut stop).await {
                    tracing::debug!(target = %target, %error, "bep46_background_poll_failed");
                }
            }
        })
        .await;
        if *stop.borrow() {
            return None;
        }
        if had_polls {
            if self.has_pending_retirements.load(Ordering::Acquire) {
                self.process_retirements().await;
            }
            let Some((refreshed_subs, refreshed_pubs)) = self.load_state().await else {
                return Some(Instant::now() + MAX_IDLE_SLEEP);
            };
            subs = refreshed_subs;
            pubs = refreshed_pubs;
        }

        let now = catalog::now();
        let due_reannounces: Vec<String> = {
            let retries = self.reannounce_retries.lock().unwrap();
            subs.iter()
                .filter(|s| {
                    !s.paused
                        && has_signed_item(s)
                        && s.last_reannounced_at
                            .is_none_or(|t| now >= t.saturating_add(REANNOUNCE_INTERVAL_SECS))
                        && retries
                            .get(&s.target)
                            .is_none_or(|&retry_at| now >= retry_at)
                })
                .map(|s| s.target.clone())
                .collect()
        };
        let due_published: Vec<String> = {
            let retries = self.republish_retries.lock().unwrap();
            pubs.iter()
                .filter(|p| {
                    p.state == PublicationState::Published
                        && p.last_published_at
                            .is_none_or(|t| now >= t.saturating_add(p.republish_interval_secs))
                        && retries
                            .get(&p.target)
                            .is_none_or(|&retry_at| now >= retry_at)
                })
                .map(|p| p.target.clone())
                .collect()
        };

        let had_refresh = !due_reannounces.is_empty() || !due_published.is_empty();
        enum RefreshWork {
            Reannounce(String),
            Republish(String),
        }
        let work: Vec<RefreshWork> = due_published
            .into_iter()
            .map(RefreshWork::Republish)
            .chain(due_reannounces.into_iter().map(RefreshWork::Reannounce))
            .collect();
        run_bounded(work, stop, |item, mut stop| {
            let coord = self.clone();
            async move {
                match item {
                    RefreshWork::Reannounce(target) => {
                        coord.reannounce_subscription(&target, &mut stop).await;
                    }
                    RefreshWork::Republish(target) => {
                        coord.republish_publication(&target, &mut stop).await;
                    }
                }
            }
        })
        .await;
        if *stop.borrow() {
            return None;
        }

        if had_refresh || !pubs.is_empty() {
            let Some((refreshed_subs, refreshed_pubs)) = self.load_state().await else {
                return Some(Instant::now() + MAX_IDLE_SLEEP);
            };
            subs = refreshed_subs;
            pubs = refreshed_pubs;
        }

        let mut reannounce_retry = self.reannounce_retries.lock().unwrap();
        let mut republish_retry = self.republish_retries.lock().unwrap();
        let mut pending_map = self.pending_retries.lock().unwrap();
        reannounce_retry.retain(|target, _| subs.iter().any(|s| &s.target == target));
        republish_retry.retain(|target, _| pubs.iter().any(|p| &p.target == target));
        pending_map.retain(|target, _| {
            pubs.iter()
                .any(|p| &p.target == target && p.state == PublicationState::Pending)
        });
        next_deadline(
            &subs,
            &pubs,
            &reannounce_retry,
            &republish_retry,
            &pending_map,
        )
    }

    async fn process_retirements(&self) {
        let mut supervisor = self.supervisor.lock().await;
        let retirements = match supervisor.db.pending_retirement_ids() {
            Ok(list) => list,
            Err(error) => {
                tracing::warn!(%error, "bep46_retirements_read_failed");
                return;
            }
        };
        if retirements.is_empty() {
            self.has_pending_retirements.store(false, Ordering::Release);
            return;
        }
        let mut remaining = retirements.len();
        let mut changed = false;
        for torrent_id in retirements {
            match supervisor.db.execute_subscription_retirement(&torrent_id) {
                Ok(Some(executed)) => {
                    if let Some(parent) = executed.version_parent {
                        supervisor.register_version_dir_cleanup(torrent_id, parent);
                    }
                    remaining -= 1;
                    changed = true;
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(
                        torrent_id = %torrent_id,
                        %error,
                        "bep46_retirement_execute_failed"
                    );
                }
            }
        }
        self.has_pending_retirements
            .store(remaining > 0, Ordering::Release);
        if changed && let Err(error) = supervisor.reconcile().await {
            tracing::warn!(%error, "bep46_retirement_reconcile_failed");
        }
    }

    async fn poll_subscription(
        &self,
        target: &str,
        interactive: bool,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Option<Subscription>, control::Error> {
        let lock = self.target_lock(target);
        let _guard = lock.lock().await;

        let (session, sub) = {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
            let Some(sub) = supervisor.db.subscription(target)? else {
                return Ok(None);
            };
            if !interactive && sub.paused {
                return Ok(Some(sub));
            }
            (supervisor.session(), sub)
        };

        let pubkey: [u8; 32] = encoding::decode_key(&sub.pubkey)?;
        let lookup = tokio::select! {
            result = tokio::time::timeout(
                LOOKUP_TIMEOUT,
                session.dht_get_mutable(pubkey, &sub.salt, sub.seq),
            ) => match result {
                Ok(inner) => inner,
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "DHT mutable lookup timed out",
                )),
            },
            _ = stop.changed() => {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
        };

        let now = catalog::now();
        let outcome: Result<Option<Subscription>, control::Error> = match lookup {
            Ok(Some(item)) => {
                self.apply_resolved(target, &sub, interactive, &item, now)
                    .await
            }
            Ok(None) => {
                let supervisor = self.supervisor.lock().await;
                if *supervisor.shutdown.borrow() {
                    return Err(control::Error::Unavailable(
                        "daemon is shutting down".into(),
                    ));
                }
                supervisor
                    .db
                    .record_subscription_check(target, interactive, now, None)
                    .map_err(control::Error::from)
            }
            Err(error) => Err(classify_lookup_error(error)),
        };

        match outcome {
            Ok(sub) => Ok(sub),
            Err(error) => {
                if *stop.borrow() {
                    return Err(error);
                }
                let message = error.to_string();
                {
                    let supervisor = self.supervisor.lock().await;
                    if !*supervisor.shutdown.borrow()
                        && let Err(db_err) = supervisor.db.record_subscription_check(
                            target,
                            interactive,
                            now,
                            Some(&message),
                        )
                    {
                        tracing::warn!(target = %target, error = %db_err, "bep46_subscription_check_persist_failed");
                    }
                }
                if interactive {
                    Err(error)
                } else {
                    tracing::debug!(target = %target, %error, "bep46_poll_recorded_error");
                    Ok(None)
                }
            }
        }
    }

    async fn apply_resolved(
        &self,
        target: &str,
        sub: &Subscription,
        interactive: bool,
        item: &MutableItem,
        now: u64,
    ) -> Result<Option<Subscription>, control::Error> {
        let payload = Bep46Payload::decode(item.value())
            .map_err(|e| control::Error::Invalid(e.to_string()))?;
        let mutable = MutableMagnet::parse(&sub.uri, Default::default())
            .map_err(|e| control::Error::Invalid(e.to_string()))?;
        let resolved_uri = mutable.resolve_uri(&payload);
        Magnet::parse(&resolved_uri, Default::default())
            .map_err(|e| control::Error::Invalid(e.to_string()))?;
        let ih_hex = payload.info_hash.to_string();
        let version_dir = sub.output_dir.join(&sub.target[..16]).join(format!(
            "seq-{}-{}",
            item.seq(),
            &ih_hex[..12]
        ));

        let mut supervisor = self.supervisor.lock().await;
        if *supervisor.shutdown.borrow() {
            return Err(control::Error::Unavailable(
                "daemon is shutting down".into(),
            ));
        }
        let Some(current) = supervisor.db.subscription(target)? else {
            return Ok(None);
        };
        if !interactive && current.paused {
            return Ok(Some(current));
        }
        let is_newer = current.seq.is_none_or(|seq| item.seq() > seq);
        if is_newer && !current.remote && supervisor.db.row(&ih_hex)?.is_none() {
            std::fs::create_dir_all(&version_dir)?;
        }
        let Some(update) = supervisor.db.apply_subscription_update(
            interactive,
            item,
            &payload,
            &resolved_uri,
            version_dir,
            now,
        )?
        else {
            return Ok(None);
        };
        if update.retirement_scheduled {
            self.has_pending_retirements.store(true, Ordering::Release);
        }
        if update.need_reconcile {
            supervisor.reconcile().await?;
        }
        drop(supervisor);
        if update.retirement_scheduled {
            self.wake_retirements();
        }
        if update.subscription.last_reannounced_at.is_none() && !update.subscription.paused {
            self.wake_polls();
        }
        Ok(Some(update.subscription))
    }

    async fn reannounce_subscription(&self, target: &str, stop: &mut watch::Receiver<bool>) {
        let lock = self.target_lock(target);
        let _guard = lock.lock().await;

        let (session, item) = {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return;
            }
            let Ok(Some(sub)) = supervisor.db.subscription(target) else {
                return;
            };
            if sub.paused {
                return;
            }
            let (Some(seq), Some(value), Some(signature)) =
                (sub.seq, sub.signed_value, sub.signature)
            else {
                return;
            };
            let Ok(pubkey) = encoding::decode_key::<32>(&sub.pubkey) else {
                return;
            };
            let Ok(item) = MutableItem::verify_and_new(pubkey, sub.salt, seq, value, signature)
            else {
                return;
            };
            (supervisor.session(), item)
        };

        let result = tokio::select! {
            res = tokio::time::timeout(REANNOUNCE_TIMEOUT, session.dht_put_mutable(&item, None)) => res,
            _ = stop.changed() => return,
        };
        let now = catalog::now();
        match result {
            Ok(Ok(report)) if report.stored > 0 => {
                let supervisor = self.supervisor.lock().await;
                if let Err(error) = supervisor.db.record_subscription_reannounce(target, now) {
                    tracing::warn!(target = %target, %error, "bep46_reannounce_persist_failed");
                    self.reannounce_retries
                        .lock()
                        .unwrap()
                        .insert(target.to_owned(), now + REANNOUNCE_RETRY_SECS);
                } else {
                    self.reannounce_retries.lock().unwrap().remove(target);
                }
            }
            _ => {
                // Best-effort reannouncement never overwrites last_error.
                self.reannounce_retries
                    .lock()
                    .unwrap()
                    .insert(target.to_owned(), now + REANNOUNCE_RETRY_SECS);
            }
        }
    }

    async fn republish_publication(&self, target: &str, stop: &mut watch::Receiver<bool>) {
        let lock = self.target_lock(target);
        let _guard = lock.lock().await;

        let (session, state_dir, pub_row) = {
            let supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return;
            }
            let Ok(Some(pub_row)) = supervisor.db.publication(target) else {
                return;
            };
            if pub_row.state == PublicationState::Conflict {
                return;
            }
            (
                supervisor.session(),
                supervisor.config.state_dir.clone(),
                pub_row,
            )
        };

        // Check key file before republishing, preserving distinct missing/corrupt/permission errors.
        match load_stored_key(state_dir, pub_row.pubkey.clone()).await {
            Ok(Some(_)) => {}
            other => {
                let message = match other {
                    Ok(None) => MISSING_KEY_ERROR.to_owned(),
                    Err(err) => err.to_string(),
                    Ok(Some(_)) => unreachable!(),
                };
                let now = catalog::now();
                {
                    let supervisor = self.supervisor.lock().await;
                    if let Err(error) =
                        supervisor
                            .db
                            .record_publication_error(target, pub_row.seq, &message)
                    {
                        tracing::warn!(target = %target, %error, "bep46_publication_error_persist_failed");
                    }
                }
                self.schedule_publication_retry(target, pub_row.state, now, false);
                return;
            }
        }

        let Ok(pubkey) = encoding::decode_key::<32>(&pub_row.pubkey) else {
            return;
        };
        let Ok(item) = MutableItem::verify_and_new(
            pubkey,
            pub_row.salt.clone(),
            pub_row.seq,
            pub_row.signed_value.clone(),
            pub_row.signature,
        ) else {
            return;
        };
        let cas = (pub_row.state == PublicationState::Pending)
            .then_some(pub_row.cas_seq)
            .flatten();
        let put_result = dht_put_with_timeout(&session, &item, cas, stop).await;
        if *stop.borrow() {
            return;
        }
        let _ = self
            .record_put_result(&pub_row, cas, put_result, false)
            .await;
    }
}

async fn run_bounded<T, F, Fut>(items: Vec<T>, stop: &mut watch::Receiver<bool>, mut f: F)
where
    T: Send + 'static,
    F: FnMut(T, watch::Receiver<bool>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let mut set = JoinSet::new();
    let mut iter = items.into_iter();
    loop {
        while set.len() < MAX_CONCURRENT_DHT_OPS && !*stop.borrow() {
            let Some(item) = iter.next() else {
                break;
            };
            set.spawn(f(item, stop.clone()));
        }
        if set.is_empty() {
            break;
        }
        if let Some(Err(error)) = set.join_next().await {
            tracing::warn!(%error, "bep46_background_task_failed");
        }
    }
}

async fn discover_remote_seq(
    session: &spill::engine::Session,
    pubkey: [u8; 32],
    salt: &[u8],
    stop: &mut watch::Receiver<bool>,
) -> Result<RemoteDiscovery, control::Error> {
    tokio::select! {
        res = tokio::time::timeout(
            DISCOVERY_TIMEOUT,
            session.dht_get_mutable(pubkey, salt, None),
        ) => match res {
            Ok(Ok(Some(item))) => Ok(RemoteDiscovery::Found(item.seq())),
            Ok(Ok(None)) => Ok(RemoteDiscovery::Empty),
            Ok(Err(error)) => Ok(RemoteDiscovery::Failed(error.to_string())),
            Err(_) => Ok(RemoteDiscovery::Failed("DHT mutable lookup timed out".into())),
        },
        _ = stop.changed() => Err(control::Error::Unavailable(
            "daemon is shutting down".into(),
        )),
    }
}

async fn dht_put_with_timeout(
    session: &spill::engine::Session,
    item: &MutableItem,
    cas: Option<i64>,
    stop: &mut watch::Receiver<bool>,
) -> io::Result<DhtPutReport> {
    tokio::select! {
        res = tokio::time::timeout(PUBLISH_TIMEOUT, session.dht_put_mutable(item, cas)) => match res {
            Ok(inner) => inner,
            Err(_) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "DHT mutable publish timed out",
            )),
        },
        _ = stop.changed() => Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "daemon is shutting down",
        )),
    }
}

fn weak_lock(map: &WeakLockMap, key: &str) -> Arc<Mutex<()>> {
    let mut locks = map.lock().unwrap();
    if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
        return lock;
    }
    locks.retain(|_, weak| weak.strong_count() > 0);
    let lock = Arc::new(Mutex::new(()));
    locks.insert(key.to_owned(), Arc::downgrade(&lock));
    lock
}

fn validate_publishable_torrent(
    row: &catalog::Row,
) -> Result<(spill::protocol::identity::InfoHashV1, String), control::Error> {
    let meta = row
        .parsed
        .as_deref()
        .ok_or_else(|| control::Error::Invalid("torrent metadata is not resolved yet".into()))?;
    if meta.is_private() {
        return Err(control::Error::Invalid(
            "private torrents cannot be published to the DHT".into(),
        ));
    }
    let info_hash = row.identity.v1().ok_or_else(|| {
        control::Error::Invalid(
            "pure v2 torrents cannot be published with BEP 46 (requires v1 or hybrid)".into(),
        )
    })?;
    Ok((info_hash, String::from_utf8_lossy(meta.name()).into_owned()))
}

fn key_path(state_dir: &Path, pubkey_hex: &str) -> PathBuf {
    state_dir.join("keys").join(format!("{pubkey_hex}.key"))
}

fn read_seed_bytes(path: &Path) -> Result<[u8; 32], control::Error> {
    let mut bytes = Vec::with_capacity(33);
    fs::File::open(path)?.take(33).read_to_end(&mut bytes)?;
    bytes.try_into().map_err(|_| {
        control::Error::Invalid("key file must contain exactly 32 raw Ed25519 seed bytes".into())
    })
}

async fn load_key_file(path: PathBuf) -> Result<([u8; 32], MutableKeypair), control::Error> {
    tokio::task::spawn_blocking(move || {
        let seed = read_seed_bytes(&path)?;
        Ok((seed, MutableKeypair::from_seed(seed)))
    })
    .await
    .map_err(|e| control::Error::Io(io::Error::other(e)))?
}

async fn load_stored_key(
    state_dir: PathBuf,
    pubkey_hex: String,
) -> Result<Option<MutableKeypair>, control::Error> {
    tokio::task::spawn_blocking(move || {
        let path = key_path(&state_dir, &pubkey_hex);
        let seed = match read_seed_bytes(&path) {
            Ok(seed) => seed,
            Err(control::Error::Io(err)) if err.kind() == io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(err) => return Err(err),
        };
        let kp = MutableKeypair::from_seed(seed);
        if encoding::hex_key(kp.public_key()) != pubkey_hex {
            return Err(control::Error::Invalid(
                "stored Ed25519 key file does not match its public key filename".into(),
            ));
        }
        Ok(Some(kp))
    })
    .await
    .map_err(|e| control::Error::Io(io::Error::other(e)))?
}

async fn install_key_file(
    state_dir: PathBuf,
    pubkey_hex: String,
    seed: [u8; 32],
) -> Result<(), control::Error> {
    tokio::task::spawn_blocking(move || {
        let keys_dir = state_dir.join("keys");
        match fs::DirBuilder::new().mode(0o700).create(&keys_dir) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(control::Error::Io(err)),
        }
        let path = key_path(&state_dir, &pubkey_hex);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
        {
            Ok(mut file) => {
                file.write_all(&seed)?;
                Ok(())
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                let existing = read_seed_bytes(&path)?;
                if existing != seed {
                    return Err(control::Error::Invalid(
                        "existing Ed25519 key file contents do not match imported key".into(),
                    ));
                }
                Ok(())
            }
            Err(err) => Err(control::Error::Io(err)),
        }
    })
    .await
    .map_err(|e| control::Error::Io(io::Error::other(e)))?
}

async fn delete_key_file(state_dir: PathBuf, pubkey_hex: String) -> Result<(), control::Error> {
    tokio::task::spawn_blocking(move || {
        let path = key_path(&state_dir, &pubkey_hex);
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(control::Error::Io(err)),
        }
    })
    .await
    .map_err(|e| control::Error::Io(io::Error::other(e)))?
}

fn has_signed_item(sub: &Subscription) -> bool {
    sub.seq.is_some() && sub.signed_value.is_some() && sub.signature.is_some()
}

fn next_deadline(
    subs: &[Subscription],
    pubs: &[Publication],
    reannounce_retry: &HashMap<String, u64>,
    republish_retry: &HashMap<String, u64>,
    pending_retries: &HashMap<String, (u64, u32)>,
) -> Option<Instant> {
    let now = catalog::now();
    let mut earliest: Option<u64> = None;
    for sub in subs {
        if sub.paused {
            continue;
        }
        let poll_due = sub
            .last_checked_at
            .map_or(now, |t| t.saturating_add(sub.poll_interval_secs));
        earliest = Some(earliest.map_or(poll_due, |e| e.min(poll_due)));
        if has_signed_item(sub) {
            let mut reannounce_due = sub
                .last_reannounced_at
                .map_or(now, |t| t.saturating_add(REANNOUNCE_INTERVAL_SECS));
            if let Some(&retry_at) = reannounce_retry.get(&sub.target) {
                reannounce_due = reannounce_due.max(retry_at);
            }
            earliest = Some(earliest.map_or(reannounce_due, |e| e.min(reannounce_due)));
        }
    }
    for pub_row in pubs {
        let due = match pub_row.state {
            PublicationState::Pending => pending_retries
                .get(&pub_row.target)
                .map_or(now, |&(retry_at, _)| retry_at),
            PublicationState::Published => {
                let mut due = pub_row
                    .last_published_at
                    .map_or(now, |t| t.saturating_add(pub_row.republish_interval_secs));
                if let Some(&retry_at) = republish_retry.get(&pub_row.target) {
                    due = due.max(retry_at);
                }
                due
            }
            PublicationState::Conflict => continue,
        };
        earliest = Some(earliest.map_or(due, |e| e.min(due)));
    }
    let due = earliest?;
    let delay = if due <= now {
        Duration::from_secs(1)
    } else {
        Duration::from_secs((due - now).min(MAX_IDLE_SLEEP.as_secs()))
    };
    Some(Instant::now() + delay)
}

fn classify_lookup_error(error: io::Error) -> control::Error {
    if matches!(
        error.kind(),
        io::ErrorKind::NotConnected | io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    ) {
        control::Error::Unavailable(format!("DHT unavailable: {error}"))
    } else {
        control::Error::Io(error)
    }
}
