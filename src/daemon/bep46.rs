//! Background coordinator, key storage, and per-target serialization for BEP 46 feeds.
use crate::{
    catalog::{
        self, Publication, PublicationOutcome, PublicationState, Subscription, UnpublishError,
    },
    control, encoding,
    supervisor::Supervisor,
};
use spill::protocol::{
    dht::mutable::{MutableItem, MutableKeypair, mutable_target},
    magnet::{Bep46Payload, Magnet, MutableMagnet},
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
    time::Instant,
};

const REANNOUNCE_INTERVAL_SECS: u64 = 3600;
const REANNOUNCE_RETRY_SECS: u64 = 300;
const REPUBLISH_RETRY_SECS: u64 = 300;
const PENDING_RETRY_BASE_SECS: u64 = 2;
const PENDING_RETRY_MAX_SECS: u64 = 300;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(45);
const REANNOUNCE_TIMEOUT: Duration = Duration::from_secs(30);
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(45);
const MAX_IDLE_SLEEP: Duration = Duration::from_secs(30);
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

type WeakLockMap = std::sync::Mutex<HashMap<String, Weak<Mutex<()>>>>;

#[derive(Clone)]
pub struct Coordinator {
    supervisor: Arc<Mutex<Supervisor>>,
    // Lock order: Level 1 key_locks -> Level 2 target_locks -> Level 3 supervisor.
    key_locks: Arc<WeakLockMap>,
    target_locks: Arc<WeakLockMap>,
    immediate_polls: Arc<std::sync::Mutex<HashSet<String>>>,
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
        let parsed_salt = params.salt.as_deref().map(parse_hex_salt).transpose()?;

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

        // Preliminary remote sequence discovery runs unlocked (no key/target/supervisor lock held).
        let verified_remote_seq = tokio::select! {
            res = tokio::time::timeout(
                LOOKUP_TIMEOUT,
                session.dht_get_mutable(kp.public_key(), &salt, None),
            ) => res.ok().and_then(Result::ok).flatten().map(|item| item.seq()),
            _ = stop.changed() => {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
        };

        // Strict lock hierarchy: Level 1 key_lock (only if installing key) -> Level 2 target_lock.
        let key_guard = if seed_to_install.is_some() {
            Some(self.key_lock(&pubkey_hex).lock_owned().await)
        } else {
            None
        };
        let _target_guard = self.target_lock(&target).lock_owned().await;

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
            if params.update.is_some() && existing_pub.is_none() {
                return Err(control::Error::MissingPublication(target.clone()));
            }
            if params.update.is_none() && existing_pub.is_some() {
                return Err(control::Error::Invalid(
                    "publication already exists for this key and salt; use --update".into(),
                ));
            }
            let local_seq = existing_pub.as_ref().map(|p| p.seq);
            let history_seq = supervisor.db.publication_max_seq(&target)?;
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
            let cas_seq = verified_remote_seq.or(local_seq);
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
        if let Some(seed) = seed_to_install {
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

        // Publish to DHT while holding ONLY Level 2 target_lock.
        let put_result = tokio::select! {
            res = tokio::time::timeout(
                PUBLISH_TIMEOUT,
                session.dht_put_mutable(&item, pending_pub.cas_seq),
            ) => match res {
                Ok(inner) => inner,
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "DHT mutable publish timed out",
                )),
            },
            _ = stop.changed() => {
                return Err(control::Error::Unavailable(
                    "daemon is shutting down".into(),
                ));
            }
        };

        let now = catalog::now();
        match put_result {
            Ok(report) if report.verified_conflict.is_some() => {
                let conflict = report.verified_conflict.unwrap();
                let message = format!(
                    "verified conflicting publication at seq {}; run publish --update to resolve",
                    conflict.seq()
                );
                let supervisor = self.supervisor.lock().await;
                let _ = supervisor.db.record_publication_outcome(
                    &target,
                    pending_pub.seq,
                    &PublicationOutcome {
                        state: PublicationState::Conflict,
                        cas_seq: None,
                        published_at: None,
                        stored_nodes: report.stored as u64,
                        cas_conflicts: report.cas_conflicts as u64,
                        seq_conflicts: report.seq_conflicts as u64,
                        error: Some(&message),
                    },
                )?;
                Err(control::Error::Conflict(message))
            }
            Ok(report) if report.stored > 0 => {
                let updated = {
                    let supervisor = self.supervisor.lock().await;
                    supervisor
                        .db
                        .record_publication_outcome(
                            &target,
                            pending_pub.seq,
                            &PublicationOutcome {
                                state: PublicationState::Published,
                                cas_seq: None,
                                published_at: Some(now),
                                stored_nodes: report.stored as u64,
                                cas_conflicts: report.cas_conflicts as u64,
                                seq_conflicts: report.seq_conflicts as u64,
                                error: None,
                            },
                        )?
                        .ok_or_else(|| control::Error::MissingPublication(target.clone()))?
                };
                self.wake_polls();
                Ok(updated)
            }
            Ok(report) => {
                let message = "no DHT nodes acknowledged publication".to_owned();
                {
                    let supervisor = self.supervisor.lock().await;
                    let _ = supervisor.db.record_publication_outcome(
                        &target,
                        pending_pub.seq,
                        &PublicationOutcome {
                            state: PublicationState::Pending,
                            cas_seq: pending_pub.cas_seq,
                            published_at: None,
                            stored_nodes: 0,
                            cas_conflicts: report.cas_conflicts as u64,
                            seq_conflicts: report.seq_conflicts as u64,
                            error: Some(&message),
                        },
                    )?;
                }
                self.schedule_pending_retry(&target, now, 1);
                Err(control::Error::Unavailable(message))
            }
            Err(error) => {
                let message = format!("DHT unavailable: {error}");
                {
                    let supervisor = self.supervisor.lock().await;
                    let _ = supervisor.db.record_publication_outcome(
                        &target,
                        pending_pub.seq,
                        &PublicationOutcome {
                            state: PublicationState::Pending,
                            cas_seq: pending_pub.cas_seq,
                            published_at: None,
                            stored_nodes: 0,
                            cas_conflicts: 0,
                            seq_conflicts: 0,
                            error: Some(&message),
                        },
                    )?;
                }
                self.schedule_pending_retry(&target, now, 1);
                Err(control::Error::Unavailable(message))
            }
        }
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
        if delete_key {
            delete_key_file(state_dir, pubkey).await?;
        }
        self.wake_polls();
        Ok(removed)
    }

    fn schedule_pending_retry(&self, target: &str, now: u64, attempt: u32) {
        let delay = PENDING_RETRY_BASE_SECS
            .saturating_mul(1u64 << attempt.saturating_sub(1).min(8))
            .min(PENDING_RETRY_MAX_SECS);
        self.pending_retries
            .lock()
            .unwrap()
            .insert(target.to_owned(), (now.saturating_add(delay), attempt));
        self.wake_polls();
    }

    pub async fn run(self, mut stop: watch::Receiver<bool>) {
        let mut reannounce_retry: HashMap<String, u64> = HashMap::new();
        let mut republish_retry: HashMap<String, u64> = HashMap::new();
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
                next_schedule = self
                    .run_schedule_pass(&mut reannounce_retry, &mut republish_retry, &mut stop)
                    .await;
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

    async fn run_schedule_pass(
        &self,
        reannounce_retry: &mut HashMap<String, u64>,
        republish_retry: &mut HashMap<String, u64>,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<Instant> {
        let Some((mut subs, mut pubs)) = self.load_state().await else {
            return Some(Instant::now() + MAX_IDLE_SLEEP);
        };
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
        for target in &due_polls {
            if *stop.borrow() {
                return None;
            }
            if let Err(error) = self.poll_subscription(target, false, stop).await {
                tracing::debug!(target = %target, %error, "bep46_background_poll_failed");
            }
        }
        if !due_polls.is_empty() {
            if *stop.borrow() {
                return None;
            }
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
        let due_reannounces: Vec<String> = subs
            .iter()
            .filter(|s| {
                !s.paused
                    && has_signed_item(s)
                    && s.last_reannounced_at
                        .is_none_or(|t| now >= t.saturating_add(REANNOUNCE_INTERVAL_SECS))
                    && reannounce_retry
                        .get(&s.target)
                        .is_none_or(|&retry_at| now >= retry_at)
            })
            .map(|s| s.target.clone())
            .collect();
        for target in &due_reannounces {
            if *stop.borrow() {
                return None;
            }
            self.reannounce_subscription(target, reannounce_retry, stop)
                .await;
        }

        let now = catalog::now();
        let due_pubs: Vec<String> = {
            let pending_map = self.pending_retries.lock().unwrap();
            pubs.iter()
                .filter(|p| match p.state {
                    PublicationState::Pending => pending_map
                        .get(&p.target)
                        .is_none_or(|&(retry_at, _)| now >= retry_at),
                    PublicationState::Published => {
                        p.last_published_at
                            .is_none_or(|t| now >= t.saturating_add(p.republish_interval_secs))
                            && republish_retry
                                .get(&p.target)
                                .is_none_or(|&retry_at| now >= retry_at)
                    }
                    PublicationState::Conflict => false,
                })
                .map(|p| p.target.clone())
                .collect()
        };
        for target in &due_pubs {
            if *stop.borrow() {
                return None;
            }
            self.republish_publication(target, republish_retry, stop)
                .await;
        }

        if !due_reannounces.is_empty() || !due_pubs.is_empty() {
            let Some((refreshed_subs, refreshed_pubs)) = self.load_state().await else {
                return Some(Instant::now() + MAX_IDLE_SLEEP);
            };
            subs = refreshed_subs;
            pubs = refreshed_pubs;
        }

        reannounce_retry.retain(|target, _| subs.iter().any(|s| &s.target == target));
        republish_retry.retain(|target, _| pubs.iter().any(|p| &p.target == target));
        {
            let mut pending_map = self.pending_retries.lock().unwrap();
            pending_map.retain(|target, _| {
                pubs.iter()
                    .any(|p| &p.target == target && p.state == PublicationState::Pending)
            });
            next_deadline(
                &subs,
                &pubs,
                reannounce_retry,
                republish_retry,
                &pending_map,
            )
        }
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
                    if !*supervisor.shutdown.borrow() {
                        let _ = supervisor.db.record_subscription_check(
                            target,
                            interactive,
                            now,
                            Some(&message),
                        );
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

    async fn reannounce_subscription(
        &self,
        target: &str,
        reannounce_retry: &mut HashMap<String, u64>,
        stop: &mut watch::Receiver<bool>,
    ) {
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
                reannounce_retry.remove(target);
                let supervisor = self.supervisor.lock().await;
                let _ = supervisor.db.record_subscription_reannounce(target, now);
            }
            _ => {
                // Best-effort reannouncement never overwrites last_error.
                reannounce_retry.insert(target.to_owned(), now + REANNOUNCE_RETRY_SECS);
            }
        }
    }

    async fn republish_publication(
        &self,
        target: &str,
        republish_retry: &mut HashMap<String, u64>,
        stop: &mut watch::Receiver<bool>,
    ) {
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

        // Check key presence before republishing so missing keys after restore-catalog surface cleanly.
        match load_stored_key(state_dir, pub_row.pubkey.clone()).await {
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => {
                let now = catalog::now();
                {
                    let supervisor = self.supervisor.lock().await;
                    let _ = supervisor.db.record_publication_error(
                        target,
                        pub_row.seq,
                        MISSING_KEY_ERROR,
                    );
                }
                if pub_row.state == PublicationState::Pending {
                    self.record_pending_backoff(target, now);
                } else {
                    republish_retry.insert(target.to_owned(), now + REPUBLISH_RETRY_SECS);
                }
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
        let result = tokio::select! {
            res = tokio::time::timeout(PUBLISH_TIMEOUT, session.dht_put_mutable(&item, cas)) => match res {
                Ok(inner) => inner,
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "DHT mutable republish timed out",
                )),
            },
            _ = stop.changed() => return,
        };

        let now = catalog::now();
        match result {
            Ok(report) if report.verified_conflict.is_some() => {
                let conflict = report.verified_conflict.unwrap();
                let message = format!(
                    "verified conflicting publication at seq {}; run publish --update to resolve",
                    conflict.seq()
                );
                self.pending_retries.lock().unwrap().remove(target);
                republish_retry.remove(target);
                let supervisor = self.supervisor.lock().await;
                let _ = supervisor.db.record_publication_outcome(
                    target,
                    pub_row.seq,
                    &PublicationOutcome {
                        state: PublicationState::Conflict,
                        cas_seq: None,
                        published_at: None,
                        stored_nodes: report.stored as u64,
                        cas_conflicts: report.cas_conflicts as u64,
                        seq_conflicts: report.seq_conflicts as u64,
                        error: Some(&message),
                    },
                );
            }
            Ok(report) if report.stored > 0 => {
                self.pending_retries.lock().unwrap().remove(target);
                republish_retry.remove(target);
                let supervisor = self.supervisor.lock().await;
                let _ = supervisor.db.record_publication_outcome(
                    target,
                    pub_row.seq,
                    &PublicationOutcome {
                        state: PublicationState::Published,
                        cas_seq: None,
                        published_at: Some(now),
                        stored_nodes: report.stored as u64,
                        cas_conflicts: report.cas_conflicts as u64,
                        seq_conflicts: report.seq_conflicts as u64,
                        error: None,
                    },
                );
            }
            Ok(report) => {
                let message = "no DHT nodes acknowledged publication";
                {
                    let supervisor = self.supervisor.lock().await;
                    let _ = supervisor.db.record_publication_outcome(
                        target,
                        pub_row.seq,
                        &PublicationOutcome {
                            state: pub_row.state,
                            cas_seq: cas,
                            published_at: None,
                            stored_nodes: 0,
                            cas_conflicts: report.cas_conflicts as u64,
                            seq_conflicts: report.seq_conflicts as u64,
                            error: Some(message),
                        },
                    );
                }
                if pub_row.state == PublicationState::Pending {
                    self.record_pending_backoff(target, now);
                } else {
                    republish_retry.insert(target.to_owned(), now + REPUBLISH_RETRY_SECS);
                }
            }
            Err(error) => {
                let message = format!("DHT unavailable: {error}");
                {
                    let supervisor = self.supervisor.lock().await;
                    let _ = supervisor.db.record_publication_outcome(
                        target,
                        pub_row.seq,
                        &PublicationOutcome {
                            state: pub_row.state,
                            cas_seq: cas,
                            published_at: None,
                            stored_nodes: 0,
                            cas_conflicts: 0,
                            seq_conflicts: 0,
                            error: Some(&message),
                        },
                    );
                }
                if pub_row.state == PublicationState::Pending {
                    self.record_pending_backoff(target, now);
                } else {
                    republish_retry.insert(target.to_owned(), now + REPUBLISH_RETRY_SECS);
                }
            }
        }
    }

    fn record_pending_backoff(&self, target: &str, now: u64) {
        let mut map = self.pending_retries.lock().unwrap();
        let next_attempt = map.get(target).map_or(1, |&(_, a)| a.saturating_add(1));
        let delay = PENDING_RETRY_BASE_SECS
            .saturating_mul(1u64 << next_attempt.saturating_sub(1).min(8))
            .min(PENDING_RETRY_MAX_SECS);
        map.insert(target.to_owned(), (now.saturating_add(delay), next_attempt));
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

fn parse_hex_salt(input: &str) -> Result<Vec<u8>, control::Error> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(2) || bytes.len() > 128 {
        return Err(control::Error::Invalid(
            "salt must be even-length hex of at most 64 bytes".into(),
        ));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Result<u8, control::Error> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(control::Error::Invalid(
            "salt must be valid hexadecimal".into(),
        )),
    }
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
