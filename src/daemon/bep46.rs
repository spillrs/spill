//! Background coordinator and per-target serialization for BEP 46 feeds.
use crate::{
    catalog::{self, Subscription},
    control, encoding,
    supervisor::Supervisor,
};
use spill::protocol::{
    dht::mutable::MutableItem,
    magnet::{Bep46Payload, Magnet, MutableMagnet},
};
use std::{
    collections::{HashMap, HashSet},
    io,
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
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(45);
const REANNOUNCE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_IDLE_SLEEP: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Coordinator {
    supervisor: Arc<Mutex<Supervisor>>,
    target_locks: Arc<std::sync::Mutex<HashMap<String, Weak<Mutex<()>>>>>,
    immediate_polls: Arc<std::sync::Mutex<HashSet<String>>>,
    wake: Arc<Notify>,
    poll_wake: Arc<AtomicBool>,
    retirement_wake: Arc<AtomicBool>,
    has_pending_retirements: Arc<AtomicBool>,
}

impl Coordinator {
    pub fn new(supervisor: Arc<Mutex<Supervisor>>) -> Self {
        Self {
            supervisor,
            target_locks: Arc::default(),
            immediate_polls: Arc::default(),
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

    pub fn target_lock(&self, target: &str) -> Arc<Mutex<()>> {
        let mut locks = self.target_locks.lock().unwrap();
        if let Some(lock) = locks.get(target).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, weak| weak.strong_count() > 0);
        let lock = Arc::new(Mutex::new(()));
        locks.insert(target.to_owned(), Arc::downgrade(&lock));
        lock
    }

    pub async fn refresh_subscription(&self, target: &str) -> Result<Subscription, control::Error> {
        self.cancel_pending_poll(target);
        let mut stop = self.supervisor.lock().await.shutdown.subscribe();
        self.poll_subscription(target, true, &mut stop)
            .await?
            .ok_or_else(|| control::Error::MissingSubscription(target.to_owned()))
    }

    pub async fn run(self, mut stop: watch::Receiver<bool>) {
        let mut reannounce_retry: HashMap<String, u64> = HashMap::new();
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
                    .run_schedule_pass(&mut reannounce_retry, &mut stop)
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

    async fn load_subscriptions(&self) -> Option<Vec<Subscription>> {
        let supervisor = self.supervisor.lock().await;
        match supervisor.db.subscriptions() {
            Ok(subs) => Some(subs),
            Err(error) => {
                tracing::warn!(%error, "bep46_list_subscriptions_failed");
                None
            }
        }
    }

    async fn run_schedule_pass(
        &self,
        reannounce_retry: &mut HashMap<String, u64>,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<Instant> {
        let Some(mut subs) = self.load_subscriptions().await else {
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
            let Some(refreshed) = self.load_subscriptions().await else {
                return Some(Instant::now() + MAX_IDLE_SLEEP);
            };
            subs = refreshed;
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
        if !due_reannounces.is_empty() {
            let Some(refreshed) = self.load_subscriptions().await else {
                return Some(Instant::now() + MAX_IDLE_SLEEP);
            };
            subs = refreshed;
        }

        reannounce_retry.retain(|target, _| subs.iter().any(|s| &s.target == target));
        next_deadline(&subs, reannounce_retry)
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
}

fn has_signed_item(sub: &Subscription) -> bool {
    sub.seq.is_some() && sub.signed_value.is_some() && sub.signature.is_some()
}

fn next_deadline(
    subs: &[Subscription],
    reannounce_retry: &HashMap<String, u64>,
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
