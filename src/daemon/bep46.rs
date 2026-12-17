//! Background coordinator and per-target serialization for BEP 46 feeds.
use crate::{
    catalog::{self, Subscription},
    control, encoding,
    supervisor::Supervisor,
};
use spill::protocol::{
    dht::mutable::MutableItem,
    magnet::{Bep46Payload, MutableMagnet},
};
use std::{collections::HashMap, io, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Notify, watch};

const REANNOUNCE_INTERVAL_SECS: u64 = 3600;
const REANNOUNCE_RETRY_SECS: u64 = 300;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(45);
const REANNOUNCE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_IDLE_SLEEP: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Coordinator {
    supervisor: Arc<Mutex<Supervisor>>,
    target_locks: Arc<std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    wake: Arc<Notify>,
}

impl Coordinator {
    pub fn new(supervisor: Arc<Mutex<Supervisor>>) -> Self {
        Self {
            supervisor,
            target_locks: Arc::default(),
            wake: Arc::new(Notify::new()),
        }
    }

    pub fn wake(&self) {
        self.wake.notify_one();
    }

    pub fn target_lock(&self, target: &str) -> Arc<Mutex<()>> {
        let mut locks = self.target_locks.lock().unwrap();
        locks
            .entry(target.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    pub async fn refresh_subscription(&self, target: &str) -> Result<Subscription, control::Error> {
        let mut stop = self.supervisor.lock().await.shutdown.subscribe();
        self.poll_subscription(target, true, &mut stop)
            .await?
            .ok_or_else(|| control::Error::MissingSubscription(target.to_owned()))
    }

    pub async fn run(self, mut stop: watch::Receiver<bool>) {
        let mut reannounce_retry: HashMap<String, u64> = HashMap::new();
        loop {
            if *stop.borrow() {
                break;
            }
            self.process_retirements().await;

            let now = catalog::now();
            let due_polls: Vec<String> = {
                let supervisor = self.supervisor.lock().await;
                match supervisor.db.subscriptions() {
                    Ok(subs) => subs
                        .into_iter()
                        .filter(|s| {
                            !s.paused
                                && s.last_checked_at
                                    .is_none_or(|t| now >= t.saturating_add(s.poll_interval_secs))
                        })
                        .map(|s| s.target)
                        .collect(),
                    Err(error) => {
                        tracing::warn!(%error, "bep46_list_subscriptions_failed");
                        Vec::new()
                    }
                }
            };
            for target in due_polls {
                if *stop.borrow() {
                    break;
                }
                if let Err(error) = self.poll_subscription(&target, false, &mut stop).await {
                    tracing::debug!(target = %target, %error, "bep46_background_poll_failed");
                }
            }

            if *stop.borrow() {
                break;
            }
            self.process_retirements().await;

            let now = catalog::now();
            let due_reannounces: Vec<String> = {
                let supervisor = self.supervisor.lock().await;
                match supervisor.db.subscriptions() {
                    Ok(subs) => subs
                        .into_iter()
                        .filter(|s| {
                            !s.paused
                                && s.seq.is_some()
                                && s.signed_value.is_some()
                                && s.signature.is_some()
                                && s.last_reannounced_at.is_none_or(|t| {
                                    now >= t.saturating_add(REANNOUNCE_INTERVAL_SECS)
                                })
                                && reannounce_retry
                                    .get(&s.target)
                                    .is_none_or(|&retry_at| now >= retry_at)
                        })
                        .map(|s| s.target)
                        .collect(),
                    Err(_) => Vec::new(),
                }
            };
            for target in due_reannounces {
                if *stop.borrow() {
                    break;
                }
                self.reannounce_subscription(&target, &mut reannounce_retry, &mut stop)
                    .await;
            }

            let sleep = self.next_sleep(&reannounce_retry).await;
            tokio::select! {
                _ = stop.changed() => break,
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(sleep) => {}
            }
        }
    }

    async fn next_sleep(&self, reannounce_retry: &HashMap<String, u64>) -> Duration {
        let now = catalog::now();
        let supervisor = self.supervisor.lock().await;
        let Ok(subs) = supervisor.db.subscriptions() else {
            return MAX_IDLE_SLEEP;
        };
        let mut earliest: Option<u64> = None;
        for sub in subs {
            if sub.paused {
                continue;
            }
            let poll_due = sub
                .last_checked_at
                .map_or(now, |t| t.saturating_add(sub.poll_interval_secs));
            earliest = Some(earliest.map_or(poll_due, |e| e.min(poll_due)));
            if sub.seq.is_some() && sub.signed_value.is_some() && sub.signature.is_some() {
                let mut reannounce_due = sub
                    .last_reannounced_at
                    .map_or(now, |t| t.saturating_add(REANNOUNCE_INTERVAL_SECS));
                if let Some(&retry_at) = reannounce_retry.get(&sub.target) {
                    reannounce_due = reannounce_due.max(retry_at);
                }
                earliest = Some(earliest.map_or(reannounce_due, |e| e.min(reannounce_due)));
            }
        }
        match earliest {
            Some(due) if due <= now => Duration::from_secs(1),
            Some(due) => Duration::from_secs((due - now).min(MAX_IDLE_SLEEP.as_secs())),
            None => MAX_IDLE_SLEEP,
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
        let mut changed = false;
        for torrent_id in retirements {
            match supervisor.db.execute_subscription_retirement(&torrent_id) {
                Ok(Some(_)) => changed = true,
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
        let item = match lookup {
            Ok(Some(item)) => item,
            Ok(None) => {
                let supervisor = self.supervisor.lock().await;
                return Ok(supervisor.db.record_subscription_check(target, now, None)?);
            }
            Err(error) => {
                let message = error.to_string();
                {
                    let supervisor = self.supervisor.lock().await;
                    let _ = supervisor
                        .db
                        .record_subscription_check(target, now, Some(&message));
                }
                if interactive {
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotConnected
                            | io::ErrorKind::TimedOut
                            | io::ErrorKind::WouldBlock
                    ) {
                        return Err(control::Error::Unavailable(format!(
                            "DHT unavailable: {message}"
                        )));
                    }
                    return Err(control::Error::Io(error));
                }
                return Ok(None);
            }
        };

        let payload = match Bep46Payload::decode(item.value()) {
            Ok(payload) => payload,
            Err(error) => {
                let message = error.to_string();
                let supervisor = self.supervisor.lock().await;
                let _ = supervisor
                    .db
                    .record_subscription_check(target, now, Some(&message));
                if interactive {
                    return Err(control::Error::Invalid(message));
                }
                return Ok(None);
            }
        };

        let mutable = MutableMagnet::parse(&sub.uri, Default::default())
            .map_err(|e| control::Error::Invalid(e.to_string()))?;
        let resolved_uri = mutable.resolve_uri(&payload);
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
        if !sub.remote && supervisor.db.row(&ih_hex)?.is_none() {
            std::fs::create_dir_all(&version_dir)?;
        }
        let Some(update) = supervisor.db.apply_subscription_update(
            target,
            &item,
            &payload,
            &resolved_uri,
            version_dir,
            now,
        )?
        else {
            return Ok(None);
        };
        if update.torrent_inserted {
            supervisor.reconcile().await?;
        }
        drop(supervisor);
        self.wake();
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
