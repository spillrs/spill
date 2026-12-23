//! Sequential BEP 12 announces over session-owned transports.
use crate::engine::{core::AnnounceEvent, torrent::telemetry::TrackerStatus};
use crate::protocol::{
    bencode::{self, Value},
    metainfo::OwnedMetainfo,
    tracker::{http, udp},
};
use std::{
    collections::BTreeSet,
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, timeout, timeout_at};
use url::Url;

const MIN_INTERVAL: Duration = Duration::from_secs(300);
// Cap BEP 31 `retry in` hints at 24 hours so extreme values cannot overflow
// `Instant` deadlines or wedge retries indefinitely.
const MAX_RETRY_IN: Duration = Duration::from_secs(24 * 60 * 60);
const BODY_CAP: usize = 64 * 1024;
const PEER_CAP: usize = 200;
const CODEC: udp::Limits = udp::Limits {
    max_packet_len: 65_507,
    max_peers: (65_507 - 20) / 6,
};
type Pending = Pin<Box<dyn Future<Output = io::Result<Reply>> + Send>>;
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid tracker reply or endpoint",
    )
}
fn tracker_failure(message: &[u8]) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        String::from_utf8_lossy(message).into_owned(),
    )
}
fn random() -> io::Result<u32> {
    let mut bytes = [0; 4];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(u32::from_ne_bytes(bytes))
}
#[derive(Clone, Copy)]
pub(in crate::engine) struct Counters {
    pub(in crate::engine) downloaded: u64,
    pub(in crate::engine) corrupt: u64,
    pub(in crate::engine) uploaded: u64,
    pub(in crate::engine) left: u64,
    pub(in crate::engine) partial_seed: bool,
}
struct Reply {
    interval: Duration,
    min_interval: Duration,
    peers: Vec<SocketAddr>,
    seeders: Option<u64>,
    leechers: Option<u64>,
    tracker_id: Option<Vec<u8>>,
    warning: Option<String>,
    error: Option<io::Error>,
    disabled: bool,
}
pub(in crate::engine) enum Event {
    Peers(Vec<SocketAddr>),
    StatusChanged,
    TrackerChanged { previous: usize },
}
struct Tracker {
    url: Option<Url>,
    registered: bool,
    restart: bool,
    baseline: Option<Counters>,
    // Frozen wire counters must survive a new baseline on the same URL.
    stopped_counters: Option<Counters>,
    tracker_id: Option<Vec<u8>>,
    status: TrackerStatus,
    last_reply: Option<Instant>,
    next_allowed: Instant,
    next_announce: Instant,
    fails: u8,
    disabled: bool,
    completed_delivered: bool,
    pending: Option<(Option<AnnounceEvent>, Pending)>,
}
impl Tracker {
    fn session_counters(&self, counters: Counters) -> Counters {
        let Some(baseline) = self.baseline else {
            return counters;
        };
        Counters {
            // Later hash failures can reduce the net download total below its baseline.
            downloaded: counters.downloaded.saturating_sub(baseline.downloaded),
            uploaded: counters.uploaded - baseline.uploaded,
            corrupt: counters.corrupt - baseline.corrupt,
            ..counters
        }
    }
}
pub(in crate::engine) struct AnnounceOptions {
    pub(in crate::engine) hash: [u8; 20],
    pub(in crate::engine) peer: [u8; 20],
    pub(in crate::engine) port: tokio::sync::watch::Receiver<u16>,
    pub(in crate::engine) left: u64,
    pub(in crate::engine) private: bool,
    pub(in crate::engine) announce_all_tiers: bool,
    pub(in crate::engine) allow_local_network: bool,
    pub(in crate::engine) client: crate::engine::network::HttpClients,
    pub(in crate::engine) udp: crate::engine::session::udp::Transport,
    pub(in crate::engine) completed_announce: Option<bool>,
    pub(in crate::engine) checkpoint: Arc<dyn Fn(bool) -> io::Result<()> + Send + Sync>,
}
struct Retiring {
    url: String,
    parsed: Option<Url>,
    exchange: Pending,
}
impl Retiring {
    fn matches(&self, tracker: &Tracker) -> bool {
        self.url == tracker.status.url || (self.parsed.is_some() && self.parsed == tracker.url)
    }
}
pub(in crate::engine) struct Announcer {
    trackers: Vec<Tracker>,
    retiring: Vec<Retiring>,
    private: bool,
    announce_all_tiers: bool,
    selected: usize,
    pub(in crate::engine) hash: [u8; 20],
    peer: [u8; 20],
    port: tokio::sync::watch::Receiver<u16>,
    key: u32,
    counters: Counters,
    allow_local_network: bool,
    client: crate::engine::network::HttpClients,
    udp: crate::engine::session::udp::Transport,
    completed_pending: bool,
    completed_acknowledged: bool,
    completed_delivered_any: bool,
    checkpoint: Arc<dyn Fn(bool) -> io::Result<()> + Send + Sync>,
    // A select! cancellation must not abandon an in-progress acknowledgement.
    checkpoint_job: Option<(bool, tokio::task::JoinHandle<io::Result<()>>)>,
}
impl Announcer {
    fn parse_trackers(
        tiers: Vec<Vec<Vec<u8>>>,
        hash: [u8; 20],
        private: bool,
        announce_all_tiers: bool,
    ) -> Vec<Tracker> {
        let mut parsed = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for (tier, urls) in tiers.into_iter().enumerate() {
            let trackers: Vec<_> = urls
                .into_iter()
                .filter(|raw| seen.insert(raw.clone()))
                .enumerate()
                .map(|(slot, raw)| {
                    let url = std::str::from_utf8(&raw)
                        .ok()
                        .and_then(crate::engine::settings::parse_tracker_url);
                    Tracker {
                        url,
                        registered: false,
                        restart: true,
                        baseline: None,
                        stopped_counters: None,
                        tracker_id: None,
                        last_reply: None,
                        next_allowed: Instant::now(),
                        next_announce: Instant::now(),
                        fails: 0,
                        disabled: false,
                        completed_delivered: false,
                        pending: None,
                        status: TrackerStatus {
                            swarm: hash,
                            url: String::from_utf8_lossy(&raw).into_owned(),
                            tier,
                            slot,
                            state: "Idle",
                            active: false,
                            exchanges: 0,
                            failures: 0,
                            last_reply_ago_ms: None,
                            next_announce_ms: Some(0),
                            seeders: None,
                            leechers: None,
                            peers_returned: None,
                            error: None,
                            warning: None,
                        },
                    }
                })
                .collect();
            parsed.extend(trackers);
        }
        // Private URLs can have different authorization even on the same host.
        if !private {
            for i in 0..parsed.len() {
                let Some(url) = parsed[i].url.as_ref() else {
                    continue;
                };
                if url.scheme() != "udp" {
                    continue;
                }
                let tier = parsed[i].status.tier;
                if let Some(j) = (0..i).find(|&j| {
                    (!announce_all_tiers || parsed[j].status.tier == tier)
                        && parsed[j].url.as_ref().is_some_and(|other| {
                            other.scheme() != "udp" && other.host_str() == url.host_str()
                        })
                }) {
                    parsed.swap(i, j);
                }
            }
        }
        parsed
    }
    pub(in crate::engine) fn new(
        tiers: Vec<Vec<Vec<u8>>>,
        options: AnnounceOptions,
    ) -> io::Result<Option<Self>> {
        let AnnounceOptions {
            hash,
            peer,
            port,
            left,
            private,
            announce_all_tiers,
            allow_local_network,
            client,
            udp,
            completed_announce,
            checkpoint,
        } = options;
        let announce_all_tiers = announce_all_tiers && !private;
        let parsed = Self::parse_trackers(tiers, hash, private, announce_all_tiers);
        if parsed.is_empty() {
            return Ok(None);
        }
        let completed_pending = completed_announce == Some(false);
        Ok(Some(Self {
            trackers: parsed,
            retiring: Vec::new(),
            private,
            announce_all_tiers,
            selected: 0,
            hash,
            peer,
            port,
            key: random()?,
            counters: Counters {
                downloaded: 0,
                corrupt: 0,
                uploaded: 0,
                left,
                partial_seed: false,
            },
            allow_local_network,
            client,
            udp,
            completed_pending,
            completed_acknowledged: completed_announce == Some(true),
            completed_delivered_any: false,
            checkpoint,
            checkpoint_job: None,
        }))
    }
    pub(in crate::engine) fn metainfo(meta: &OwnedMetainfo) -> Vec<Vec<Vec<u8>>> {
        meta.tracker_tiers()
    }
    pub(in crate::engine) fn update_counters(&mut self, counters: Counters) {
        let changed = self.counters.partial_seed != counters.partial_seed;
        self.counters = counters;
        if changed {
            self.reannounce();
        }
    }
    fn working_tiers(&self) -> BTreeSet<usize> {
        self.trackers
            .iter()
            .filter(|t| !t.disabled && t.fails == 0)
            .map(|t| t.status.tier)
            .collect()
    }
    fn tier_completed(&self, tier: usize) -> bool {
        self.trackers
            .iter()
            .any(|t| t.status.tier == tier && t.completed_delivered)
    }
    fn all_working_tiers_completed(&self) -> bool {
        self.working_tiers()
            .into_iter()
            .all(|tier| self.tier_completed(tier))
    }
    pub(in crate::engine) async fn request(&mut self, event: AnnounceEvent) -> io::Result<()> {
        match event {
            AnnounceEvent::Completed if !self.completed_pending && !self.completed_acknowledged => {
                self.start_checkpoint(false);
                self.acknowledge().await?;
                self.completed_pending = true;
                self.completed_delivered_any = false;
                for tracker in &mut self.trackers {
                    tracker.completed_delivered = false;
                }
            }
            AnnounceEvent::Completed => return Ok(()),
            AnnounceEvent::Started | AnnounceEvent::Paused => {}
            AnnounceEvent::Stopped => return Ok(()),
        }
        Ok(())
    }
    fn start_checkpoint(&mut self, delivered: bool) {
        assert!(self.checkpoint_job.is_none());
        let checkpoint = self.checkpoint.clone();
        self.checkpoint_job = Some((
            delivered,
            tokio::task::spawn_blocking(move || checkpoint(delivered)),
        ));
    }
    async fn join_checkpoint(&mut self) -> io::Result<Option<bool>> {
        let Some((delivered, job)) = &mut self.checkpoint_job else {
            return Ok(None);
        };
        let delivered = *delivered;
        let result = job.await.map_err(io::Error::other).and_then(|r| r);
        self.checkpoint_job = None;
        result.map(|()| Some(delivered))
    }
    async fn acknowledge(&mut self) -> io::Result<()> {
        if self.join_checkpoint().await? == Some(true) {
            self.completed_pending = false;
            self.completed_acknowledged = true;
        }
        Ok(())
    }
    pub(in crate::engine) fn completion_pending(&self) -> bool {
        self.completed_pending && !self.counters.partial_seed
    }
    pub(in crate::engine) fn reannounce(&mut self) {
        for tracker in self
            .trackers
            .iter_mut()
            .filter(|t| t.fails == 0 && t.pending.is_none())
        {
            tracker.next_announce = Instant::now();
        }
    }
    fn is_retiring(&self, tracker: &Tracker) -> bool {
        self.retiring
            .iter()
            .any(|retiring| retiring.matches(tracker))
    }
    fn next_due(&self) -> Instant {
        if self.trackers.is_empty() {
            return Instant::now() + Duration::from_secs(60);
        }
        if self.private {
            let tracker = &self.trackers[self.selected];
            return if tracker.disabled || tracker.pending.is_some() || self.is_retiring(tracker) {
                Instant::now() + Duration::from_secs(60)
            } else {
                tracker.next_announce.max(tracker.next_allowed)
            };
        }
        let mut earliest = None;
        let mut done_tier = None;
        for tracker in self.trackers.iter().filter(|t| !t.disabled) {
            if self.announce_all_tiers && done_tier == Some(tracker.status.tier) {
                continue;
            }
            if tracker.pending.is_none() && !self.is_retiring(tracker) {
                let due = tracker.next_announce.max(tracker.next_allowed);
                earliest = Some(earliest.map_or(due, |at: Instant| at.min(due)));
            }
            if tracker.fails == 0 {
                if self.announce_all_tiers {
                    done_tier = Some(tracker.status.tier);
                } else {
                    break;
                }
            }
        }
        earliest.unwrap_or_else(|| Instant::now() + Duration::from_secs(60))
    }
    pub(in crate::engine) fn exchanges(&self) -> u64 {
        self.trackers
            .iter()
            .map(|t| u64::from(t.status.exchanges))
            .sum()
    }
    pub(in crate::engine) fn snapshots(&self) -> Vec<TrackerStatus> {
        if self.trackers.is_empty() {
            return Vec::new();
        }
        let mut active = vec![false; self.trackers.len()];
        if self.private {
            active[self.selected] = true;
        } else if self.announce_all_tiers {
            let mut tier_start = 0;
            while tier_start < self.trackers.len() {
                let tier = self.trackers[tier_start].status.tier;
                let mut tier_end = tier_start + 1;
                while tier_end < self.trackers.len() && self.trackers[tier_end].status.tier == tier
                {
                    tier_end += 1;
                }
                let slice = &self.trackers[tier_start..tier_end];
                if let Some(offset) = slice
                    .iter()
                    .position(|tracker| !tracker.disabled && tracker.fails == 0)
                    .or_else(|| slice.iter().position(|tracker| !tracker.disabled))
                {
                    active[tier_start + offset] = true;
                }
                tier_start = tier_end;
            }
            if !active.iter().any(|&a| a) {
                active[0] = true;
            }
        } else {
            let selected = self
                .trackers
                .iter()
                .position(|tracker| !tracker.disabled && tracker.fails == 0)
                .or_else(|| self.trackers.iter().position(|tracker| !tracker.disabled))
                .unwrap_or(0);
            active[selected] = true;
        }
        self.trackers
            .iter()
            .enumerate()
            .map(|(index, t)| {
                let mut status = t.status.clone();
                status.active = active[index];
                status.last_reply_ago_ms = t.last_reply.map(|at| at.elapsed().as_millis() as u64);
                status.next_announce_ms = (!t.disabled).then(|| {
                    t.next_announce
                        .max(t.next_allowed)
                        .saturating_duration_since(Instant::now())
                        .as_millis() as u64
                });
                status
            })
            .collect()
    }
    fn exchange(&self, tracker: &Tracker, event: Option<AnnounceEvent>) -> Pending {
        let url = tracker.url.clone();
        let allow_local_network = self.allow_local_network;
        let tracker_id = tracker.tracker_id.clone();
        let counters = if event == Some(AnnounceEvent::Stopped) {
            tracker
                .stopped_counters
                .unwrap_or_else(|| tracker.session_counters(self.counters))
        } else {
            tracker.session_counters(self.counters)
        };
        let corrupt = counters.corrupt;
        let client = self.client.clone();
        let udp = self.udp.clone();
        let a = udp::Announce {
            info_hash: self.hash,
            peer_id: self.peer,
            port: *self.port.borrow(),
            downloaded: counters.downloaded,
            uploaded: counters.uploaded,
            left: counters.left,
            event: match event {
                Some(AnnounceEvent::Started) => udp::EVENT_STARTED,
                Some(AnnounceEvent::Completed) => udp::EVENT_COMPLETED,
                Some(AnnounceEvent::Stopped) => udp::EVENT_STOPPED,
                Some(AnnounceEvent::Paused) => udp::EVENT_PAUSED,
                None => udp::EVENT_NONE,
            },
            ip: Ipv4Addr::UNSPECIFIED,
            key: self.key,
            num_want: if matches!(event, Some(AnnounceEvent::Stopped)) {
                0
            } else {
                PEER_CAP as i32
            },
        };
        Box::pin(async move {
            let deadline = Instant::now()
                + if matches!(event, Some(AnnounceEvent::Stopped)) {
                    Duration::from_secs(5)
                } else {
                    Duration::from_secs(30)
                };
            timeout_at(deadline, async {
                let url = url.ok_or_else(invalid)?;
                if url.scheme() == "udp" {
                    udp_announce(url, a, allow_local_network, udp, deadline).await
                } else {
                    http_announce(
                        url,
                        a,
                        udp.address.port(),
                        corrupt,
                        allow_local_network,
                        tracker_id.as_deref(),
                        client,
                        deadline,
                    )
                    .await
                }
            })
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
        })
    }
    /// Retain each exchange across select! cancellation; never restart network I/O on a tick.
    pub(in crate::engine) async fn next(&mut self) -> io::Result<Event> {
        self.acknowledge().await?;
        loop {
            if self.trackers.is_empty() && self.retiring.is_empty() {
                std::future::pending::<()>().await;
            }
            let now = Instant::now();
            let mut done_tier = None;
            for index in 0..self.trackers.len() {
                let tracker = &self.trackers[index];
                let tier = tracker.status.tier;
                if tracker.disabled
                    || (self.private && index != self.selected)
                    || (self.announce_all_tiers && done_tier == Some(tier))
                {
                    continue;
                }
                let working = tracker.fails == 0;
                let tier_completing = self.completion_pending()
                    && (!self.announce_all_tiers || !self.tier_completed(tier));
                let completing = tier_completing && working;
                if tracker.pending.is_none()
                    && !self.is_retiring(tracker)
                    && (completing || now + Duration::from_secs(1) >= tracker.next_announce)
                    && (completing || now >= tracker.next_allowed)
                {
                    let event = if self.counters.partial_seed {
                        Some(AnnounceEvent::Paused)
                    } else if tracker.restart {
                        Some(AnnounceEvent::Started)
                    } else {
                        tier_completing.then_some(AnnounceEvent::Completed)
                    };
                    let exchange = self.exchange(tracker, event);
                    self.trackers[index].pending = Some((event, exchange));
                }
                // A known failure must not hold up the next working tracker.
                if self.private || (working && !self.announce_all_tiers) {
                    break;
                }
                if working {
                    done_tier = Some(tier);
                }
            }
            let due = self.next_due();
            let reply = tokio::select! {
                reply = std::future::poll_fn(|cx| {
                    let mut unblocked = false;
                    self.retiring.retain_mut(|retiring| match retiring.exchange.as_mut().poll(cx) {
                        std::task::Poll::Pending => true,
                        std::task::Poll::Ready(_) => {
                            if self.trackers.iter().any(|tracker| retiring.matches(tracker)) {
                                unblocked = true;
                            }
                            false
                        }
                    });
                    if unblocked {
                        return std::task::Poll::Ready(None);
                    }
                    for (index, tracker) in self.trackers.iter_mut().enumerate() {
                        if let Some((_, exchange)) = &mut tracker.pending
                            && let std::task::Poll::Ready(reply) = exchange.as_mut().poll(cx)
                        {
                            return std::task::Poll::Ready(Some((index, reply)));
                        }
                    }
                    std::task::Poll::Pending
                }) => reply,
                _ = tokio::time::sleep_until(due), if !self.trackers.is_empty() => continue,
            };
            let Some((index, result)) = reply else {
                continue;
            };
            let (sent_event, _) = self.trackers[index].pending.take().expect("exchange");
            let mut retry_interval = Duration::ZERO;
            let result = match result {
                Ok(mut reply) if reply.error.is_some() => {
                    retry_interval = reply.interval;
                    self.trackers[index].disabled = reply.disabled;
                    self.trackers[index].status.warning = reply.warning;
                    Err(reply.error.take().expect("tracker failure"))
                }
                result => result,
            };
            let swarm_key = std::fmt::from_fn(|f| {
                self.hash
                    .iter()
                    .try_for_each(|byte| write!(f, "{byte:02x}"))
            });
            let tracker = &mut self.trackers[index];
            tracker.status.exchanges = tracker.status.exchanges.saturating_add(1);
            match result {
                Ok(reply) => {
                    if tracker.fails != 0 {
                        tracing::debug!(%swarm_key,tier=tracker.status.tier,slot=tracker.status.slot,"tracker_recovered");
                    }
                    tracker.registered = true;
                    tracker.restart = false;
                    tracker.stopped_counters = None;
                    tracker.last_reply = Some(Instant::now());
                    tracker.status.state = "Success";
                    tracker.status.error = None;
                    tracker.status.warning = reply.warning;
                    if let Some(id) = reply.tracker_id {
                        tracker.tracker_id = Some(id);
                    }
                    tracker.status.peers_returned = Some(reply.peers.len());
                    tracker.status.seeders = reply.seeders;
                    tracker.status.leechers = reply.leechers;
                    tracker.next_allowed = Instant::now() + reply.min_interval;
                    tracker.next_announce = if (sent_event == Some(AnnounceEvent::Paused))
                        != self.counters.partial_seed
                    {
                        Instant::now()
                    } else {
                        Instant::now() + reply.interval
                    };
                    tracker.fails = 0;
                    if matches!(sent_event, Some(AnnounceEvent::Completed)) {
                        tracker.completed_delivered = true;
                        self.completed_delivered_any = true;
                        if !self.announce_all_tiers || self.all_working_tiers_completed() {
                            self.start_checkpoint(true);
                            self.acknowledge().await?;
                        }
                    }
                    return Ok(Event::Peers(reply.peers));
                }
                Err(error) => {
                    tracker.status.state = "Error";
                    tracker.status.failures = tracker.status.failures.saturating_add(1);
                    tracker.status.peers_returned = Some(0);
                    let message = error.to_string();
                    let changed = tracker.status.error.as_deref() != Some(message.as_str());
                    tracker.status.error = Some(message);
                    tracker.fails = (tracker.fails + 1).min(127);
                    let fails = u64::from(tracker.fails);
                    let delay = Duration::from_secs((5 + fails * fails * 5 * 250 / 100).min(3600))
                        .max(retry_interval);
                    tracker.next_announce = Instant::now() + delay;
                    if changed {
                        tracing::debug!(%swarm_key,tier=tracker.status.tier,slot=tracker.status.slot,kind=?error.kind(),%error,retry_secs=delay.as_secs(),disabled=tracker.disabled,"tracker_failed");
                    }
                    if self.private {
                        let replacement = (1..self.trackers.len())
                            .map(|offset| (index + offset) % self.trackers.len())
                            .filter(|&candidate| !self.trackers[candidate].disabled)
                            .min_by_key(|&candidate| {
                                let tracker = &self.trackers[candidate];
                                tracker.next_announce.max(tracker.next_allowed)
                            });
                        if let Some(replacement) = replacement {
                            let current = &self.trackers[index];
                            let next = &self.trackers[replacement];
                            if current.disabled
                                || next.next_announce.max(next.next_allowed)
                                    <= current.next_announce.max(current.next_allowed)
                            {
                                if !self.trackers[index].restart {
                                    self.trackers[index].stopped_counters =
                                        Some(self.trackers[index].session_counters(self.counters));
                                }
                                self.trackers[replacement].restart = true;
                                self.selected = replacement;
                                return Ok(Event::TrackerChanged { previous: index });
                            }
                        }
                    } else {
                        let failed = self.trackers.remove(index);
                        let mut end = index;
                        while end < self.trackers.len()
                            && self.trackers[end].status.tier == failed.status.tier
                        {
                            end += 1;
                        }
                        self.trackers.insert(end, failed);
                        if self.announce_all_tiers
                            && self.completed_pending
                            && self.completed_delivered_any
                            && self.all_working_tiers_completed()
                        {
                            self.start_checkpoint(true);
                            self.acknowledge().await?;
                        }
                    }
                    return Ok(Event::StatusChanged);
                }
            }
        }
    }
    pub(in crate::engine) fn would_switch_private(&self, tiers: &[Vec<Vec<u8>>]) -> bool {
        if !self.private {
            return false;
        }
        let Some(active) = self.trackers.get(self.selected) else {
            return false;
        };
        !tiers
            .iter()
            .flatten()
            .any(|raw| String::from_utf8_lossy(raw) == active.status.url.as_str())
    }
    pub(in crate::engine) fn set_tiers(&mut self, tiers: Vec<Vec<Vec<u8>>>, counters: Counters) {
        self.update_counters(counters);
        let parsed = Self::parse_trackers(tiers, self.hash, self.private, self.announce_all_tiers);
        let old_selected_url = self
            .trackers
            .get(self.selected)
            .map(|tracker| tracker.status.url.clone());
        let mut old_by_url: std::collections::HashMap<String, Tracker> =
            std::mem::take(&mut self.trackers)
                .into_iter()
                .map(|tracker| (tracker.status.url.clone(), tracker))
                .collect();
        let mut merged = Vec::with_capacity(parsed.len());
        for new_tracker in parsed {
            if let Some(mut existing) = old_by_url.remove(&new_tracker.status.url) {
                existing.status.tier = new_tracker.status.tier;
                existing.status.slot = new_tracker.status.slot;
                merged.push(existing);
            } else {
                merged.push(new_tracker);
            }
        }
        for mut tracker in old_by_url.into_values() {
            tracker.pending = None;
            if !tracker.restart {
                tracker.stopped_counters = Some(tracker.session_counters(counters));
            }
            if tracker.registered && !tracker.disabled && self.retiring.len() < 128 {
                let exchange = self.exchange(&tracker, Some(AnnounceEvent::Stopped));
                self.retiring.push(Retiring {
                    url: tracker.status.url,
                    parsed: tracker.url,
                    exchange,
                });
            }
        }
        self.trackers = merged;
        if self.private {
            if let Some(position) = old_selected_url.as_deref().and_then(|url| {
                self.trackers
                    .iter()
                    .position(|tracker| tracker.status.url == url)
            }) {
                self.selected = position;
            } else {
                self.selected = 0;
                if let Some(active) = self.trackers.first_mut() {
                    active.restart = true;
                    active.baseline = Some(counters);
                }
            }
        } else {
            self.selected = 0;
        }
        if self.announce_all_tiers
            && self.completed_pending
            && self.completed_delivered_any
            && self.checkpoint_job.is_none()
            && self.all_working_tiers_completed()
        {
            self.start_checkpoint(true);
        }
    }
    pub(in crate::engine) async fn retire_tracker(&mut self, previous: usize, counters: Counters) {
        if !self.trackers[previous].restart {
            self.trackers[previous].stopped_counters =
                Some(self.trackers[previous].session_counters(counters));
        }
        self.update_counters(counters);
        // Old stop attempts must retain their original session's baseline.
        self.stop_trackers(&[previous, self.selected]).await;
        self.trackers[self.selected].baseline = Some(counters);
    }
    pub(in crate::engine) async fn drain(&mut self) -> io::Result<()> {
        for tracker in &mut self.trackers {
            tracker.pending = None;
        }
        self.retiring.clear();
        self.join_checkpoint().await.map(|_| ())
    }
    async fn stop_trackers(&mut self, indices: &[usize]) {
        let mut exchanges: Vec<_> = indices
            .iter()
            .copied()
            .filter(|&index| self.trackers[index].registered && !self.trackers[index].disabled)
            .map(|index| {
                (
                    Some(index),
                    self.exchange(&self.trackers[index], Some(AnnounceEvent::Stopped)),
                )
            })
            .collect();
        exchanges.extend(
            self.retiring
                .drain(..)
                .map(|retiring| (None, retiring.exchange)),
        );
        if exchanges.is_empty() {
            return;
        }
        let _ = timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                exchanges.retain_mut(|(index, exchange)| match exchange.as_mut().poll(cx) {
                    std::task::Poll::Pending => true,
                    std::task::Poll::Ready(reply) => {
                        if let Some(index) = *index
                            && reply.is_ok_and(|reply| reply.error.is_none())
                        {
                            self.trackers[index].registered = false;
                        }
                        false
                    }
                });
                if exchanges.is_empty() {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            }),
        )
        .await;
    }
    pub(in crate::engine) async fn shutdown(&mut self) -> io::Result<()> {
        for tracker in &mut self.trackers {
            tracker.pending = None;
        }
        let checkpoint = self.join_checkpoint().await.map(|_| ());
        self.stop_trackers(&(0..self.trackers.len()).collect::<Vec<_>>())
            .await;
        checkpoint
    }
}

fn http_failure_reply(
    reply: Option<&http::AnnounceResponse<'_>>,
    error: io::Error,
    default_interval: Duration,
    disabled: bool,
) -> Reply {
    let retry_in = reply.and_then(http::AnnounceResponse::retry_in);
    let (retry_delay, retry_disabled) = match retry_in {
        Some(http::RetryIn::Never) => (Duration::ZERO, true),
        Some(http::RetryIn::Minutes(minutes)) => (
            Duration::from_secs(minutes.saturating_mul(60)).min(MAX_RETRY_IN),
            false,
        ),
        None => (Duration::ZERO, false),
    };
    // Malformed or oversized secondary `interval` values on failure replies are
    // ignored so they cannot discard a valid `failure reason` or `retry in`.
    let interval = match reply
        .and_then(http::AnnounceResponse::interval_secs)
        .and_then(|seconds| u32::try_from(seconds).ok())
    {
        Some(seconds) => Duration::from_secs(seconds.into())
            .max(MIN_INTERVAL)
            .max(retry_delay),
        None if retry_in.is_some() => retry_delay,
        None => default_interval,
    };
    Reply {
        interval,
        min_interval: Duration::ZERO,
        peers: Vec::new(),
        seeders: None,
        leechers: None,
        tracker_id: None,
        warning: reply
            .and_then(http::AnnounceResponse::warning_message)
            .map(|message| String::from_utf8_lossy(message).into_owned()),
        error: Some(error),
        disabled: disabled || retry_disabled,
    }
}

#[allow(clippy::too_many_arguments)]
async fn http_announce(
    url: Url,
    a: udp::Announce,
    local_port: u16,
    corrupt: u64,
    allow_local_network: bool,
    tracker_id: Option<&[u8]>,
    client: crate::engine::network::HttpClients,
    deadline: Instant,
) -> io::Result<Reply> {
    if !crate::engine::network::http_destination_allowed(&url, allow_local_network) {
        return Err(invalid());
    }
    let mut response = if a.port == local_port {
        http_send(&url, a, corrupt, tracker_id, client.shared()).await?
    } else {
        let families = http_candidate_families(&url, allow_local_network).await?;
        let mut last_error = None;
        let mut received = None;
        for ipv6 in families {
            let mut announce = a;
            if ipv6 {
                announce.port = local_port;
            }
            let family_client = client.for_family(ipv6)?;
            match http_send(&url, announce, corrupt, tracker_id, &family_client).await {
                Ok(response) => {
                    received = Some(response);
                    break;
                }
                Err(error) => last_error = Some(error),
            }
        }
        match received {
            Some(response) => response,
            None => return Err(last_error.unwrap_or_else(invalid)),
        }
    };
    let status = response.status();
    // A stalled error body must not hide the status, especially HTTP 410.
    let body = timeout_at(deadline, async {
        if response
            .content_length()
            .is_some_and(|n| n > BODY_CAP as u64)
        {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| io::Error::other(e.without_url()))?
        {
            if bytes.len() + chunk.len() > BODY_CAP {
                return Err(invalid());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    })
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))
    .and_then(|body| body);
    // Validate the entire reply before retaining a bounded prefix of contacts.
    let limits = bencode::Limits {
        max_input_len: BODY_CAP,
        max_string_len: BODY_CAP,
        max_output_len: BODY_CAP,
        max_nodes: BODY_CAP,
        max_depth: 16,
    };
    if status != reqwest::StatusCode::OK {
        let reply = body
            .as_ref()
            .ok()
            .and_then(|bytes| http::AnnounceResponse::parse(bytes, limits, BODY_CAP / 6).ok());
        let reason = reply.as_ref().and_then(|reply| reply.failure_reason());
        let error = reason.map_or_else(
            || io::Error::other(format!("tracker HTTP status {status}")),
            tracker_failure,
        );
        return Ok(http_failure_reply(
            reply.as_ref(),
            error,
            Duration::ZERO,
            status == reqwest::StatusCode::GONE,
        ));
    }
    let bytes = body?;
    let reply =
        http::AnnounceResponse::parse(&bytes, limits, BODY_CAP / 6).map_err(|_| invalid())?;
    if let Some(reason) = reply.failure_reason() {
        return Ok(http_failure_reply(
            Some(&reply),
            tracker_failure(reason),
            Duration::from_secs(1800),
            false,
        ));
    }
    let interval = Duration::from_secs(u64::from(
        u32::try_from(reply.interval_secs().unwrap_or(1800)).map_err(|_| invalid())?,
    ))
    .max(MIN_INTERVAL);
    let min_interval = Duration::from_secs(u64::from(
        u32::try_from(reply.min_interval_secs().unwrap_or(30)).map_err(|_| invalid())?,
    ));
    if !reply.peers_v4().remainder().is_empty() || !reply.peers_v6().remainder().is_empty() {
        return Err(invalid());
    }
    // The codec permits incomplete responses for inspection; an announcer must
    // require well-typed peer fields and validate every dictionary record too.
    let document = reply.document();
    match document.get(b"peers").map(|n| n.value()) {
        Some(Value::Bytes(_)) => {}
        Some(Value::List(entries))
            if reply.dictionary_peers().count() == entries.len()
                && reply.dictionary_peers().all(|p| p.socket_addr().is_some()) => {}
        None if document.get(b"peers6").is_some() || a.event == udp::EVENT_STOPPED => {}
        _ => return Err(invalid()),
    }
    if document
        .get(b"peers6")
        .is_some_and(|n| !matches!(n.value(), Value::Bytes(_)))
    {
        return Err(invalid());
    }
    let peers = reply
        .peers_v4()
        .iter()
        .map(SocketAddr::V4)
        .chain(reply.peers_v6().iter().map(SocketAddr::V6))
        .chain(reply.dictionary_peers().filter_map(|p| p.socket_addr()))
        .filter(|a| crate::engine::network::peer(*a, allow_local_network))
        .take(PEER_CAP)
        .collect();
    Ok(Reply {
        interval,
        min_interval,
        peers,
        seeders: reply.complete(),
        leechers: reply.incomplete(),
        tracker_id: reply.tracker_id().map(<[u8]>::to_vec),
        error: None,
        disabled: false,
        warning: reply
            .warning_message()
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned()),
    })
}
async fn http_candidate_families(url: &Url, allow_local_network: bool) -> io::Result<Vec<bool>> {
    match url.host() {
        Some(url::Host::Ipv4(_)) => Ok(vec![false]),
        Some(url::Host::Ipv6(ip)) => Ok(vec![ip.to_ipv4_mapped().is_none()]),
        Some(url::Host::Domain(host)) => {
            let port = url.port_or_known_default().ok_or_else(invalid)?;
            let addresses = timeout(
                crate::engine::profile::DNS_TIMEOUT,
                tokio::net::lookup_host((host, port)),
            )
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
            let mut families = Vec::with_capacity(2);
            for address in addresses {
                if !crate::engine::network::source(address, allow_local_network) {
                    continue;
                }
                let ipv6 = address.ip().to_canonical().is_ipv6();
                if !families.contains(&ipv6) {
                    families.push(ipv6);
                    if families.len() == 2 {
                        break;
                    }
                }
            }
            if families.is_empty() {
                return Err(invalid());
            }
            Ok(families)
        }
        None => Err(invalid()),
    }
}
async fn http_send(
    base_url: &Url,
    a: udp::Announce,
    corrupt: u64,
    tracker_id: Option<&[u8]>,
    client: &reqwest::Client,
) -> io::Result<reqwest::Response> {
    let mut url = base_url.clone();
    if let Some(url::Host::Ipv6(ip)) = url.host()
        && let Some(v4) = ip.to_ipv4_mapped()
    {
        url.set_ip_host(std::net::IpAddr::V4(v4))
            .map_err(|_| invalid())?;
    }
    let request = http::AnnounceRequest {
        info_hash: a.info_hash,
        peer_id: a.peer_id,
        port: a.port,
        uploaded: a.uploaded,
        downloaded: a.downloaded,
        corrupt,
        support_crypto: true,
        left: a.left,
        event: match a.event {
            udp::EVENT_STARTED => Some(http::AnnounceEvent::Started),
            udp::EVENT_COMPLETED => Some(http::AnnounceEvent::Completed),
            udp::EVENT_STOPPED => Some(http::AnnounceEvent::Stopped),
            udp::EVENT_PAUSED => Some(http::AnnounceEvent::Paused),
            _ => None,
        },
        numwant: Some(a.num_want as u32),
        key: Some(a.key),
        tracker_id,
    };
    let query = request
        .encode_query(url.query(), 16 * 1024)
        .map_err(|_| invalid())?;
    url.set_query(Some(&query));
    client
        .get(url)
        .send()
        .await
        .map_err(|e| io::Error::other(e.without_url()))
}
async fn udp_announce(
    url: Url,
    a: udp::Announce,
    allow_local_network: bool,
    transport: crate::engine::session::udp::Transport,
    deadline: Instant,
) -> io::Result<Reply> {
    let data = &url[url::Position::BeforePath..url::Position::AfterQuery];
    let extensions = udp::url_data(data.as_bytes(), CODEC).map_err(|_| invalid())?;
    let host = url.host_str().ok_or_else(invalid)?.trim_matches(['[', ']']);
    let addresses = timeout(
        crate::engine::profile::DNS_TIMEOUT,
        tokio::net::lookup_host((host, url.port().ok_or_else(invalid)?)),
    )
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    let mut endpoints = Vec::with_capacity(2);
    let mut seen_family = [false; 2];
    let mut rejected_family = false;
    for address in addresses {
        if !crate::engine::network::source(address, allow_local_network) {
            continue;
        }
        let canonical = SocketAddr::new(address.ip().to_canonical(), address.port());
        let family = usize::from(canonical.is_ipv6());
        if transport.families[family] {
            if !seen_family[family] {
                seen_family[family] = true;
                endpoints.push(canonical);
                if seen_family == transport.families {
                    break;
                }
            }
        } else {
            rejected_family = true;
        }
    }
    if endpoints.is_empty() {
        return Err(if rejected_family {
            io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "tracker address family does not match session UDP socket",
            )
        } else {
            invalid()
        });
    }
    let (endpoint, family, connection_id) = udp_connect(&transport, &endpoints).await?;
    let primary = udp_send_announce(
        &transport,
        endpoint,
        family,
        connection_id,
        a,
        &extensions,
        allow_local_network,
    );
    let Some(other) = endpoints.iter().copied().find(|&e| e != endpoint) else {
        return primary.await.map_err(|(_, error)| error);
    };
    tokio::pin!(primary);
    let stagger = (deadline.saturating_duration_since(Instant::now()) / 2)
        .clamp(Duration::from_secs(1), Duration::from_secs(2));
    let primary_error = tokio::select! {
        result = &mut primary => match result {
            Ok(reply) => return Ok(reply),
            Err((false, error)) => return Err(error),
            Err((true, error)) => Some(error),
        },
        () = tokio::time::sleep(stagger) => None,
    };
    let fallback = async {
        let (other_ep, other_family, other_id) = udp_connect_one(&transport, other).await?;
        udp_send_announce(
            &transport,
            other_ep,
            other_family,
            other_id,
            a,
            &extensions,
            allow_local_network,
        )
        .await
        .map_err(|(_, error)| error)
    };
    if let Some(primary_error) = primary_error {
        return fallback.await.or(Err(primary_error));
    }
    tokio::pin!(fallback);
    tokio::select! {
        result = &mut primary => match result {
            Ok(reply) => Ok(reply),
            Err((false, error)) => Err(error),
            Err((true, primary_error)) => fallback.await.or(Err(primary_error)),
        },
        result = &mut fallback => match result {
            Ok(reply) => Ok(reply),
            Err(_) => primary.await.map_err(|(_, error)| error),
        },
    }
}
async fn udp_send_announce(
    transport: &crate::engine::session::udp::Transport,
    endpoint: SocketAddr,
    family: udp::Family,
    connection_id: u64,
    mut announce: udp::Announce,
    extensions: &[u8],
    allow_local_network: bool,
) -> Result<Reply, (bool, io::Error)> {
    if family == udp::Family::V6 {
        announce.port = transport.address.port();
    }
    let request = udp::Request {
        connection_id,
        transaction_id: 0,
        kind: udp::RequestKind::Announce {
            announce,
            extensions,
        },
    };
    let bytes = udp_exchange(transport, endpoint, request)
        .await
        .map_err(|error| (true, error))?;
    match udp::Response::decode(&bytes, family, CODEC)
        .map_err(|_| (true, invalid()))?
        .kind
    {
        udp::ResponseKind::Announce {
            interval,
            seeders,
            leechers,
            peers,
        } => {
            let peers: Vec<_> = match peers {
                udp::Peers::V4(p) if p.remainder().is_empty() => {
                    p.iter().map(SocketAddr::V4).collect()
                }
                udp::Peers::V6(p) if p.remainder().is_empty() => {
                    p.iter().map(SocketAddr::V6).collect()
                }
                _ => return Err((true, invalid())),
            };
            Ok(Reply {
                interval: Duration::from_secs((interval as i32).max(300) as u64),
                min_interval: Duration::from_secs(60),
                peers: peers
                    .into_iter()
                    .filter(|a| crate::engine::network::peer(*a, allow_local_network))
                    .take(PEER_CAP)
                    .collect(),
                seeders: Some(seeders as u64),
                leechers: Some(leechers as u64),
                tracker_id: None,
                warning: None,
                error: None,
                disabled: false,
            })
        }
        udp::ResponseKind::Error(message) => Err((false, tracker_failure(message))),
        _ => Err((true, invalid())),
    }
}
const UDP_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10);
const UDP_CONNECT_FALLBACK_DELAY: Duration = Duration::from_millis(300);
async fn udp_connect(
    transport: &crate::engine::session::udp::Transport,
    endpoints: &[SocketAddr],
) -> io::Result<(SocketAddr, udp::Family, u64)> {
    debug_assert!(!endpoints.is_empty() && endpoints.len() <= 2);
    if endpoints.len() == 1 {
        return udp_connect_one(transport, endpoints[0]).await;
    }
    let first = udp_connect_one(transport, endpoints[0]);
    tokio::pin!(first);
    let first_error = tokio::select! {
        result = &mut first => match result {
            Ok(connected) => return Ok(connected),
            Err(error) => Some(error),
        },
        () = tokio::time::sleep(UDP_CONNECT_FALLBACK_DELAY) => None,
    };
    if first_error.is_some() {
        return udp_connect_one(transport, endpoints[1]).await;
    }
    let second = udp_connect_one(transport, endpoints[1]);
    tokio::pin!(second);
    tokio::select! {
        result = &mut first => match result {
            Ok(connected) => Ok(connected),
            Err(_) => second.await,
        },
        result = &mut second => match result {
            Ok(connected) => Ok(connected),
            Err(_) => first.await,
        },
    }
}
async fn udp_connect_one(
    transport: &crate::engine::session::udp::Transport,
    endpoint: SocketAddr,
) -> io::Result<(SocketAddr, udp::Family, u64)> {
    let connect = udp::Request {
        connection_id: udp::PROTOCOL_ID,
        transaction_id: 0,
        kind: udp::RequestKind::Connect { extensions: &[] },
    };
    let bytes = udp_exchange(transport, endpoint, connect).await?;
    let family = if endpoint.is_ipv4() {
        udp::Family::V4
    } else {
        udp::Family::V6
    };
    match udp::Response::decode(&bytes, family, CODEC)
        .map_err(|_| invalid())?
        .kind
    {
        udp::ResponseKind::Connect { connection_id, .. } => Ok((endpoint, family, connection_id)),
        udp::ResponseKind::Error(message) => Err(tracker_failure(message)),
        _ => Err(invalid()),
    }
}
async fn udp_exchange(
    transport: &crate::engine::session::udp::Transport,
    endpoint: SocketAddr,
    mut request: udp::Request<'_>,
) -> io::Result<Vec<u8>> {
    let (id, _registration, mut reply) = transport.register(endpoint)?;
    request.transaction_id = id;
    let packet = request.encode(CODEC).map_err(|_| invalid())?;
    let destination = match endpoint {
        SocketAddr::V4(v4) if transport.socket.local_addr()?.is_ipv6() => {
            SocketAddr::new(v4.ip().to_ipv6_mapped().into(), v4.port())
        }
        _ => endpoint,
    };
    transport.socket.send_to(&packet, destination).await?;
    timeout(UDP_EXCHANGE_TIMEOUT, &mut reply)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
        .map_err(io::Error::other)
}
