//! Iterative BEP 5 lookups: alpha=3, eight live results, bounded fallback candidates.
//! Futures are polled in the torrent owner; cancellation spawns/abandons no tasks.
use super::{
    Contact, Handle, NodeId, Query, RemoteError, Reply,
    routing::{self, K},
};
use crate::engine::session::dht::DhtPutReport;
use crate::protocol::dht::{
    OwnedPutMutable, OwnedReplyItem,
    mutable::{self, MutableItem},
};
use std::{
    collections::{HashMap, HashSet},
    future::{Future, poll_fn},
    io,
    net::SocketAddr,
    pin::Pin,
    task::Poll,
    time::Duration,
};
use tokio::time::Instant;

const ALPHA: usize = 3;
const HEDGE_AFTER: Duration = Duration::from_millis(1500);
const MAX_ACTIVE: usize = ALPHA * 2;
const REANNOUNCE: Duration = Duration::from_secs(15 * 60);
const RETRY: Duration = Duration::from_secs(30);
#[derive(Debug)]
pub(in crate::engine) struct Lookup {
    pub(in crate::engine) peers: Vec<SocketAddr>,
    pub(in crate::engine) queried: usize,
    pub(in crate::engine) announced: usize,
}
struct Candidate<T> {
    node: Contact,
    verified: bool,
    token: Option<Vec<u8>>,
    state: T,
}
struct WriteCandidate<T> {
    node: Contact,
    token: Vec<u8>,
    state: T,
}
struct Traversal<T> {
    handle: Handle,
    ipv6: bool,
    target: NodeId,
    require_token: bool,
    closest: Vec<Candidate<T>>,
    asked: HashSet<SocketAddr>,
    responded_nodes: HashMap<SocketAddr, NodeId>,
    active: Requests,
    responded: usize,
}
impl<T: Default> Traversal<T> {
    fn new(
        handle: Handle,
        ipv6: bool,
        target: NodeId,
        seeds: Vec<Contact>,
        require_token: bool,
    ) -> Self {
        let closest = seeds
            .into_iter()
            .filter(|node| node.address != handle.address)
            .take(handle.lookup_queries)
            .map(|node| Candidate {
                node,
                verified: true,
                token: None,
                state: T::default(),
            })
            .collect();
        Self {
            handle,
            ipv6,
            target,
            require_token,
            closest,
            asked: HashSet::new(),
            responded_nodes: HashMap::new(),
            active: Requests::default(),
            responded: 0,
        }
    }
    fn is_empty(&self) -> bool {
        self.closest.is_empty()
    }
    fn is_self(&self, address: SocketAddr, id: NodeId) -> bool {
        id == self.handle.id(self.ipv6) || address == self.handle.address
    }
    fn fill(&mut self, mut make_query: impl FnMut() -> Query) {
        // Announcing and putting need K compliant token issuers, not merely K replies.
        // Failed referrals never erase fallbacks.
        let mut live: Vec<_> = self.responded_nodes.values().copied().collect();
        live.sort_unstable_by_key(|id| routing::distance(*id, self.target));
        let cutoff = live
            .get(K - 1)
            .map(|id| routing::distance(*id, self.target));
        let own_id = self.handle.id(self.ipv6);
        while self.active.can_start() && self.asked.len() < self.handle.lookup_queries {
            let Some(node) = self.closest.iter().map(|c| c.node).find(|n| {
                !self.asked.contains(&n.address)
                    && n.id != own_id
                    && n.address != self.handle.address
                    && cutoff.is_none_or(|cutoff| routing::distance(n.id, self.target) < cutoff)
            }) else {
                break;
            };
            self.asked.insert(node.address);
            self.active
                .push(self.handle.clone(), node.address, make_query());
        }
    }
    fn failed(&mut self, address: SocketAddr) {
        self.closest.retain(|c| c.node.address != address);
    }
    fn record_reply(
        &mut self,
        address: SocketAddr,
        reply_id: NodeId,
        token: Option<Vec<u8>>,
        nodes: Vec<Contact>,
        admit: bool,
        state: T,
    ) {
        if self.is_self(address, reply_id) {
            self.closest.retain(|c| c.node.address != address);
            return;
        }
        self.responded += 1;
        self.closest.retain(|c| c.node.address != address);
        if admit {
            let valid_id = reply_id.valid_for(address.ip());
            if valid_id && (!self.require_token || token.is_some()) {
                self.responded_nodes.insert(address, reply_id);
            }
            self.closest.push(Candidate {
                node: Contact {
                    id: reply_id,
                    address,
                },
                verified: true,
                token: token.filter(|_| valid_id),
                state,
            });
        }
        let own_id = self.handle.id(self.ipv6);
        for contact in nodes {
            if contact.address.is_ipv6() == self.ipv6
                && contact.id != own_id
                && contact.address != self.handle.address
                && !self
                    .closest
                    .iter()
                    .any(|c| c.node.id == contact.id || c.node.address == contact.address)
            {
                self.closest.push(Candidate {
                    node: contact,
                    verified: false,
                    token: None,
                    state: T::default(),
                });
            }
        }
        self.closest
            .sort_unstable_by_key(|c| routing::distance(c.node.id, self.target));
        // Bound referrals independently of the K-node result set.
        // Never evict verified fallbacks or queried/in-flight entries.
        let mut unasked = 0;
        let asked = &self.asked;
        let limit = self.handle.lookup_queries;
        self.closest.retain(|c| {
            if c.verified || asked.contains(&c.node.address) {
                return true;
            }
            unasked += 1;
            unasked <= limit
        });
    }
    fn into_write_candidates(self) -> Vec<WriteCandidate<T>> {
        self.closest
            .into_iter()
            .filter_map(|c| {
                Some(WriteCandidate {
                    node: c.node,
                    token: c.token?,
                    state: c.state,
                })
            })
            .take(K)
            .collect()
    }
}
struct FamilyMutable {
    best: Option<MutableItem>,
    highest_conflict: Option<MutableItem>,
    queried: usize,
    candidates: Vec<WriteCandidate<Option<MutableItem>>>,
}
pub(in crate::engine) struct MutableLookup {
    pub(in crate::engine) item: Option<MutableItem>,
    highest_conflict: Option<MutableItem>,
    pub(in crate::engine) queried: usize,
    candidates: [Vec<WriteCandidate<Option<MutableItem>>>; 2],
}
enum MutableReply {
    Empty,
    Verified(MutableItem),
    Unchanged,
    Invalid,
}
fn join_task<T>(result: Result<T, tokio::task::JoinError>) -> io::Result<T> {
    match result {
        Ok(value) => Ok(value),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(io::Error::other(error)),
    }
}
fn remote_error_code(error: &io::Error) -> Option<i64> {
    error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<RemoteError>())
        .map(|remote| remote.0)
}
fn pick_higher(a: Option<MutableItem>, b: Option<MutableItem>) -> Option<MutableItem> {
    match (a, b) {
        (Some(a), Some(b)) => {
            if b.seq() > a.seq() {
                Some(b)
            } else {
                Some(a)
            }
        }
        (a, b) => a.or(b),
    }
}
fn is_verified_conflict(observed: &MutableItem, target: &MutableItem) -> bool {
    observed.seq() > target.seq()
        || (observed.seq() == target.seq()
            && (observed.value() != target.value() || observed.signature() != target.signature()))
}
type Request = Pin<Box<dyn Future<Output = (SocketAddr, io::Result<Reply>)> + Send>>;

/// Slow requests stay alive for late replies, but stop occupying an alpha slot.
/// The separate hard cap bounds speculative work and global pending pressure.
#[derive(Default)]
pub(super) struct Requests {
    active: Vec<(Request, Instant)>,
}
impl Requests {
    pub(in crate::engine) fn can_start(&self) -> bool {
        let now = Instant::now();
        self.active.len() < MAX_ACTIVE
            && self
                .active
                .iter()
                .filter(|(_, started)| now.duration_since(*started) < HEDGE_AFTER)
                .count()
                < ALPHA
    }
    pub(in crate::engine) fn is_empty(&self) -> bool {
        self.active.is_empty()
    }
    pub(in crate::engine) fn push(&mut self, handle: Handle, address: SocketAddr, query: Query) {
        self.active.push((
            Box::pin(async move { (address, handle.request_wait(address, query).await) }),
            Instant::now(),
        ));
    }
    pub(in crate::engine) async fn next(&mut self) -> Option<(SocketAddr, io::Result<Reply>)> {
        let now = Instant::now();
        let hedge = if self.active.len() < MAX_ACTIVE {
            self.active
                .iter()
                .map(|(_, started)| *started + HEDGE_AFTER)
                .filter(|due| *due > now)
                .min()
        } else {
            None
        };
        tokio::select! {
            result = poll_fn(|cx| {
                for (index, (future, _)) in self.active.iter_mut().enumerate() {
                    if let Poll::Ready(result) = future.as_mut().poll(cx) {
                        return Poll::Ready((index, result));
                    }
                }
                Poll::Pending
            }) => {
                let (index, result) = result;
                drop(self.active.swap_remove(index));
                Some(result)
            }
            _ = async {
                match hedge {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            } => None,
        }
    }
}
impl Handle {
    pub(in crate::engine) async fn metadata_peers(
        &self,
        hash: [u8; 20],
        peers: tokio::sync::mpsc::Sender<SocketAddr>,
    ) -> io::Result<Lookup> {
        self.lookup(hash, None, Some(peers)).await
    }
    async fn lookup(
        &self,
        hash: [u8; 20],
        port: Option<tokio::sync::watch::Receiver<u16>>,
        peer_stream: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    ) -> io::Result<Lookup> {
        let needed = self.families.iter().filter(|&&enabled| enabled).count() as u32;
        let _permit =
            tokio::time::timeout(Duration::from_secs(10), self.lookups.acquire_many(needed))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "DHT lookup limit"))?
                .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "DHT closed"))?;
        let run = |ipv6| {
            let handle = self.clone();
            let port = port.clone();
            let peers = peer_stream.clone();
            async move {
                if !handle.families[usize::from(ipv6)] {
                    return Ok(Lookup {
                        peers: Vec::new(),
                        queried: 0,
                        announced: 0,
                    });
                }
                handle.lookup_family(ipv6, hash, port, peers).await
            }
        };
        let (v4, v6) = tokio::join!(run(false), run(true));
        match (v4, v6) {
            (Ok(mut a), Ok(b)) => {
                let mut peers = Vec::new();
                for index in 0..a.peers.len().max(b.peers.len()) {
                    for family in [&a.peers, &b.peers] {
                        if let Some(&peer) = family.get(index)
                            && peers.len() < self.max_peers
                            && !peers.contains(&peer)
                        {
                            peers.push(peer);
                        }
                    }
                }
                a.peers = peers;
                a.queried += b.queried;
                a.announced += b.announced;
                Ok(a)
            }
            (Ok(found), Err(_)) | (Err(_), Ok(found))
                if found.queried > 0 || !found.peers.is_empty() =>
            {
                Ok(found)
            }
            (Err(error), _) | (_, Err(error)) => Err(error),
        }
    }
    async fn lookup_family(
        &self,
        ipv6: bool,
        hash: [u8; 20],
        port: Option<tokio::sync::watch::Receiver<u16>>,
        peer_stream: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    ) -> io::Result<Lookup> {
        let target = NodeId(hash);
        let seeds = self.closest(ipv6, target).await?;
        let mut traversal = Traversal::<()>::new(self.clone(), ipv6, target, seeds, port.is_some());
        let mut peers: Vec<_> = self
            .local_peers(ipv6, hash)
            .await?
            .into_iter()
            .filter(|p| port.is_none() || *p != self.address)
            .take(self.max_peers)
            .collect();
        if let Some(stream) = &peer_stream {
            for &peer in &peers {
                let _ = stream.try_send(peer);
            }
        }
        if traversal.is_empty() {
            if !peers.is_empty() {
                return Ok(Lookup {
                    peers,
                    queried: 0,
                    announced: 0,
                });
            }
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "no verified DHT routing contacts",
            ));
        }
        loop {
            traversal.fill(|| Query::GetPeers(hash));
            if traversal.active.is_empty() {
                break;
            }
            let Some((address, result)) = traversal.active.next().await else {
                continue;
            };
            match result {
                Ok(reply) => {
                    if !traversal.is_self(address, reply.id) {
                        for peer in reply.peers {
                            if (port.is_none() || peer != self.address)
                                && peers.len() < self.max_peers
                                && !peers.contains(&peer)
                            {
                                peers.push(peer);
                                if let Some(stream) = &peer_stream {
                                    let _ = stream.try_send(peer);
                                }
                            }
                        }
                    }
                    traversal.record_reply(address, reply.id, reply.token, reply.nodes, true, ());
                }
                Err(_) => traversal.failed(address),
            }
        }
        if traversal.responded == 0 && peers.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "DHT lookup found no responsive nodes",
            ));
        }
        let queried = traversal.asked.len();
        let mut announced = 0;
        if let Some(port) = port.as_ref().map(|p| {
            if ipv6 {
                self.address.port()
            } else {
                *p.borrow()
            }
        }) {
            let mut announces = tokio::task::JoinSet::new();
            for candidate in traversal.into_write_candidates() {
                let handle = self.clone();
                let addr = candidate.node.address;
                let token = candidate.token;
                announces.spawn(async move {
                    handle
                        .request_wait(addr, Query::AnnouncePeer { hash, port, token })
                        .await
                        .is_ok()
                });
            }
            while let Some(joined) = announces.join_next().await {
                if join_task(joined)? {
                    announced += 1;
                }
            }
        }
        Ok(Lookup {
            peers,
            queried,
            announced,
        })
    }
    async fn wait_ready(&self, target: NodeId) -> io::Result<()> {
        let mut contact_epoch = self.contact_epoch.clone();
        let mut bootstrapped = self.bootstrapped.clone();
        contact_epoch.borrow_and_update();
        bootstrapped.borrow_and_update();
        let bootstrap_done =
            |b: &[bool; 2]| (!self.families[0] || b[0]) && (!self.families[1] || b[1]);
        if bootstrap_done(&bootstrapped.borrow()) {
            return Ok(());
        }
        for (family, &enabled) in self.families.iter().enumerate() {
            if enabled && !self.closest(family == 1, target).await?.is_empty() {
                return Ok(());
            }
        }
        loop {
            tokio::select! {
                changed = contact_epoch.changed() => {
                    changed.map_err(|_| super::stopped())?;
                    return Ok(());
                }
                changed = bootstrapped.changed() => {
                    changed.map_err(|_| super::stopped())?;
                    if bootstrap_done(&bootstrapped.borrow()) {
                        return Ok(());
                    }
                }
            }
        }
    }
    pub(in crate::engine) async fn get_mutable(
        &self,
        public_key: [u8; mutable::PUBLIC_KEY_LEN],
        salt: &[u8],
        min_seq: Option<i64>,
    ) -> io::Result<MutableLookup> {
        let target = mutable::mutable_target(&public_key, salt);
        self.wait_ready(target).await?;
        let needed = self.families.iter().filter(|&&enabled| enabled).count() as u32;
        let _permit =
            tokio::time::timeout(Duration::from_secs(10), self.lookups.acquire_many(needed))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "DHT lookup limit"))?
                .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "DHT closed"))?;
        self.traverse_mutable(public_key, salt, min_seq, false, None)
            .await
    }
    pub(in crate::engine) async fn put_mutable(
        &self,
        item: &MutableItem,
        cas: Option<i64>,
    ) -> io::Result<DhtPutReport> {
        self.wait_ready(item.target()).await?;
        let needed = self.families.iter().filter(|&&enabled| enabled).count() as u32;
        let _permit =
            tokio::time::timeout(Duration::from_secs(10), self.lookups.acquire_many(needed))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "DHT lookup limit"))?
                .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "DHT closed"))?;
        let lookup = self
            .traverse_mutable(*item.public_key(), item.salt(), None, true, Some(item))
            .await?;
        if lookup.queried == 0 {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "no verified DHT routing contacts",
            ));
        }
        if let Some(conflict) = lookup.highest_conflict {
            return Ok(DhtPutReport {
                queried: lookup.queried,
                stored: 0,
                cas_conflicts: 0,
                seq_conflicts: 0,
                verified_conflict: Some(conflict),
            });
        }
        let [v4, v6] = lookup.candidates;
        let mut puts = tokio::task::JoinSet::new();
        for candidate in v4.into_iter().chain(v6) {
            let node_cas = match (&candidate.state, cas) {
                (None, _) => None,
                (Some(obs), _)
                    if obs.seq() == item.seq()
                        && obs.value() == item.value()
                        && obs.signature() == item.signature() =>
                {
                    None
                }
                (Some(_), cas) => cas,
            };
            let handle = self.clone();
            let addr = candidate.node.address;
            let query = Query::Put {
                value: item.value().to_vec(),
                mutable: Some(OwnedPutMutable {
                    key: *item.public_key(),
                    sig: *item.signature(),
                    seq: item.seq(),
                    salt: item.salt().to_vec(),
                    cas: node_cas,
                }),
                token: candidate.token,
            };
            puts.spawn(async move { handle.request_wait(addr, query).await });
        }
        let mut stored = 0;
        let mut cas_conflicts = 0;
        let mut seq_conflicts = 0;
        while let Some(joined) = puts.join_next().await {
            match join_task(joined)? {
                Ok(_) => stored += 1,
                Err(error) => match remote_error_code(&error) {
                    Some(mutable::ERR_CAS_MISMATCH) => cas_conflicts += 1,
                    Some(mutable::ERR_SEQ_TOO_LOW) => seq_conflicts += 1,
                    _ => {}
                },
            }
        }
        if stored > 0 {
            self.cache_mutable_item(item.clone()).await?;
        }
        Ok(DhtPutReport {
            queried: lookup.queried,
            stored,
            cas_conflicts,
            seq_conflicts,
            verified_conflict: None,
        })
    }
    async fn traverse_mutable(
        &self,
        public_key: [u8; mutable::PUBLIC_KEY_LEN],
        salt: &[u8],
        min_seq: Option<i64>,
        require_token: bool,
        conflict_against: Option<&MutableItem>,
    ) -> io::Result<MutableLookup> {
        let local = self.local_mutable_item(public_key, salt).await?;
        let run = |ipv6| {
            let handle = self.clone();
            let salt = salt.to_vec();
            let conflict_against = conflict_against.cloned();
            async move {
                if !handle.families[usize::from(ipv6)] {
                    return Ok(FamilyMutable {
                        best: None,
                        highest_conflict: None,
                        queried: 0,
                        candidates: Vec::new(),
                    });
                }
                handle
                    .get_mutable_family(
                        ipv6,
                        public_key,
                        &salt,
                        min_seq,
                        require_token,
                        conflict_against.as_ref(),
                    )
                    .await
            }
        };
        let (v4, v6) = tokio::join!(run(false), run(true));
        let (mut best, mut highest_conflict, queried, candidates) = match (v4, v6) {
            (Ok(a), Ok(b)) => (
                pick_higher(a.best, b.best),
                pick_higher(a.highest_conflict, b.highest_conflict),
                a.queried + b.queried,
                [a.candidates, b.candidates],
            ),
            (Ok(found), Err(_)) if found.queried > 0 => (
                found.best,
                found.highest_conflict,
                found.queried,
                [found.candidates, Vec::new()],
            ),
            (Err(_), Ok(found)) if found.queried > 0 => (
                found.best,
                found.highest_conflict,
                found.queried,
                [Vec::new(), found.candidates],
            ),
            (Err(error), _) | (_, Err(error)) => {
                if !require_token
                    && let Some(local_item) =
                        local.filter(|item| min_seq.is_none_or(|min| item.seq() > min))
                {
                    return Ok(MutableLookup {
                        item: Some(local_item),
                        highest_conflict: None,
                        queried: 0,
                        candidates: [Vec::new(), Vec::new()],
                    });
                }
                return Err(error);
            }
        };
        if let Some(local_item) = local {
            if min_seq.is_none_or(|min| local_item.seq() > min) {
                best = pick_higher(best, Some(local_item.clone()));
            }
            if let Some(target_item) = conflict_against
                && is_verified_conflict(&local_item, target_item)
            {
                highest_conflict = pick_higher(highest_conflict, Some(local_item));
            }
        }
        Ok(MutableLookup {
            item: best,
            highest_conflict,
            queried,
            candidates,
        })
    }
    async fn get_mutable_family(
        &self,
        ipv6: bool,
        public_key: [u8; mutable::PUBLIC_KEY_LEN],
        salt: &[u8],
        min_seq: Option<i64>,
        require_token: bool,
        conflict_against: Option<&MutableItem>,
    ) -> io::Result<FamilyMutable> {
        let target = mutable::mutable_target(&public_key, salt);
        let seeds = self.closest(ipv6, target).await?;
        let mut traversal =
            Traversal::<Option<MutableItem>>::new(self.clone(), ipv6, target, seeds, require_token);
        if traversal.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "no verified DHT routing contacts",
            ));
        }
        let mut best: Option<MutableItem> = None;
        let mut highest_conflict: Option<MutableItem> = None;
        loop {
            traversal.fill(|| Query::Get {
                target,
                seq: min_seq,
            });
            if traversal.active.is_empty() {
                break;
            }
            let Some((address, result)) = traversal.active.next().await else {
                continue;
            };
            match result {
                Ok(reply) => {
                    if traversal.is_self(address, reply.id) {
                        traversal.failed(address);
                        continue;
                    }
                    // Distinguish genuinely empty replicas from invalid or unsolicited item replies
                    // so misbehaving nodes are excluded from write candidates and cutoff tracking.
                    let classified = match reply.item {
                        None => MutableReply::Empty,
                        Some(OwnedReplyItem::Mutable {
                            key,
                            signature,
                            seq,
                            value,
                        }) if key == public_key => {
                            match MutableItem::verify_and_new(
                                key,
                                salt.to_vec(),
                                seq,
                                value,
                                signature,
                            ) {
                                Ok(verified) => MutableReply::Verified(verified),
                                Err(_) => MutableReply::Invalid,
                            }
                        }
                        Some(OwnedReplyItem::SequenceOnly { seq })
                            if min_seq.is_some_and(|min| seq <= min) =>
                        {
                            MutableReply::Unchanged
                        }
                        Some(_) => MutableReply::Invalid,
                    };
                    let (admit, observed) = match classified {
                        MutableReply::Empty | MutableReply::Unchanged => (true, None),
                        MutableReply::Verified(verified) => {
                            if min_seq.is_none_or(|min| verified.seq() > min) {
                                best = pick_higher(best, Some(verified.clone()));
                            }
                            if let Some(target_item) = conflict_against
                                && is_verified_conflict(&verified, target_item)
                            {
                                highest_conflict =
                                    pick_higher(highest_conflict, Some(verified.clone()));
                            }
                            (true, Some(verified))
                        }
                        MutableReply::Invalid => (false, None),
                    };
                    traversal.record_reply(
                        address,
                        reply.id,
                        reply.token,
                        reply.nodes,
                        admit,
                        observed,
                    );
                }
                Err(_) => traversal.failed(address),
            }
        }
        if traversal.responded == 0 {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "DHT lookup found no responsive nodes",
            ));
        }
        let queried = traversal.asked.len();
        Ok(FamilyMutable {
            best,
            highest_conflict,
            queried,
            candidates: traversal.into_write_candidates(),
        })
    }
}
pub(in crate::engine) enum DiscoveryEvent {
    Peers(Vec<SocketAddr>),
    Finished(Lookup),
}
pub(in crate::engine) struct Discovery {
    handle: Handle,
    pub(in crate::engine) hash: [u8; 20],
    port: tokio::sync::watch::Receiver<u16>,
    contact_epoch: tokio::sync::watch::Receiver<u64>,
    awaiting_contact: bool,
    due: Instant,
    pending: Option<Pin<Box<dyn Future<Output = io::Result<Lookup>> + Send>>>,
    peers: Option<tokio::sync::mpsc::Receiver<SocketAddr>>,
    last_lookup: Option<Instant>,
    last_queried: usize,
    last_announced: usize,
    last_peers: usize,
    last_error: Option<String>,
}
impl Discovery {
    pub(in crate::engine) fn new(
        handle: Handle,
        hash: [u8; 20],
        port: tokio::sync::watch::Receiver<u16>,
    ) -> Self {
        let contact_epoch = handle.contact_epoch.clone();
        Self {
            handle,
            hash,
            peers: None,
            port,
            contact_epoch,
            awaiting_contact: false,
            due: Instant::now(),
            pending: None,
            last_lookup: None,
            last_queried: 0,
            last_announced: 0,
            last_peers: 0,
            last_error: None,
        }
    }
    pub(in crate::engine) fn snapshot(&self) -> crate::engine::torrent::telemetry::DhtStatus {
        let identities = *self.handle.identities.borrow();
        crate::engine::torrent::telemetry::DhtStatus {
            swarm: self.hash,
            node_ids: std::array::from_fn(|family| {
                self.handle.families[family].then_some(identities[family].0)
            }),
            external_addresses: identities.map(|(_, address)| address),
            lookup_pending: self.pending.is_some(),
            next_lookup_ms: self
                .due
                .saturating_duration_since(Instant::now())
                .as_millis()
                .min(u64::MAX as u128) as u64,
            last_lookup_ago_ms: self
                .last_lookup
                .map(|t| t.elapsed().as_millis().min(u64::MAX as u128) as u64),
            queried: self.last_queried,
            announced: self.last_announced,
            peers_returned: self.last_peers,
            error: self.last_error.clone(),
        }
    }
    async fn start(&mut self) {
        if self.pending.is_none() {
            if self.awaiting_contact {
                tokio::select! {
                    biased;
                    result = self.contact_epoch.changed() => {
                        if result.is_err() {
                            tokio::time::sleep_until(self.due).await;
                        }
                    }
                    _ = tokio::time::sleep_until(self.due) => {}
                }
                self.awaiting_contact = false;
            } else {
                tokio::time::sleep_until(self.due).await;
            }
            self.contact_epoch.borrow_and_update();
            let (sender, peers) = tokio::sync::mpsc::channel(self.handle.max_peers.max(1));
            self.peers = Some(peers);
            let (handle, hash, port) = (self.handle.clone(), self.hash, self.port.clone());
            self.pending = Some(Box::pin(async move {
                handle.lookup(hash, Some(port), Some(sender)).await
            }));
        }
    }
    pub(in crate::engine) async fn next_event(&mut self) -> io::Result<DiscoveryEvent> {
        self.start().await;
        tokio::select! {
            biased;
            Some(peer) = async {
                match &mut self.peers {
                    Some(peers) => peers.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let mut batch = vec![peer];
                if let Some(peers) = &mut self.peers {
                    while let Ok(peer) = peers.try_recv() {
                        batch.push(peer);
                    }
                }
                Ok(DiscoveryEvent::Peers(batch))
            },
            result = self.pending.as_mut().expect("lookup present") => {
                self.finish(&result);
                result.map(DiscoveryEvent::Finished)
            }
        }
    }
    fn finish(&mut self, result: &io::Result<Lookup>) {
        self.pending = None;
        self.peers = None;
        self.last_lookup = Some(Instant::now());
        self.last_error = result.as_ref().err().map(|e| format!("{:?}", e.kind()));
        self.awaiting_contact = result
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::NotConnected);
        (self.last_queried, self.last_announced, self.last_peers) = result
            .as_ref()
            .map(|r| (r.queried, r.announced, r.peers.len()))
            .unwrap_or_default();
        self.due = Instant::now()
            + if result.as_ref().is_ok_and(|r| r.announced > 0) {
                REANNOUNCE
            } else {
                RETRY
            };
    }
}
