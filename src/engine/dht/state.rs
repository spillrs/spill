//! Bounded BEP 5 peer storage, BEP 44 item storage, rotating tokens and datagram admission.
use super::Limits;
use crate::protocol::dht::{
    NodeId,
    mutable::{self, MutableItem},
};
use sha1::{Digest, Sha1};
use std::{
    collections::HashMap,
    io,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use tokio::time::Instant;

const ROTATE: Duration = Duration::from_secs(300);
const PEER_AGE: Duration = Duration::from_secs(45 * 60);
const ITEM_AGE: Duration = Duration::from_secs(2 * 60 * 60);
const SOURCE_AGE: Duration = Duration::from_secs(300);

pub(super) struct Tokens {
    secrets: [[u8; 20]; 2],
    rotated: Instant,
}
impl Tokens {
    pub(in crate::engine) fn new(now: Instant) -> io::Result<Self> {
        let mut secrets = [[0; 20]; 2];
        for secret in &mut secrets {
            getrandom::fill(secret).map_err(io::Error::other)?;
        }
        Ok(Self {
            secrets,
            rotated: now,
        })
    }
    pub(in crate::engine) fn rotate(&mut self, now: Instant) -> io::Result<()> {
        let age = now.duration_since(self.rotated);
        if age >= ROTATE {
            self.secrets[1] = self.secrets[0];
            getrandom::fill(&mut self.secrets[0]).map_err(io::Error::other)?;
            if age >= ROTATE * 2 {
                getrandom::fill(&mut self.secrets[1]).map_err(io::Error::other)?;
            }
            self.rotated += ROTATE * (age.as_secs() / ROTATE.as_secs()) as u32;
        }
        Ok(())
    }
    fn hash(secret: &[u8; 20], ip: IpAddr, hash: &[u8; 20]) -> [u8; 4] {
        let mut digest = Sha1::new();
        match ip {
            IpAddr::V4(ip) => digest.update(ip.octets()),
            IpAddr::V6(ip) => digest.update(ip.octets()),
        }
        digest.update(secret);
        digest.update(hash);
        digest.finalize()[..4].try_into().expect("four-byte token")
    }
    pub(in crate::engine) fn issue(&self, ip: IpAddr, hash: &[u8; 20]) -> [u8; 4] {
        Self::hash(&self.secrets[0], ip, hash)
    }
    pub(in crate::engine) fn valid(&self, token: &[u8], ip: IpAddr, hash: &[u8; 20]) -> bool {
        token.len() == 4
            && self.secrets.iter().any(|secret| {
                let expected = Self::hash(secret, ip, hash);
                token
                    .iter()
                    .zip(expected)
                    .fold(0u8, |diff, (a, b)| diff | (a ^ b))
                    == 0
            })
    }
}

pub(super) struct Peers {
    torrents: HashMap<[u8; 20], Vec<(SocketAddr, Instant)>>,
    limits: Limits,
}
impl Peers {
    pub(in crate::engine) fn new(limits: Limits) -> Self {
        Self {
            torrents: HashMap::new(),
            limits,
        }
    }
    pub(in crate::engine) fn expire(&mut self, now: Instant) {
        self.torrents.retain(|_, peers| {
            peers.retain(|(_, seen)| now.duration_since(*seen) < PEER_AGE);
            !peers.is_empty()
        });
    }
    pub(in crate::engine) fn put(
        &mut self,
        hash: [u8; 20],
        peer: SocketAddr,
        now: Instant,
    ) -> bool {
        if peer.port() == 0 {
            return false;
        }
        if !self.torrents.contains_key(&hash) && self.torrents.len() >= self.limits.max_torrents {
            return false;
        }
        let peers = self.torrents.entry(hash).or_default();
        if let Some((_, seen)) = peers.iter_mut().find(|(p, _)| *p == peer) {
            *seen = now;
        } else if peers.len() < self.limits.max_peers_per_torrent {
            peers.push((peer, now));
        } else {
            return false;
        }
        true
    }
    pub(in crate::engine) fn get(
        &self,
        hash: &[u8; 20],
        ipv6: bool,
        now: Instant,
    ) -> Vec<SocketAddr> {
        self.torrents
            .get(hash)
            .into_iter()
            .flatten()
            .filter(|(peer, seen)| peer.is_ipv6() == ipv6 && now.duration_since(*seen) < PEER_AGE)
            .take(self.limits.max_peers_reply)
            .map(|(p, _)| *p)
            .collect()
    }
    pub(in crate::engine) fn counts(&self) -> (usize, usize) {
        (
            self.torrents.len(),
            self.torrents.values().map(Vec::len).sum(),
        )
    }
}

#[derive(Clone)]
pub(super) enum StoredItem {
    Immutable {
        value: Vec<u8>,
        stored_at: Instant,
    },
    Mutable {
        item: MutableItem,
        stored_at: Instant,
    },
}
impl StoredItem {
    fn stored_at(&self) -> Instant {
        match self {
            Self::Immutable { stored_at, .. } | Self::Mutable { stored_at, .. } => *stored_at,
        }
    }
}

pub(super) enum StoreError {
    CasMismatch,
    SeqTooLow,
    Full,
}

pub(super) struct Items {
    entries: HashMap<NodeId, StoredItem>,
    limits: Limits,
}
impl Items {
    pub(in crate::engine) fn new(limits: Limits) -> Self {
        Self {
            entries: HashMap::new(),
            limits,
        }
    }
    pub(in crate::engine) fn expire(&mut self, now: Instant) {
        self.entries
            .retain(|_, item| now.duration_since(item.stored_at()) < ITEM_AGE);
    }
    pub(in crate::engine) fn get(&self, target: &NodeId, now: Instant) -> Option<&StoredItem> {
        self.entries
            .get(target)
            .filter(|item| now.duration_since(item.stored_at()) < ITEM_AGE)
    }
    pub(in crate::engine) fn get_mutable(
        &self,
        public_key: &[u8; mutable::PUBLIC_KEY_LEN],
        salt: &[u8],
        now: Instant,
    ) -> Option<MutableItem> {
        let target = mutable::mutable_target(public_key, salt);
        match self.get(&target, now)? {
            StoredItem::Mutable { item, .. }
                if item.public_key() == public_key && item.salt() == salt =>
            {
                Some(item.clone())
            }
            _ => None,
        }
    }
    pub(in crate::engine) fn put_immutable(
        &mut self,
        value: Vec<u8>,
        now: Instant,
    ) -> Result<(), StoreError> {
        let target = mutable::immutable_target(&value);
        if self
            .entries
            .get(&target)
            .is_some_and(|item| now.duration_since(item.stored_at()) >= ITEM_AGE)
        {
            self.entries.remove(&target);
        }
        if let Some(existing) = self.entries.get_mut(&target) {
            return match existing {
                StoredItem::Immutable { stored_at, .. } => {
                    *stored_at = now;
                    Ok(())
                }
                StoredItem::Mutable { .. } => Err(StoreError::Full),
            };
        }
        if self.entries.len() >= self.limits.max_items {
            self.expire(now);
            if self.entries.len() >= self.limits.max_items {
                return Err(StoreError::Full);
            }
        }
        self.entries.insert(
            target,
            StoredItem::Immutable {
                value,
                stored_at: now,
            },
        );
        Ok(())
    }
    pub(in crate::engine) fn put_mutable(
        &mut self,
        item: MutableItem,
        cas: Option<i64>,
        now: Instant,
    ) -> Result<(), StoreError> {
        let target = item.target();
        if self
            .entries
            .get(&target)
            .is_some_and(|entry| now.duration_since(entry.stored_at()) >= ITEM_AGE)
        {
            self.entries.remove(&target);
        }
        if let Some(existing) = self.entries.get_mut(&target) {
            return match existing {
                StoredItem::Mutable {
                    item: current,
                    stored_at,
                } => {
                    // BEP 44 requires checking CAS before comparing sequence numbers.
                    if cas.is_some_and(|expected| expected != current.seq()) {
                        return Err(StoreError::CasMismatch);
                    }
                    if item.seq() < current.seq() {
                        return Err(StoreError::SeqTooLow);
                    }
                    if item.seq() == current.seq() {
                        if item.value() != current.value()
                            || item.signature() != current.signature()
                        {
                            return Err(StoreError::SeqTooLow);
                        }
                        *stored_at = now;
                        return Ok(());
                    }
                    *current = item;
                    *stored_at = now;
                    Ok(())
                }
                StoredItem::Immutable { .. } => Err(StoreError::Full),
            };
        }
        if self.entries.len() >= self.limits.max_items {
            self.expire(now);
            if self.entries.len() >= self.limits.max_items {
                return Err(StoreError::Full);
            }
        }
        self.entries.insert(
            target,
            StoredItem::Mutable {
                item,
                stored_at: now,
            },
        );
        Ok(())
    }
    pub(in crate::engine) fn cache_mutable(&mut self, item: MutableItem, now: Instant) {
        let _ = self.put_mutable(item, None, now);
    }
}

struct Credit {
    tokens: f64,
    updated: Instant,
}
impl Credit {
    fn take(&mut self, amount: usize, rate: usize, now: Instant) -> bool {
        self.tokens = (self.tokens + now.duration_since(self.updated).as_secs_f64() * rate as f64)
            .min(rate as f64);
        self.updated = now;
        if self.tokens < amount as f64 {
            return false;
        }
        self.tokens -= amount as f64;
        true
    }
}
pub(super) struct Rate {
    sources: HashMap<IpAddr, Credit>,
    output: Credit,
    limits: Limits,
}
impl Rate {
    pub(in crate::engine) fn new(limits: Limits, now: Instant) -> Self {
        Self {
            sources: HashMap::new(),
            output: Credit {
                tokens: limits.response_bytes_per_second as f64,
                updated: now,
            },
            limits,
        }
    }
    pub(in crate::engine) fn expire(&mut self, now: Instant) {
        self.sources
            .retain(|_, c| now.duration_since(c.updated) < SOURCE_AGE);
    }
    pub(in crate::engine) fn query(&mut self, ip: IpAddr, now: Instant) -> bool {
        // A /64 must not gain more query credit by rotating interface IDs.
        let ip = match ip {
            IpAddr::V6(ip) => IpAddr::V6(Ipv6Addr::from(u128::from(ip) & (u128::MAX << 64))),
            ip => ip,
        };
        if !self.sources.contains_key(&ip) && self.sources.len() >= self.limits.max_rate_sources {
            return false;
        }
        self.sources
            .entry(ip)
            .or_insert(Credit {
                tokens: self.limits.queries_per_second as f64,
                updated: now,
            })
            .take(1, self.limits.queries_per_second, now)
    }
    pub(in crate::engine) fn reply(&mut self, bytes: usize, now: Instant) -> bool {
        self.output
            .take(bytes, self.limits.response_bytes_per_second, now)
    }
    pub(in crate::engine) fn len(&self) -> usize {
        self.sources.len()
    }
}
