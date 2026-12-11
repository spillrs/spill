//! BEP 5 k=8 prefix buckets. Only our bucket splits; unverified contacts are not served.
use crate::protocol::dht::{Contact, NodeId};
use std::time::Duration;
use tokio::time::Instant;

pub(super) const K: usize = 8;
const GOOD_FOR: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum State {
    Good,
    Questionable,
    Bad,
}
struct Entry {
    node: Contact,
    reply: Option<Instant>,
    query: Instant,
    failures: u8,
}
impl Entry {
    fn state(&self, now: Instant) -> State {
        if self.failures >= 2 {
            State::Bad
        } else if self.failures == 0
            && self
                .reply
                .is_some_and(|reply| now.duration_since(reply.max(self.query)) < GOOD_FOR)
        {
            State::Good
        } else {
            State::Questionable
        }
    }
}
struct Bucket {
    prefix: NodeId,
    depth: usize,
    contacts: Vec<Entry>,
    touched: Option<Instant>,
}
pub(super) struct Routing {
    own: NodeId,
    max_buckets: usize,
    buckets: Vec<Bucket>,
    refresh_own: bool,
}
fn bit(id: NodeId, index: usize) -> bool {
    id.0[index / 8] & (0x80 >> (index % 8)) != 0
}
fn contains(bucket: &Bucket, id: NodeId) -> bool {
    (0..bucket.depth).all(|i| bit(bucket.prefix, i) == bit(id, i))
}
pub(super) fn distance(a: NodeId, b: NodeId) -> [u8; 20] {
    std::array::from_fn(|i| a.0[i] ^ b.0[i])
}
impl Routing {
    pub(in crate::engine) fn new(own: NodeId, max_buckets: usize) -> Self {
        Self {
            own,
            max_buckets,
            refresh_own: false,
            buckets: vec![Bucket {
                prefix: NodeId([0; 20]),
                depth: 0,
                contacts: vec![],
                touched: Some(Instant::now()),
            }],
        }
    }
    pub(super) fn rekey(&mut self, own: NodeId) {
        let old = std::mem::replace(self, Self::new(own, self.max_buckets));
        let now = Instant::now();
        let mut contacts: Vec<_> = old
            .buckets
            .into_iter()
            .flat_map(|bucket| bucket.contacts)
            .filter(|entry| entry.node.id != own && entry.state(now) != State::Bad)
            .collect();
        // Keep live lookup seeds ahead of unverified entries when buckets collapse.
        contacts.sort_unstable_by_key(|entry| {
            (
                entry.state(now) != State::Good,
                entry.reply.is_none(),
                distance(entry.node.id, own),
            )
        });
        for entry in contacts {
            self.insert(entry);
        }
        self.refresh_own = true;
        for bucket in &mut self.buckets {
            bucket.touched = None;
        }
    }
    pub(in crate::engine) fn touch(&mut self, target: NodeId, now: Instant) {
        if let Some(bucket) = self.buckets.iter_mut().find(|b| contains(b, target)) {
            bucket.touched = Some(now);
        }
    }
    /// Refresh at most two stale buckets per recovery cycle. Preserve the bucket
    /// prefix and randomize the suffix to explore its full keyspace.
    pub(in crate::engine) fn refresh_targets(
        &mut self,
        now: Instant,
    ) -> std::io::Result<Vec<NodeId>> {
        let mut targets = Vec::new();
        if std::mem::take(&mut self.refresh_own) {
            targets.push(self.own);
            self.touch(self.own, now);
        }
        let mut stale: Vec<_> = self
            .buckets
            .iter()
            .enumerate()
            .filter(|(_, b)| b.touched.is_none_or(|t| now.duration_since(t) >= GOOD_FOR))
            .map(|(index, b)| (b.touched, index))
            .collect();
        stale.sort_unstable();
        for (_, index) in stale.into_iter().take(2 - targets.len()) {
            let bucket = &mut self.buckets[index];
            let mut target = NodeId(super::entropy()?);
            for bit_index in 0..bucket.depth {
                let mask = 0x80 >> (bit_index % 8);
                target.0[bit_index / 8] =
                    (target.0[bit_index / 8] & !mask) | (bucket.prefix.0[bit_index / 8] & mask);
            }
            bucket.touched = Some(now);
            targets.push(target);
        }
        Ok(targets)
    }
    pub(in crate::engine) fn heard(&mut self, node: Contact, replied: bool, now: Instant) {
        if node.id == self.own || node.address.port() == 0 {
            return;
        }
        // One endpoint per node ID; an unsolicited query cannot overwrite a verified endpoint.
        if let Some(contact) = self
            .buckets
            .iter_mut()
            .flat_map(|b| &mut b.contacts)
            .find(|c| c.node.id == node.id)
        {
            if contact.node.address != node.address {
                return;
            }
            if replied {
                contact.reply = Some(now);
                contact.failures = 0;
            } else {
                contact.query = now;
            }
            return;
        }
        for bucket in &mut self.buckets {
            if let Some(index) = bucket
                .contacts
                .iter()
                .position(|c| c.node.address == node.address)
            {
                if !replied {
                    return;
                }
                // A restarted remote can change its ID, but only a matched reply
                // authorizes moving its endpoint to the new ID's bucket.
                bucket.contacts.remove(index);
                break;
            }
        }
        self.insert(Entry {
            node,
            reply: replied.then_some(now),
            query: now,
            failures: 0,
        });
    }
    fn insert(&mut self, entry: Entry) {
        let now = Instant::now();
        loop {
            let index = self
                .buckets
                .iter()
                .position(|b| contains(b, entry.node.id))
                .expect("partition");
            let bucket = &mut self.buckets[index];
            bucket.contacts.retain(|c| c.state(now) != State::Bad);
            if bucket.contacts.len() < K {
                bucket.contacts.push(entry);
                return;
            }
            if bucket.depth == 160
                || !contains(bucket, self.own)
                || self.buckets.len() == self.max_buckets
            {
                let bucket = &mut self.buckets[index];
                if entry.reply.is_some()
                    && let Some(unverified) = bucket.contacts.iter().position(|c| c.reply.is_none())
                {
                    bucket.contacts.remove(unverified);
                    bucket.contacts.push(entry);
                }
                return;
            }
            let bucket = &mut self.buckets[index];
            let depth = bucket.depth;
            bucket.depth += 1;
            let mut sibling = Bucket {
                prefix: bucket.prefix,
                depth: depth + 1,
                contacts: vec![],
                touched: bucket.touched,
            };
            sibling.prefix.0[depth / 8] |= 0x80 >> (depth % 8);
            let mut keep = Vec::new();
            for contact in bucket.contacts.drain(..) {
                if bit(contact.node.id, depth) {
                    sibling.contacts.push(contact);
                } else {
                    keep.push(contact);
                }
            }
            bucket.contacts = keep;
            self.buckets.push(sibling);
        }
    }
    pub(in crate::engine) fn failed(&mut self, address: std::net::SocketAddr) {
        if let Some(c) = self
            .buckets
            .iter_mut()
            .flat_map(|b| &mut b.contacts)
            .find(|c| c.node.address == address)
        {
            c.failures = c.failures.saturating_add(1);
        }
    }
    pub(in crate::engine) fn closest(&self, target: NodeId, now: Instant) -> Vec<Contact> {
        let mut contacts: Vec<_> = self
            .buckets
            .iter()
            .flat_map(|b| &b.contacts)
            .filter(|c| c.state(now) == State::Good)
            .map(|c| c.node)
            .collect();
        contacts.sort_unstable_by_key(|c| distance(c.id, target));
        contacts.truncate(K);
        contacts
    }
    pub(in crate::engine) fn has_lookup_candidate(&self, now: Instant) -> bool {
        self.buckets
            .iter()
            .flat_map(|b| &b.contacts)
            .any(|c| c.reply.is_some() && c.state(now) != State::Bad)
    }
    /// A lookup itself verifies liveness; previously verified questionable
    /// contacts remain usable at the 15-minute re-announce boundary.
    pub(in crate::engine) fn lookup_candidates(
        &self,
        target: NodeId,
        now: Instant,
    ) -> Vec<Contact> {
        let mut contacts: Vec<_> = self
            .buckets
            .iter()
            .flat_map(|b| &b.contacts)
            .filter(|c| c.reply.is_some() && c.state(now) != State::Bad)
            .map(|c| c.node)
            .collect();
        contacts.sort_unstable_by_key(|c| distance(c.id, target));
        contacts.truncate(super::MAX_SAVED_NODES);
        contacts
    }
    pub(in crate::engine) fn questionable(&self, now: Instant) -> Vec<Contact> {
        let mut contacts: Vec<_> = self
            .buckets
            .iter()
            .flat_map(|b| &b.contacts)
            .filter(|c| c.state(now) == State::Questionable)
            .collect();
        // A bounded maintenance slice must eventually reach every stale node.
        contacts.sort_unstable_by_key(|c| c.reply);
        contacts.into_iter().map(|c| c.node).collect()
    }
    pub(in crate::engine) fn remove_addresses(
        &mut self,
        addresses: &std::collections::HashSet<std::net::SocketAddr>,
    ) {
        for bucket in &mut self.buckets {
            bucket
                .contacts
                .retain(|c| !addresses.contains(&c.node.address));
        }
    }
    pub(in crate::engine) fn saved(&self, now: Instant) -> Vec<Contact> {
        self.buckets
            .iter()
            .flat_map(|b| &b.contacts)
            .filter(|c| c.state(now) == State::Good)
            .map(|c| c.node)
            .take(super::MAX_SAVED_NODES)
            .collect()
    }
    pub(in crate::engine) fn len(&self) -> usize {
        self.buckets.iter().map(|b| b.contacts.len()).sum()
    }
    pub(in crate::engine) fn good(&self, now: Instant) -> usize {
        self.buckets
            .iter()
            .flat_map(|b| &b.contacts)
            .filter(|c| c.state(now) == State::Good)
            .count()
    }
}
