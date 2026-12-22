//! BEP 9 metadata and authenticated BEP 52 piece layers.
use super::*;
use crate::engine::profile::{
    MAX_META, METADATA_IDLE_TIMEOUT, METADATA_TOTAL_TIMEOUT, METADATA_WINDOW, REQUEST_TIMEOUT,
    SMALL_METADATA,
};
use crate::protocol::{
    metainfo::InfoMetainfo,
    peer::{extension, hash::HashRequest, metadata},
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
struct Contested {
    since: Instant,
    base_received: usize,
}

struct Peer {
    attachment: PeerAttachment,
    handshake: Handshake,
    replay: Vec<Frame>,
    v2: bool,
    remote: extension::ExtensionMap,
    budget: UnsolicitedBudget,
    size: Option<u32>,
    bytes: Vec<u8>,
    received: usize,
    budget_cap: usize,
    budget_paused: bool,
    requested: Vec<u32>,
    retry: Vec<u32>,
    serial: bool,
    hashes: Option<(usize, HashRequest)>,
    next_piece: u32,
    pending: VecDeque<Frame>,
    capacity: usize,
    deadline: Instant,
    started_in_time: bool,
    started: Option<Contested>,
    waited: bool,
    contested: Option<Contested>,
}
pub(super) struct Fetch {
    pub(super) hash: TorrentIdentity,
    info: Option<InfoMetainfo>,
    info_prefix: Vec<u8>,
    budget: crate::engine::session::metadata_budget::Lease,
    budget_waiting: bool,
    idle_deadline: Instant,
    total_deadline: Instant,
    require_piece_layers: bool,
    layers: BTreeMap<[u8; 32], BTreeMap<u32, Vec<u8>>>,
    missing: BTreeSet<(usize, u32)>,
    hash_bytes: u64,
    hash_total_bytes: u64,
    peers: HashMap<ConnectionId, Peer>,
    attached: HashMap<ConnectionId, (PeerAttachment, bool)>,
    dialing: Vec<SocketAddr>,
    stalled: bool,
    error: Option<String>,
}
impl Torrent {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn magnet(
        now: Instant,
        hash: TorrentIdentity,
        limits: Profile,
        info_prefix: Vec<u8>,
        require_piece_layers: bool,
        budget: crate::engine::session::metadata_budget::Lease,
        bandwidth: bandwidth::Throttle,
        listen_ports: [u16; 2],
    ) -> io::Result<Self> {
        let limit = MAX_META.min(budget.limit());
        if info_prefix.len() + 2 > limit {
            return Err(crate::engine::profile::AdmissionError::Metainfo(
                crate::protocol::metainfo::Error::MetadataLimit,
            )
            .into());
        }
        let mut torrent = Self::empty(
            now,
            limits,
            Picker::new(1, 1, 1, 1)?,
            bandwidth,
            listen_ports,
        );
        torrent.metadata = Some(Fetch {
            hash,
            info: None,
            info_prefix,
            budget,
            budget_waiting: false,
            idle_deadline: now + METADATA_IDLE_TIMEOUT,
            total_deadline: now + METADATA_TOTAL_TIMEOUT,
            require_piece_layers,
            layers: BTreeMap::new(),
            missing: BTreeSet::new(),
            hash_bytes: 0,
            hash_total_bytes: 0,
            peers: HashMap::new(),
            attached: HashMap::new(),
            dialing: Vec::new(),
            stalled: false,
            error: None,
        });
        Ok(torrent)
    }
    pub(in crate::engine) fn metadata_deadline(&self) -> Instant {
        let fetch = self.metadata.as_ref().expect("metadata phase");
        // Eligible attempts have their own response deadlines. Removing a
        // failed attempt also removes its claim on the remaining time.
        if fetch.info.is_none()
            && (fetch.budget_waiting
                || fetch.peers.values().any(|p| p.started_in_time || p.waited)
                || fetch.attached.values().any(|(_, handoff)| *handoff))
        {
            fetch.total_deadline
        } else {
            fetch.idle_deadline.min(fetch.total_deadline)
        }
    }
    pub(in crate::engine) fn metadata_error(&self) -> Option<&str> {
        self.metadata
            .as_ref()
            .and_then(|fetch| fetch.error.as_deref())
    }
    pub(in crate::engine) fn metadata_replacement(
        &self,
        session_full: bool,
    ) -> Option<ConnectionId> {
        let fetch = self.metadata.as_ref()?;
        if session_full || fetch.full(self.limits.peers) {
            fetch.replacement(self.now)
        } else {
            None
        }
    }
    pub(in crate::engine) fn promote(
        &mut self,
        now: Instant,
        meta: OwnedMetainfo,
        verified: Vec<u8>,
        seed: u64,
        selection: crate::engine::selection::FileSelection,
    ) -> io::Result<Vec<Action>> {
        let fetch = self.metadata.take().expect("resolved metadata phase");
        let mut payload = Self::new(
            now,
            meta,
            self.limits,
            verified,
            seed,
            self.bandwidth.clone(),
            self.listen_ports,
        )?;
        payload.own_peer_id = self.own_peer_id;
        payload.utp_enabled = self.utp_enabled;
        payload.families = self.families;
        payload.external_addresses = self.external_addresses;
        payload.local_address = self.local_address;
        payload.select_files(selection);
        for (id, (attachment, _)) in fetch.attached {
            payload.on_attach(id, attachment)?;
        }
        for (id, peer) in fetch.peers {
            payload.on_attach(id, peer.attachment)?;
            if let Some(event) = payload.on_connect(id, peer.handshake)? {
                payload.actions.push(Action::Observed(event));
            }
            if let Some(&slot) = payload.remote_slots.get(&id) {
                // Metadata already announced HaveNone to fast peers. Use Have
                // for recovered pieces rather than sending a second bitfield.
                payload.remotes[slot].send_bitfield = false;
            }
            for msg in peer.replay {
                if let Some(event) = payload.on_frame(id, msg)? {
                    payload.actions.push(Action::Observed(event));
                }
            }
            if let Some(&slot) = payload.remote_slots.get(&id) {
                payload.remotes[slot].unsolicited = peer.budget;
                payload.remotes[slot].promoted_hash = peer.hashes;
            }
        }
        let actions = std::mem::take(&mut payload.actions);
        *self = payload;
        Ok(actions)
    }
    pub(super) fn handle_metadata(&mut self, input: Input<'_>) -> io::Result<()> {
        let mut fetch = self.metadata.take().expect("metadata phase");
        let resolved = match fetch.handle(
            self.now,
            input,
            self.limits,
            self.listen_ports,
            &mut self.actions,
        ) {
            Ok(resolved) => resolved,
            Err(error) => {
                self.metadata = Some(fetch);
                return Err(error);
            }
        };
        if let Some(meta) = resolved {
            self.metadata = Some(fetch);
            self.actions.push(Action::MetadataResolved(meta));
            self.failed = true;
        } else {
            self.metadata = Some(fetch);
        }
        Ok(())
    }
}
impl Fetch {
    fn metadata_cap(&self) -> u32 {
        (MAX_META.min(self.budget.limit()) - self.info_prefix.len() - 1) as u32
    }

    fn reclaim_budget(&mut self) {
        let target: usize = self.peers.values().map(|p| p.budget_cap).sum();
        self.budget.shrink_to(target);
    }

    fn reserve_peer_budget(
        &mut self,
        id: ConnectionId,
        required: usize,
        preferred: usize,
    ) -> Option<bool> {
        let current_cap = self.peers[&id].budget_cap;
        if required <= current_cap {
            return Some(true);
        }
        let mut other = self.budget.held() - current_cap;
        if other + required > self.budget.limit() {
            let priority = self
                .peers
                .iter()
                .filter(|(_, p)| p.budget_cap > 0)
                .map(|(&pid, _)| pid)
                .min_by_key(|pid| pid.0);
            if priority.is_some_and(|pid| pid != id) {
                return Some(false);
            }
            // Free younger peer buffers within this magnet so its priority peer
            // can finish within the session limit without intra-magnet deadlock.
            for (&other_id, peer) in &mut self.peers {
                if other_id != id && peer.budget_cap > 0 {
                    peer.reset_transfer();
                }
            }
            self.reclaim_budget();
            other = self.budget.held() - current_cap;
            assert_eq!(other, 0);
        }
        if let Some(total) = self.budget.try_reserve(other + required, other + preferred) {
            self.peers.get_mut(&id).expect("metadata peer").budget_cap = total - other;
            Some(true)
        } else {
            None
        }
    }

    fn receive(
        &mut self,
        now: Instant,
        id: ConnectionId,
        piece: u32,
        data: &[u8],
    ) -> io::Result<()> {
        let peer = self.peers.get_mut(&id).expect("metadata peer");
        peer.deadline = now + REQUEST_TIMEOUT;
        let size = peer.size.expect("requested size");
        let start = self.info_prefix.len();
        let offset = start + (piece * metadata::PIECE_LENGTH) as usize;
        let end = offset + data.len();
        assert!(end < peer.budget_cap, "unreserved metadata buffer growth");
        // Grow only within the session-reserved capacity, leaving room for the outer 'e'.
        if end + 1 > peer.bytes.capacity() {
            peer.bytes.reserve_exact(peer.budget_cap - peer.bytes.len());
        }
        if peer.bytes.is_empty() {
            peer.started_in_time = now < self.idle_deadline;
            peer.started = Some(Contested {
                since: now,
                base_received: 0,
            });
            peer.bytes.extend_from_slice(&self.info_prefix);
        }
        if end > peer.bytes.len() {
            peer.bytes.resize(end, 0);
        }
        peer.bytes[offset..end].copy_from_slice(data);
        peer.received += data.len();
        if !peer.requested.is_empty()
            || !peer.retry.is_empty()
            || peer.next_piece < size.div_ceil(metadata::PIECE_LENGTH)
        {
            return Ok(());
        }
        let bytes = std::mem::take(&mut peer.bytes);
        peer.budget_cap = 0;
        if !self.hash.matches_info_bytes(&bytes[start..]) {
            return Err(invalid_data_text("metadata info hash mismatch"));
        }
        let info = crate::engine::profile::parse_info(bytes, start)?;
        let known = info.info_hash();
        if self.hash.v1().is_some_and(|hash| known.v1() != Some(hash))
            || self.hash.v2().is_some_and(|hash| known.v2() != Some(hash))
        {
            return Err(invalid_data_text(
                "metadata format does not match magnet topics",
            ));
        }
        if info.is_private() {
            return Err(crate::engine::profile::AdmissionError::PrivateMagnet.into());
        }
        for peer in self.peers.values_mut() {
            peer.reset_transfer();
        }
        self.budget.release();
        self.budget_waiting = false;
        self.hash = known;
        self.idle_deadline = now + METADATA_IDLE_TIMEOUT;
        // Index once: a large file tree must not be walked for every peer event.
        if known.v2().is_some() && (self.require_piece_layers || known.v1().is_none()) {
            let piece_length = u64::from(info.layout().piece_length());
            // Schedule shared roots at their first file, in manifest order.
            let mut seen = BTreeSet::new();
            for (file_index, file) in info
                .layout()
                .files()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.length() > piece_length)
            {
                let root = file.pieces_root().expect("v2 file root");
                if !seen.insert(root) {
                    continue;
                }
                let count = file.length().div_ceil(piece_length);
                self.hash_total_bytes += count * 32;
                for index in (0..count as u32).step_by(512) {
                    self.missing.insert((file_index, index));
                }
            }
        }
        self.info = Some(info);
        Ok(())
    }

    pub(super) fn has_peer(&self, id: ConnectionId) -> bool {
        self.attached.contains_key(&id) || self.peers.contains_key(&id)
    }
    fn full(&self, max: usize) -> bool {
        self.peers.len() + self.attached.len() >= max.min(crate::engine::profile::METADATA_PEERS)
    }
    fn replacement(&self, now: Instant) -> Option<ConnectionId> {
        if self.info.is_some() {
            return None;
        }
        // With only one slot, a connected alternative cannot advertise first.
        // Replace a sole large source only if it cannot meet the overall
        // deadline, and don't chain handoffs after discovery.
        let sole = self.peers.len() == 1 && self.attached.is_empty();
        // Keep the oldest standby first in line for the large buffer.
        self.peers
            .iter()
            .filter(|(_, peer)| {
                peer.large()
                    && (peer.next_piece == 0
                        || (sole
                            && peer.started_in_time
                            && peer.off_pace_sole(now, self.total_deadline)))
            })
            .map(|(&id, _)| id)
            .max_by_key(|id| id.0)
    }
    pub(super) fn has_peer_capacity(&self, max: usize, now: Instant) -> bool {
        !self.full(max) || self.replacement(now).is_some()
    }
    pub(super) fn can_connect(&self, max: usize, now: Instant) -> bool {
        self.has_peer_capacity(max, now)
            && self.dialing.len() < max.min(crate::engine::profile::METADATA_DIALS)
    }
    pub(super) fn rejects_contact(&self, addr: SocketAddr) -> bool {
        self.dialing.contains(&addr)
            || self
                .attached
                .values()
                .any(|(a, _)| a.endpoint == Some(addr))
            || self
                .peers
                .values()
                .any(|p| p.attachment.endpoint == Some(addr))
    }
    fn handle(
        &mut self,
        now: Instant,
        input: Input<'_>,
        profile: Profile,
        listen_ports: [u16; 2],
        actions: &mut Vec<Action>,
    ) -> io::Result<Option<OwnedMetainfo>> {
        match input {
            Input::PeerAttached {
                id,
                attachment,
                replaces,
            } => {
                if let Some(addr) = attachment.endpoint {
                    self.dialing.retain(|old| *old != addr);
                }
                let handoff = if let Some(old) = replaces {
                    let peer = self.peers.remove(&old).expect("metadata replacement");
                    self.reclaim_budget();
                    actions.push(Action::Disconnect { id: old });
                    peer.next_piece != 0
                } else {
                    false
                };
                if self.full(profile.peers) {
                    actions.push(Action::Disconnect { id });
                } else {
                    self.attached.insert(id, (attachment, handoff));
                }
            }
            Input::PeerConnected { id, handshake } => {
                let attached = self.attached.remove(&id);
                let (attachment, handoff) = attached.unwrap_or_default();
                let identity = self.hash;
                let v2 = identity
                    .v2()
                    .is_some_and(|v2| v2.wire_key() == handshake.info_hash);
                let rejection = if attached.is_none() {
                    Some("metadata peer was not admitted")
                } else if !identity.wire_keys().any(|key| key == handshake.info_hash) {
                    Some("metadata handshake info hash mismatch")
                } else if !(v2 && self.info.is_some()) && handshake.reserved[5] & 0x10 == 0 {
                    Some("metadata peer does not support extensions")
                } else if self.peers.len()
                    >= profile.peers.min(crate::engine::profile::METADATA_PEERS)
                {
                    Some("metadata peer limit reached")
                } else {
                    None
                };
                if let Some(reason) = rejection {
                    self.error = Some(reason.into());
                    actions.push(Action::Disconnect { id });
                } else {
                    let mut peer = Peer {
                        attachment,
                        handshake,
                        replay: Vec::new(),
                        v2,
                        remote: extensions::remote_map(),
                        budget: UnsolicitedBudget::new(),
                        size: None,
                        bytes: Vec::new(),
                        received: 0,
                        budget_cap: 0,
                        budget_paused: false,
                        requested: Vec::new(),
                        retry: Vec::new(),
                        serial: false,
                        hashes: None,
                        next_piece: 0,
                        pending: VecDeque::new(),
                        capacity: 0,
                        deadline: now + crate::engine::profile::METADATA_ADVERTISE_TIMEOUT,
                        started_in_time: false,
                        started: None,
                        waited: handoff,
                        contested: None,
                    };
                    if peer.handshake.reserved[7] & 4 != 0 {
                        peer.queue(Message::HaveNone)?;
                    }
                    if peer.handshake.reserved[5] & 0x10 != 0 {
                        let listen_port = listen_ports
                            [usize::from(peer.attachment.remote.is_some_and(|a| a.is_ipv6()))];
                        let hello = extensions::handshake(
                            None,
                            Some(listen_port),
                            false,
                            false,
                            false,
                            false,
                        )?;
                        peer.queue(Message::Extended {
                            id: 0,
                            payload: &hello,
                        })?;
                    }
                    self.peers.insert(id, peer);
                }
            }
            Input::PeerClosed { id } => {
                self.peers.remove(&id);
                self.attached.remove(&id);
                self.reclaim_budget();
            }
            Input::Frame { id, msg } => {
                let cap = self.metadata_cap();
                if let Some(peer) = self.peers.get_mut(&id) {
                    let result = if self.info.is_some()
                        && matches!(
                            msg.message(),
                            Message::Hashes { .. } | Message::HashReject(_)
                        ) {
                        self.hash_frame(now, id, &msg)
                    } else {
                        match peer.frame(&msg, cap) {
                            Ok(Some((piece, bytes))) => self.receive(now, id, piece, bytes),
                            Ok(None) => Ok(()),
                            Err(error) => Err(error),
                        }
                    };
                    if let Err(error) = result {
                        if crate::engine::profile::AdmissionError::of(&error).is_some() {
                            return Err(error);
                        }
                        self.error = Some(error.to_string());
                        self.peers.remove(&id);
                        self.reclaim_budget();
                        actions.push(Action::Disconnect { id });
                    }
                }
            }
            Input::Ready { peers, .. } => {
                for capacity in peers {
                    if let Some(peer) = self.peers.get_mut(&capacity.id) {
                        peer.capacity = capacity.frames;
                    }
                }
            }
            Input::Contacts(contacts) => {
                for addr in contacts
                    .into_iter()
                    .take(crate::engine::profile::MAX_QUEUED)
                {
                    if self.can_connect(profile.peers, now) && !self.rejects_contact(addr) {
                        self.dialing.push(addr);
                        actions.push(Action::Connect { addr });
                    }
                }
            }
            Input::ConnectFailed { addr, .. } => self.dialing.retain(|old| *old != addr),
            _ => {}
        }
        let fetching = self.info.is_none();
        let contested = fetching
            && self
                .peers
                .values()
                .any(|p| p.large() && p.next_piece == 0 && p.waited);
        self.peers.retain(|&id, peer| {
            // A trickle that cannot meet the overall deadline cannot monopolize
            // the large buffer while an alternative is waiting.
            if contested
                && peer
                    .contested_deadline(now, self.total_deadline)
                    .is_some_and(|at| now >= at)
            {
                self.error = Some("large metadata source timeout".into());
            } else if peer.timeout(fetching).is_none_or(|at| now < at) {
                return true;
            } else if fetching
                && peer.pipelined()
                && !peer.requested.is_empty()
                && (!peer.bytes.is_empty() || !peer.retry.is_empty())
            {
                // Some serial peers silently drop the rest of a batch.
                peer.retry.append(&mut peer.requested);
                peer.deadline = now + REQUEST_TIMEOUT;
                return true;
            } else if peer.requested.is_empty() && peer.retry.is_empty() && peer.hashes.is_none() {
                self.error = Some("metadata peer advertisement timeout".into());
            } else {
                self.error = Some("metadata peer request timeout".into());
            }
            actions.push(Action::Disconnect { id });
            false
        });
        self.reclaim_budget();
        if fetching && self.budget.should_yield() {
            for peer in self.peers.values_mut() {
                peer.reset_transfer();
            }
            self.budget.release();
        }
        if let Some(info) = &self.info {
            let piece_length = info.layout().piece_length();
            actions.push(Action::MetadataProgress {
                hash_bytes: self.hash_bytes,
                hash_total_bytes: self.hash_total_bytes,
            });
            if self.missing.is_empty() {
                let layers = std::mem::take(&mut self.layers)
                    .into_iter()
                    .map(|(root, ranges)| (root, ranges.into_values().flatten().collect()))
                    .collect();
                let info = self.info.take().expect("validated info");
                return info.into_complete(&layers).map(Some).map_err(invalid_data);
            }
            if let TorrentIdentity::Hybrid(_, v2) = self.hash {
                // A v1 handshake cannot carry BEP 52 hash requests. Retry those
                // endpoints with the authenticated v2 key, keeping any v2 peers.
                self.hash = TorrentIdentity::V2(v2);
                let mut retry = Vec::new();
                self.peers.retain(|&id, peer| {
                    if !peer.v2 {
                        retry.extend(peer.attachment.endpoint.filter(|a| a.port() != 0));
                        actions.push(Action::Disconnect { id });
                    }
                    peer.v2
                });
                actions.push(Action::MetadataV2(info.info_hash(), retry));
            }
            let idle: Vec<_> = self
                .peers
                .iter()
                .filter(|(_, peer)| peer.v2 && peer.hashes.is_none())
                .map(|(&id, _)| id)
                .collect();
            for id in idle {
                let work = self.missing.iter().find(|&&key| {
                    !self
                        .peers
                        .values()
                        .any(|peer| peer.hashes.is_some_and(|(file, r)| (file, r.index) == key))
                });
                let (file_index, request) = if let Some(&(file_index, index)) = work {
                    let file = &info.layout().files()[file_index];
                    let length = file.length();
                    let count = length.div_ceil(u64::from(piece_length)) as u32;
                    let width = (count - index).next_power_of_two().min(512);
                    let blocks = length.div_ceil(crate::protocol::merkle::BLOCK_LENGTH as u64);
                    let height = u64::BITS - (blocks - 1).leading_zeros();
                    let base_layer =
                        (piece_length / crate::protocol::merkle::BLOCK_LENGTH as u32).ilog2();
                    let request = HashRequest {
                        pieces_root: file.pieces_root().expect("v2 file root"),
                        base_layer,
                        index,
                        length: width.max(2),
                        proof_layers: height - base_layer - 1,
                    };
                    request
                        .validate(length, 512)
                        .expect("constructed hash request geometry");
                    (file_index, request)
                } else {
                    let Some((request, _)) = self
                        .peers
                        .values()
                        .filter_map(|peer| peer.hashes.map(|request| (request, peer.deadline)))
                        .filter(|&((file, request), _)| {
                            self.missing.contains(&(file, request.index))
                                && self
                                    .peers
                                    .values()
                                    .filter(|peer| peer.hashes == Some((file, request)))
                                    .count()
                                    == 1
                        })
                        .min_by_key(|(_, deadline)| *deadline)
                    else {
                        break;
                    };
                    request
                };
                let peer = self.peers.get_mut(&id).expect("idle metadata peer");
                if let Err(error) = peer.queue(Message::HashRequest(request)) {
                    self.error = Some(error.to_string());
                    self.peers.remove(&id);
                    actions.push(Action::Disconnect { id });
                    continue;
                }
                peer.hashes = Some((file_index, request));
                peer.deadline = now + REQUEST_TIMEOUT;
            }
        }
        // Keep the current transfer, then give queued sources their turn in order.
        let large = self
            .peers
            .iter()
            .filter(|(_, peer)| peer.large())
            .min_by_key(|(id, peer)| (peer.next_piece == 0, !peer.waited, id.0))
            .map(|(&id, _)| id);
        // Refresh the idle window when leaving a local budget wait so a magnet
        // that waited past discovery does not immediately time out on unblock.
        if self.budget_waiting {
            self.idle_deadline = now + METADATA_IDLE_TIMEOUT;
        }
        // Sources blocked by an original transfer get a turn. A handoff
        // after discovery cannot create another round of waiting sources.
        let queue_open =
            now < self.idle_deadline || large.is_some_and(|id| self.peers[&id].started_in_time);
        let blocked_by_priority = fetching && self.budget.is_blocked_by_priority();
        self.budget_waiting = blocked_by_priority;
        let start = self.info_prefix.len();
        let mut order: Vec<ConnectionId> = self.peers.keys().copied().collect();
        order.sort_unstable_by_key(|id| id.0);
        for id in order {
            let was_paused = {
                let peer = self.peers.get_mut(&id).expect("metadata peer");
                let was_paused = peer.budget_paused;
                peer.budget_paused = false;
                if fetching && queue_open && peer.large() && large != Some(id) {
                    peer.waited = true;
                }
                was_paused
            };
            loop {
                let request = {
                    let peer = &self.peers[&id];
                    if peer.capacity > 0
                        && fetching
                        && peer.pending.is_empty()
                        && peer.requested.is_empty()
                        && let (Some(size), Some(ext)) =
                            (peer.size, peer.remote.id_for(b"ut_metadata"))
                        && (size <= SMALL_METADATA || large == Some(id))
                    {
                        Some((size, ext, peer.next_batch_budget(start, size)))
                    } else {
                        None
                    }
                };
                if let Some((size, ext, (required, preferred))) = request {
                    if blocked_by_priority {
                        self.peers
                            .get_mut(&id)
                            .expect("metadata peer")
                            .budget_paused = true;
                    } else {
                        match self.reserve_peer_budget(id, required, preferred) {
                            Some(true) => {
                                let peer = self.peers.get_mut(&id).expect("metadata peer");
                                peer.request_batch(size, ext)?;
                                peer.deadline = now + REQUEST_TIMEOUT;
                            }
                            Some(false) => {
                                self.peers
                                    .get_mut(&id)
                                    .expect("metadata peer")
                                    .budget_paused = true;
                            }
                            None => {
                                self.peers
                                    .get_mut(&id)
                                    .expect("metadata peer")
                                    .budget_paused = true;
                                self.budget_waiting = true;
                            }
                        }
                    }
                }
                let peer = self.peers.get_mut(&id).expect("metadata peer");
                if peer.capacity == 0 {
                    break;
                }
                let Some(msg) = peer.pending.pop_front() else {
                    break;
                };
                peer.capacity -= 1;
                actions.push(Action::Send { id, msg });
            }
            if was_paused {
                let peer = self.peers.get_mut(&id).expect("metadata peer");
                if !peer.budget_paused {
                    // Exclude locally imposed memory waits from peer pace
                    // measurements without extending total_deadline.
                    let anchor = Contested {
                        since: now,
                        base_received: peer.received,
                    };
                    if peer.contested.is_some() {
                        peer.contested = Some(anchor);
                    }
                    if peer.started.is_some() {
                        peer.started = Some(anchor);
                    }
                }
            }
        }
        if self.budget_waiting {
            self.idle_deadline = now + METADATA_IDLE_TIMEOUT;
        }
        let contested = fetching
            && self
                .peers
                .values()
                .any(|p| p.large() && p.next_piece == 0 && p.waited);
        if contested {
            for peer in self.peers.values_mut() {
                if peer.large() && peer.next_piece != 0 {
                    peer.contested.get_or_insert(Contested {
                        since: now,
                        base_received: peer.received,
                    });
                }
            }
        }
        if let Some(at) = self
            .peers
            .values()
            .flat_map(|peer| {
                peer.timeout(fetching).into_iter().chain(
                    contested
                        .then(|| peer.contested_deadline(now, self.total_deadline))
                        .flatten(),
                )
            })
            .min()
        {
            actions.push(Action::WakeAt(at));
        }
        let empty = self.peers.is_empty() && self.attached.is_empty() && self.dialing.is_empty();
        if empty && !self.stalled {
            actions.push(Action::Stalled(Stall::NoPeers));
        }
        self.stalled = empty;
        Ok(None)
    }
    fn hash_frame(&mut self, now: Instant, id: ConnectionId, frame: &Frame) -> io::Result<()> {
        let peer = self.peers.get_mut(&id).expect("metadata peer");
        let Message::Hashes { request, hashes } = frame.message() else {
            return Err(invalid("hash request rejected"));
        };
        let Some((file, _)) = peer
            .hashes
            .take()
            .filter(|(_, expected)| *expected == request)
        else {
            return Err(invalid("uncorrelated hashes"));
        };
        let info = self.info.as_ref().expect("validated info");
        let length = info.layout().files()[file].length();
        request.verify(length, 512, hashes).map_err(invalid_data)?;
        if !self.missing.remove(&(file, request.index)) {
            // Another peer already supplied this authenticated range.
            return Ok(());
        }
        let count = length.div_ceil(u64::from(info.layout().piece_length())) as u32;
        let used = request.length.min(count - request.index) as usize * 32;
        self.layers
            .entry(request.pieces_root)
            .or_default()
            .insert(request.index, hashes[..used].to_vec());
        self.hash_bytes += used as u64;
        self.idle_deadline = now + METADATA_IDLE_TIMEOUT;
        Ok(())
    }
}
impl Peer {
    fn large(&self) -> bool {
        self.size.is_some_and(|size| size > SMALL_METADATA)
            && self.remote.id_for(b"ut_metadata").is_some()
    }

    fn pipelined(&self) -> bool {
        self.large() && !self.serial
    }

    fn reset_transfer(&mut self) {
        self.bytes = Vec::new();
        self.received = 0;
        self.budget_cap = 0;
        self.budget_paused = false;
        self.requested.clear();
        self.retry.clear();
        self.serial = false;
        self.next_piece = 0;
        self.started = None;
        self.contested = None;
    }

    fn pace_deadline(
        &self,
        now: Instant,
        since: Instant,
        base_received: usize,
        total_deadline: Instant,
    ) -> Option<Instant> {
        let size = self.size? as usize;
        let grace = since + REQUEST_TIMEOUT;
        if now < grace {
            return Some(grace);
        }
        let budget_ms = total_deadline.saturating_duration_since(since).as_millis();
        if budget_ms == 0 {
            return Some(now);
        }
        let left_at_start = size.saturating_sub(base_received) as u128;
        if left_at_start == 0 {
            return None;
        }
        // Allow one request-timeout window of slack for discrete BEP 9 batch
        // delivery so any periodic source on pace for total_deadline survives
        // between batches, while stalled or trickling sources still yield.
        let slack_ms = REQUEST_TIMEOUT.as_millis();
        let elapsed_ms = now
            .saturating_duration_since(since)
            .as_millis()
            .saturating_sub(slack_ms);
        let gained = self.received.saturating_sub(base_received) as u128;
        if gained * budget_ms < left_at_start * elapsed_ms {
            return Some(now);
        }
        let covered_ms = (gained * budget_ms) / left_at_start + slack_ms;
        let next = (since + Duration::from_millis(covered_ms as u64 + 1)).min(total_deadline);
        Some(next.max(grace))
    }

    fn contested_deadline(&self, now: Instant, total_deadline: Instant) -> Option<Instant> {
        if self.budget_paused {
            return None;
        }
        let contested = self.contested.as_ref()?;
        self.pace_deadline(
            now,
            contested.since,
            contested.base_received,
            total_deadline,
        )
    }

    fn off_pace_sole(&self, now: Instant, total_deadline: Instant) -> bool {
        if self.budget_paused {
            return false;
        }
        let Some(started) = self.started else {
            return false;
        };
        self.pace_deadline(now, started.since, started.base_received, total_deadline)
            .is_some_and(|at| now >= at)
    }

    fn next_batch_budget(&self, start: usize, size: u32) -> (usize, usize) {
        if !self.retry.is_empty() {
            return (self.budget_cap, self.budget_cap);
        }
        let window = if self.pipelined() { METADATA_WINDOW } else { 1 };
        let end_piece = (self.next_piece + window.min(self.capacity) as u32)
            .min(size.div_ceil(metadata::PIECE_LENGTH));
        let end =
            start + ((end_piece as usize) * metadata::PIECE_LENGTH as usize).min(size as usize);
        let required = end + 1;
        let max_cap = start + size as usize + 1;
        let preferred = if required <= self.budget_cap {
            self.budget_cap
        } else {
            (2 * self.budget_cap).max(required).min(max_cap)
        };
        (required, preferred)
    }

    fn timeout(&self, fetching: bool) -> Option<Instant> {
        if !fetching {
            return self.hashes.map(|_| self.deadline);
        }
        if self.size.is_none() || self.remote.id_for(b"ut_metadata").is_none() {
            return Some(self.deadline);
        }
        if self.next_piece == 0 || (self.budget_paused && self.requested.is_empty()) {
            return None;
        }
        Some(self.deadline)
    }

    fn request_batch(&mut self, size: u32, ext: u8) -> io::Result<()> {
        // Drain a batch before retrying so a late reject can't cancel a new request.
        if !self.retry.is_empty() && !self.serial {
            self.serial = true;
            self.retry.sort_unstable_by(|a, b| b.cmp(a));
        }
        if let Some(piece) = self.retry.pop() {
            self.requested.push(piece);
        } else {
            let window = if self.pipelined() { METADATA_WINDOW } else { 1 };
            let end = (self.next_piece + window.min(self.capacity) as u32)
                .min(size.div_ceil(metadata::PIECE_LENGTH));
            self.requested.extend(self.next_piece..end);
            self.next_piece = end;
        }
        for i in 0..self.requested.len() {
            let piece = self.requested[i];
            let payload = metadata::Message::new(metadata::Kind::Request { piece }, &[], size)
                .map_err(invalid_data)?
                .encode(extensions::limits())
                .map_err(invalid_data)?;
            self.queue(Message::Extended {
                id: ext,
                payload: &payload,
            })?;
        }
        Ok(())
    }

    fn queue(&mut self, message: Message<'_>) -> io::Result<()> {
        if self.pending.len() >= crate::engine::profile::MAX_REQUEST_QUEUE.max(3) {
            return Err(invalid("metadata output limit"));
        }
        self.pending.push_back(Frame::from_message(
            message,
            crate::engine::profile::MAX_FRAME_LENGTH,
        )?);
        Ok(())
    }
    fn frame<'a>(&mut self, frame: &'a Frame, cap: u32) -> io::Result<Option<(u32, &'a [u8])>> {
        match frame.message() {
            Message::Extended { id: 0, payload } => {
                self.budget.charge(frame.wire_len())?;
                let hello = extension::Handshake::parse(payload, extensions::limits())
                    .map_err(invalid_data)?;
                self.remote.apply(&hello).map_err(invalid_data)?;
                if let Some(endpoint) = &mut self.attachment.endpoint
                    && endpoint.port() == 0
                    && let Some(port) = hello.port().filter(|port| *port != 0)
                {
                    endpoint.set_port(port);
                }
                if let Some(size) = hello.metadata_size() {
                    metadata::piece_range(0, size, cap).map_err(invalid_data)?;
                    if self.size.is_some_and(|old| old != size) {
                        return Err(invalid_data_text("metadata size changed"));
                    }
                    self.size = Some(size);
                }
                if self.next_piece != 0 && self.remote.id_for(b"ut_metadata").is_none() {
                    return Err(invalid_data_text("metadata disabled"));
                }
            }
            Message::Extended {
                id: extensions::METADATA_ID,
                payload,
            } => {
                let message = metadata::Message::parse(payload, extensions::limits(), cap)
                    .map_err(invalid_data)?;
                match message.kind() {
                    metadata::Kind::Data { piece, .. } if !self.requested.is_empty() => {
                        message
                            .validate_size(self.size.expect("requested size"), cap)
                            .map_err(invalid_data)?;
                        if let Some(index) =
                            self.requested.iter().position(|&wanted| wanted == piece)
                        {
                            self.requested.remove(index);
                            return Ok(Some((piece, message.payload())));
                        }
                        self.budget.charge(frame.wire_len())?;
                    }
                    metadata::Kind::Reject { piece }
                        if let Some(index) =
                            self.requested.iter().position(|&wanted| wanted == piece) =>
                    {
                        if !self.pipelined() {
                            return Err(invalid_data_text("metadata request rejected"));
                        }
                        self.requested.remove(index);
                        self.retry.push(piece);
                    }
                    metadata::Kind::Request { piece } => {
                        self.budget.charge(frame.wire_len())?;
                        if let Some(id) = self.remote.id_for(b"ut_metadata") {
                            let payload =
                                metadata::Message::new(metadata::Kind::Reject { piece }, &[], cap)
                                    .map_err(invalid_data)?
                                    .encode(extensions::limits())
                                    .map_err(invalid_data)?;
                            self.queue(Message::Extended {
                                id,
                                payload: &payload,
                            })?;
                        }
                    }
                    _ => self.budget.charge(frame.wire_len())?,
                }
            }
            _ => self.budget.charge(frame.wire_len())?,
        }
        if matches!(
            frame.message(),
            Message::Extended { id: 0, .. }
                | Message::Choke
                | Message::Unchoke
                | Message::Interested
                | Message::NotInterested
                | Message::Bitfield(_)
                | Message::Have(_)
                | Message::HaveAll
                | Message::HaveNone
                | Message::AllowedFast(_)
                | Message::SuggestPiece(_)
                | Message::Port(_)
        ) {
            // Every retained frame has already consumed the bounded unsolicited budget.
            self.replay.push(frame.clone());
        }
        Ok(None)
    }
}
