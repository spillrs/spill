//! BEP 9 metadata and authenticated BEP 52 piece layers.
use super::*;
use crate::engine::profile::{
    MAX_META, METADATA_IDLE_TIMEOUT, METADATA_TOTAL_TIMEOUT, METADATA_WINDOW, REQUEST_TIMEOUT,
};
use crate::protocol::{
    metainfo::InfoMetainfo,
    peer::{extension, hash::HashRequest, metadata},
};
use std::collections::BTreeMap;

struct Peer {
    attachment: PeerAttachment,
    handshake: Handshake,
    replay: Vec<Frame>,
    v2: bool,
    remote: extension::ExtensionMap,
    budget: UnsolicitedBudget,
    size: Option<u32>,
    requested: VecDeque<(u32, Instant)>,
    hashes: Option<HashRequest>,
    pending: VecDeque<Frame>,
    capacity: usize,
    deadline: Instant,
}

struct Assembly {
    size: u32,
    bytes: Vec<u8>,
    next: u32,
    // Missing blocks already issued, with the number of peers still serving each.
    pending: BTreeMap<u32, usize>,
    contested_until: Option<Instant>,
    received: usize,
    contributor: Option<ConnectionId>,
    mixed: bool,
    exclusive: Option<ConnectionId>,
}

impl Assembly {
    fn next_piece(&mut self, idle: bool) -> Option<u32> {
        let piece = if let Some((&piece, _)) = self.pending.iter().find(|&(_, &n)| n == 0) {
            piece
        } else if self.next < self.size.div_ceil(metadata::PIECE_LENGTH) {
            self.next += 1;
            self.next - 1
        } else if idle {
            // Race the tail rather than waiting for a stalled source to time out.
            *self.pending.keys().next()?
        } else {
            return None;
        };
        *self.pending.entry(piece).or_default() += 1;
        Some(piece)
    }

    fn receive(&mut self, id: ConnectionId, start: usize, piece: u32, data: &[u8]) -> bool {
        self.mixed |= *self.contributor.get_or_insert(id) != id;
        let offset = start + (piece * metadata::PIECE_LENGTH) as usize;
        let end = offset + data.len();
        if end > self.bytes.len() {
            // Grow only to requested blocks, leaving room for the outer dictionary end.
            if end + 1 > self.bytes.capacity() {
                let capacity = (2 * self.bytes.capacity())
                    .max(end + 1)
                    .min(start + self.size as usize + 1);
                self.bytes.reserve_exact(capacity - self.bytes.len());
            }
            self.bytes.resize(end, 0);
        }
        self.bytes[offset..end].copy_from_slice(data);
        self.received += data.len();
        self.received == self.size as usize
    }
}

pub(super) struct Fetch {
    pub(super) hash: TorrentIdentity,
    info: Option<InfoMetainfo>,
    info_prefix: Vec<u8>,
    assembly: Option<Assembly>,
    isolate: bool,
    idle_deadline: Instant,
    total_deadline: Instant,
    require_piece_layers: bool,
    layers: BTreeMap<[u8; 32], BTreeMap<u32, Vec<u8>>>,
    missing: BTreeMap<([u8; 32], u32), u64>,
    hash_bytes: u64,
    hash_total_bytes: u64,
    peers: HashMap<ConnectionId, Peer>,
    attached: HashMap<ConnectionId, PeerAttachment>,
    dialing: Vec<SocketAddr>,
    stalled: bool,
    error: Option<String>,
}
impl Torrent {
    pub(in crate::engine) fn magnet(
        now: Instant,
        hash: TorrentIdentity,
        limits: Profile,
        info_prefix: Vec<u8>,
        require_piece_layers: bool,
        bandwidth: bandwidth::Throttle,
        listen_ports: [u16; 2],
    ) -> io::Result<Self> {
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
            assembly: None,
            isolate: false,
            idle_deadline: now + METADATA_IDLE_TIMEOUT,
            total_deadline: now + METADATA_TOTAL_TIMEOUT,
            require_piece_layers,
            layers: BTreeMap::new(),
            missing: BTreeMap::new(),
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
        fetch.idle_deadline.min(fetch.total_deadline)
    }
    pub(in crate::engine) fn metadata_error(&self) -> Option<&str> {
        self.metadata
            .as_ref()
            .and_then(|fetch| fetch.error.as_deref())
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
        for (id, attachment) in fetch.attached {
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
    fn remove_peer(&mut self, id: ConnectionId) {
        if let Some(peer) = self.peers.remove(&id)
            && let Some(assembly) = &mut self.assembly
        {
            if assembly.exclusive == Some(id) {
                self.assembly = None;
            } else {
                for (piece, _) in peer.requested {
                    *assembly.pending.get_mut(&piece).expect("pending block") -= 1;
                }
            }
        }
    }

    fn receive(
        &mut self,
        now: Instant,
        id: ConnectionId,
        piece: u32,
        data: &[u8],
    ) -> io::Result<()> {
        let start = self.info_prefix.len();
        let assembly = self.assembly.as_mut().expect("requested metadata");
        if assembly.pending.remove(&piece).expect("pending block") > 1 {
            for peer in self.peers.values_mut() {
                peer.requested.retain(|&(other, _)| other != piece);
            }
        }
        self.idle_deadline = now + METADATA_IDLE_TIMEOUT;
        if !assembly.receive(id, start, piece, data) {
            return Ok(());
        }
        let assembly = self.assembly.take().expect("complete metadata");
        if !self.hash.matches_info_bytes(&assembly.bytes[start..]) {
            // BEP 9 authenticates only the whole dictionary. Retry one source
            // at a time rather than blaming the sender of the last block.
            if assembly.mixed {
                self.isolate = true;
                self.error = Some("metadata info hash mismatch".into());
                return Ok(());
            }
            return Err(invalid_data_text("metadata info hash mismatch"));
        }
        let info = crate::engine::profile::parse_info(assembly.bytes, start)?;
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
        self.hash = known;
        if known.v2().is_some() && (self.require_piece_layers || known.v1().is_none()) {
            let piece_length = u64::from(info.layout().piece_length());
            for file in info
                .layout()
                .files()
                .iter()
                .filter(|f| f.length() > piece_length)
            {
                let root = file.pieces_root().expect("v2 file root");
                if self.missing.contains_key(&(root, 0)) {
                    continue;
                }
                let count = file.length().div_ceil(piece_length);
                self.hash_total_bytes += count * 32;
                for index in (0..count as u32).step_by(512) {
                    self.missing.insert((root, index), file.length());
                }
            }
        }
        self.info = Some(info);
        Ok(())
    }

    fn select_sources(&mut self, now: Instant) {
        // Prefer agreement, then the candidate with the least left to fetch.
        let Some((id, size)) = self
            .peers
            .iter()
            .filter_map(|(&id, peer)| peer.advertised().map(|size| (id, size)))
            .min_by_key(|&(_, size)| {
                let support = self
                    .peers
                    .values()
                    .filter(|p| p.advertised() == Some(size))
                    .count();
                let current = self.assembly.as_ref().filter(|a| a.size == size);
                let left = size as usize - current.map_or(0, |a| a.received);
                (std::cmp::Reverse(support), left, current.is_none())
            })
        else {
            return;
        };
        if self.assembly.as_ref().is_none_or(|a| a.size != size) {
            for peer in self.peers.values_mut() {
                peer.requested.clear();
            }
            self.assembly = Some(Assembly {
                size,
                bytes: self.info_prefix.clone(),
                next: 0,
                pending: BTreeMap::new(),
                contested_until: None,
                received: 0,
                contributor: None,
                mixed: false,
                exclusive: self.isolate.then_some(id),
            });
        }
        let assembly = self.assembly.as_mut().expect("selected size");
        if self
            .peers
            .values()
            .filter_map(Peer::advertised)
            .any(|s| s != size)
        {
            // Even a steady trickle of unverified blocks must leave time for another size.
            assembly
                .contested_until
                .get_or_insert(now + (self.total_deadline - now) / 2);
        } else {
            assembly.contested_until = None;
        }
    }

    fn timeout(&self, peer: &Peer) -> Option<Instant> {
        if self.info.is_some() {
            return peer.hashes.map(|_| peer.deadline);
        }
        if peer.advertised().is_none() {
            return Some(peer.deadline);
        }
        let &(_, sent_at) = peer.requested.front()?;
        let deadline = sent_at + REQUEST_TIMEOUT;
        let assembly = self.assembly.as_ref().expect("requested metadata");
        let Some(until) = assembly.contested_until else {
            return Some(deadline);
        };
        // Leave half the remaining idle window for the next size. Anchor it to
        // the request so unrelated traffic cannot postpone the handoff.
        let idle = sent_at + (self.idle_deadline - sent_at) / 2;
        Some(deadline.min(until).min(idle))
    }

    pub(super) fn has_peer(&self, id: ConnectionId) -> bool {
        self.attached.contains_key(&id) || self.peers.contains_key(&id)
    }
    pub(super) fn has_peer_capacity(&self, max: usize) -> bool {
        self.peers.len() + self.attached.len() < max.min(crate::engine::profile::METADATA_PEERS)
    }
    pub(super) fn can_connect(&self, max: usize) -> bool {
        self.has_peer_capacity(max)
            && self.dialing.len() < max.min(crate::engine::profile::METADATA_DIALS)
    }
    pub(super) fn rejects_contact(&self, addr: SocketAddr) -> bool {
        self.dialing.contains(&addr)
            || self.attached.values().any(|a| a.endpoint == Some(addr))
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
            Input::PeerAttached { id, attachment } => {
                if let Some(addr) = attachment.endpoint {
                    self.dialing.retain(|old| *old != addr);
                }
                if !self.has_peer_capacity(profile.peers) {
                    actions.push(Action::Disconnect { id });
                } else {
                    self.attached.insert(id, attachment);
                }
            }
            Input::PeerConnected { id, handshake } => {
                let attached = self.attached.remove(&id);
                let attachment = attached.unwrap_or_default();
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
                        requested: VecDeque::new(),
                        hashes: None,
                        pending: VecDeque::new(),
                        capacity: 0,
                        deadline: now + crate::engine::profile::METADATA_ADVERTISE_TIMEOUT,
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
                self.remove_peer(id);
                self.attached.remove(&id);
            }
            Input::Frame { id, msg } => {
                if let Some(peer) = self.peers.get_mut(&id) {
                    let result = if self.info.is_some()
                        && matches!(
                            msg.message(),
                            Message::Hashes { .. } | Message::HashReject(_)
                        ) {
                        self.hash_frame(now, id, &msg)
                    } else {
                        let cap = (MAX_META - self.info_prefix.len() - 1) as u32;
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
                        self.remove_peer(id);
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
                    if self.can_connect(profile.peers) && !self.rejects_contact(addr) {
                        self.dialing.push(addr);
                        actions.push(Action::Connect { addr });
                    }
                }
            }
            Input::ConnectFailed { addr, .. } => self.dialing.retain(|old| *old != addr),
            _ => {}
        }
        let mut expired = Vec::new();
        for (&id, peer) in &self.peers {
            if self.timeout(peer).is_some_and(|at| now >= at) {
                self.error = Some(
                    if peer.requested.is_empty() && peer.hashes.is_none() {
                        "metadata peer advertisement timeout"
                    } else {
                        "metadata peer request timeout"
                    }
                    .into(),
                );
                expired.push(id);
            }
        }
        for id in expired {
            self.remove_peer(id);
            actions.push(Action::Disconnect { id });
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
                return info.complete(&layers).map(Some).map_err(invalid_data);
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
                let work = self.missing.iter().find(|&(key, _)| {
                    !self.peers.values().any(|peer| {
                        peer.hashes
                            .is_some_and(|r| (r.pieces_root, r.index) == *key)
                    })
                });
                let request = if let Some((&(root, index), &length)) = work {
                    let count = length.div_ceil(u64::from(piece_length)) as u32;
                    let width = (count - index).next_power_of_two().min(512);
                    let blocks = length.div_ceil(crate::protocol::merkle::BLOCK_LENGTH as u64);
                    let height = u64::BITS - (blocks - 1).leading_zeros();
                    let base_layer =
                        (piece_length / crate::protocol::merkle::BLOCK_LENGTH as u32).ilog2();
                    let request = HashRequest {
                        pieces_root: root,
                        base_layer,
                        index,
                        length: width.max(2),
                        proof_layers: height - base_layer - 1,
                    };
                    request
                        .validate(length, 512)
                        .expect("constructed hash request geometry");
                    request
                } else {
                    let Some((request, _)) = self
                        .peers
                        .values()
                        .filter_map(|peer| peer.hashes.map(|request| (request, peer.deadline)))
                        .filter(|(request, _)| {
                            self.missing
                                .contains_key(&(request.pieces_root, request.index))
                                && self
                                    .peers
                                    .values()
                                    .filter(|peer| peer.hashes == Some(*request))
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
                peer.hashes = Some(request);
                peer.deadline = now + crate::engine::profile::REQUEST_TIMEOUT;
            }
        } else {
            self.select_sources(now);
        }
        for (&id, peer) in &mut self.peers {
            while peer.capacity > 0 {
                let msg = if let Some(msg) = peer.pending.pop_front() {
                    msg
                } else if let Some(assembly) = &mut self.assembly
                    && peer.size == Some(assembly.size)
                    && assembly.exclusive.is_none_or(|owner| owner == id)
                    && peer.requested.len() < METADATA_WINDOW
                    && let Some(ext) = peer.remote.id_for(b"ut_metadata")
                    && let Some(piece) = assembly.next_piece(peer.requested.is_empty())
                {
                    let payload = metadata::Message::new(
                        metadata::Kind::Request { piece },
                        &[],
                        assembly.size,
                    )
                    .map_err(invalid_data)?
                    .encode(extensions::limits())
                    .map_err(invalid_data)?;
                    peer.requested.push_back((piece, now));
                    Frame::from_message(
                        Message::Extended {
                            id: ext,
                            payload: &payload,
                        },
                        crate::engine::profile::MAX_FRAME_LENGTH,
                    )?
                } else {
                    break;
                };
                peer.capacity -= 1;
                actions.push(Action::Send { id, msg });
            }
        }
        if let Some(at) = self
            .peers
            .values()
            .filter_map(|peer| self.timeout(peer))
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
        if !peer.v2 || peer.hashes != Some(request) {
            return Err(invalid("uncorrelated hashes"));
        }
        peer.hashes = None;
        let key = (request.pieces_root, request.index);
        let Some(&length) = self.missing.get(&key) else {
            // Another peer already supplied this authenticated range.
            return Ok(());
        };
        request.verify(length, 512, hashes).map_err(invalid_data)?;
        let info = self.info.as_ref().expect("validated info");
        let count = length.div_ceil(u64::from(info.layout().piece_length())) as u32;
        let used = request.length.min(count - request.index) as usize * 32;
        self.missing.remove(&key);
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
    fn advertised(&self) -> Option<u32> {
        self.remote.id_for(b"ut_metadata")?;
        self.size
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
                if !self.requested.is_empty() && self.remote.id_for(b"ut_metadata").is_none() {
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
                    metadata::Kind::Data { piece, .. }
                        if let Some(index) = self
                            .requested
                            .iter()
                            .position(|&(wanted, _)| wanted == piece) =>
                    {
                        message
                            .validate_size(self.size.expect("requested size"), cap)
                            .map_err(invalid_data)?;
                        self.requested.remove(index);
                        return Ok(Some((piece, message.payload())));
                    }
                    metadata::Kind::Reject { piece }
                        if self.requested.iter().any(|&(wanted, _)| wanted == piece) =>
                    {
                        return Err(invalid_data_text("metadata request rejected"));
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
