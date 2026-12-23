//! Clock-driven torrent state. Effects are values; only the shell performs I/O.
mod bitfield;
mod block;
pub(in crate::engine) mod choker;
pub(in crate::engine) mod connection;
mod error;
pub(in crate::engine) mod extensions;
pub(in crate::engine) mod fault;
pub(in crate::engine) mod file_progress;
mod hashes;
mod holepunch;
pub(in crate::engine) mod live;
pub(in crate::engine) mod message;
mod messages;
pub(in crate::engine) mod metadata;
mod observation;
pub(in crate::engine) mod peer;
mod peers;
mod pex;
pub(in crate::engine) mod picker;
mod pieces;
pub(in crate::engine) mod requests;
mod scheduling;
mod uploads;
mod wire;

pub(in crate::engine) use crate::engine::torrent::telemetry::PeerDiagnostics;
use crate::engine::{
    bandwidth,
    bitfield::{clear, has, set},
    network::{IpAddr, SocketAddr},
    profile::Profile,
    selection,
};
use crate::protocol::{
    identity::TorrentIdentity,
    metainfo::OwnedMetainfo,
    peer::{
        Handshake,
        hash::HashRequest,
        message::{BlockRequest, Message},
    },
};
use bitfield::*;
pub(in crate::engine) use block::SharedBlock;
use choker::{Candidate, Choker};
pub(in crate::engine) use connection::ConnectionId;
use connection::UnsolicitedBudget;
use error::*;
pub(in crate::engine) use message::Frame;
pub(in crate::engine) use observation::{Event, Progress, Stall};
use peer::PeerState;
use picker::Picker;
use std::{
    collections::{HashMap, VecDeque},
    fmt, io,
    time::{Duration, Instant},
};

pub(in crate::engine) use crate::engine::settings::TorrentSettings;

pub(in crate::engine) fn swarm_identity(meta: &OwnedMetainfo) -> TorrentIdentity {
    if meta.layers_pending() {
        TorrentIdentity::V1(meta.info_hash().v1().expect("pending hybrid"))
    } else {
        meta.info_hash()
    }
}

/// Capacities are reservations available to this single owner, not remote hints.
pub(in crate::engine) struct Capacity {
    pub(in crate::engine) id: ConnectionId,
    pub(in crate::engine) frames: usize,
    pub(in crate::engine) uploaded: u64,
}
#[derive(Clone, Copy, Default)]
pub(in crate::engine) struct PeerAttachment {
    pub(in crate::engine) endpoint: Option<SocketAddr>,
    pub(in crate::engine) remote: Option<SocketAddr>,
    pub(in crate::engine) observed: Option<SocketAddr>,
    pub(in crate::engine) local_ip: Option<IpAddr>,
    pub(in crate::engine) inbound: bool,
    pub(in crate::engine) web_seed: bool,
}
pub(in crate::engine) enum Input<'a> {
    PeerAttached {
        id: ConnectionId,
        attachment: PeerAttachment,
        replaces: Option<ConnectionId>,
    },
    PeerConnected {
        id: ConnectionId,
        handshake: Handshake,
    },
    PeerClosed {
        id: ConnectionId,
    },
    ConnectFailed {
        addr: SocketAddr,
        punchable: bool,
    },
    PunchContact {
        addr: SocketAddr,
    },
    Frame {
        id: ConnectionId,
        msg: Frame,
    },
    BlocksWritten {
        pieces: &'a [u32],
    },
    HashDone {
        piece: u32,
        ok: bool,
    },
    ReadDone {
        request: BlockRequest,
        block: Option<SharedBlock>,
    },
    LeavesDone {
        id: ConnectionId,
        request: HashRequest,
        leaves: Vec<[u8; 32]>,
    },
    Ready {
        peers: &'a [Capacity],
        writes: usize,
    },
    Flushed,
    Tick,
    Stop,
    TrackerChanged,
    Contacts(Vec<SocketAddr>),
    Settings(TorrentSettings),
    SelectFiles(selection::FileSelection),
    PickingPolicy {
        sequential: bool,
        prioritize_first_last: bool,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine) enum AnnounceEvent {
    Started,
    Completed,
    Stopped,
    Paused,
}
#[derive(Debug)]
pub(in crate::engine) enum Action {
    Send {
        id: ConnectionId,
        msg: Frame,
    },
    SendPiece {
        id: ConnectionId,
        request: BlockRequest,
        block: SharedBlock,
    },
    Disconnect {
        id: ConnectionId,
    },
    Write {
        piece: u32,
        begin: u32,
        block: SharedBlock,
    },
    Hash {
        piece: u32,
    },
    Read {
        request: BlockRequest,
    },
    ReadLeaves {
        id: ConnectionId,
        request: HashRequest,
        piece: u32,
    },
    Discard {
        piece: u32,
    },
    Flush,
    Connect {
        addr: SocketAddr,
    },
    Holepunch {
        addr: SocketAddr,
    },
    Announce {
        event: AnnounceEvent,
    },
    DhtHint {
        addr: SocketAddr,
    },
    PeerHints {
        contacts: Vec<SocketAddr>,
    },
    WakeAt(Instant),
    Completed,
    Stalled(Stall),
    Observed(Event),
    MetadataResolved(OwnedMetainfo),
    MetadataV2(TorrentIdentity, Vec<SocketAddr>),
    MetadataProgress {
        hash_bytes: u64,
        hash_total_bytes: u64,
    },
    Failed(io::Error),
}

struct Read {
    request: BlockRequest,
    result: Option<Option<SharedBlock>>,
}
struct Duplex {
    completion_reported: bool,
    cursor: usize,
}

// Payload-only methods borrow this field independently of peer state. The
// metadata phase is dispatched before any manifest-dependent method is entered.
struct Manifest(Option<OwnedMetainfo>);
impl std::ops::Deref for Manifest {
    type Target = OwnedMetainfo;
    fn deref(&self) -> &Self::Target {
        self.0.as_ref().expect("payload phase")
    }
}
pub(in crate::engine) struct Torrent {
    now: Instant,
    started: bool,
    own_peer_id: Option<[u8; 20]>,
    meta: Manifest,
    metadata: Option<metadata::Fetch>,
    limits: Profile,
    bandwidth: bandwidth::Throttle,
    rate_deadline: Option<Instant>,
    listen_ports: [u16; 2],
    external_addresses: [Option<IpAddr>; 2],
    local_address: Option<IpAddr>,
    dht_ports: Option<[u16; 2]>,
    pex_enabled: bool,
    utp_enabled: bool,
    families: [bool; 2],
    punches: Vec<holepunch::Pending>,
    holepunch_status: crate::engine::torrent::telemetry::HolepunchStatus,
    duplex: Duplex,
    remotes: Vec<PeerState>,
    remote_slots: HashMap<ConnectionId, usize>,
    peer_cursor: usize,
    banned: VecDeque<([u8; 20], Option<IpAddr>, Instant)>,
    dialing: Vec<SocketAddr>,
    turnover_due: Instant,
    useful_at: Instant,
    no_progress_timeout: Option<Duration>,
    stall_reported: bool,
    verified: Vec<u8>,
    verified_count: u32,
    excluded: Vec<u8>,
    selection: Option<selection::FileSelection>,
    wanted_remaining: u32,
    wanted_verified_bytes: u64,
    initial_verified_bytes: u64,
    verified_bytes: u64,
    received_payload_bytes: u64,
    hash_failed_bytes: u64,
    hash_failed_pieces: u64,
    picker: Picker,
    choker: Choker<ConnectionId>,
    choker_dirty: bool,
    request_candidates: Vec<(bool, u32)>,
    request_available: Vec<u8>,
    asked_counts: HashMap<(u32, u32, u32), u16>,
    single_asked: requests::Asked,
    endgame_candidates: Vec<(BlockRequest, ConnectionId, bool)>,
    endgame_peers: Vec<(u64, usize, usize)>,
    endgame_grace: Option<Instant>,
    rescue_due: Option<Instant>,
    write_capacity: usize,
    writing: HashMap<u32, usize>,
    reads: Vec<Read>,
    upload_read_window: usize,
    pipeline_upload_reads: bool,
    leaf_reads: usize,
    hash_files: HashMap<[u8; 32], Vec<usize>>,
    flushing: bool,
    flushed: bool,
    failed: bool,
    actions: Vec<Action>,
    deferred: VecDeque<Event>,
}
impl Torrent {
    pub(in crate::engine) fn set_assembly_budget(
        &mut self,
        budget: std::sync::Arc<crate::engine::storage::assembly::Budget>,
        read_window: usize,
    ) {
        self.upload_read_window = read_window;
        self.pipeline_upload_reads = true;
        self.picker.set_assembly_budget(budget);
    }

    pub(in crate::engine) fn assembly_reservation(
        &self,
        index: u32,
    ) -> Option<std::sync::Arc<crate::engine::storage::assembly::Reservation>> {
        self.picker
            .piece(index)
            .and_then(|piece| piece.assembly.clone())
    }

    /// `seed` is supplied by admission; the core never obtains OS entropy.
    pub(in crate::engine) fn new(
        now: Instant,
        meta: OwnedMetainfo,
        limits: Profile,
        verified: Vec<u8>,
        seed: u64,
        bandwidth: bandwidth::Throttle,
        listen_ports: [u16; 2],
    ) -> io::Result<Self> {
        let source_limit = (u64::from(meta.layout().piece_length())
            .div_ceil(u64::from(crate::engine::profile::BLOCK_LEN))
            + meta.layout().files().len() as u64) as usize;
        let window = peer::MAX_REQUESTS * limits.peers;
        let mut picker = Picker::bounded(window, source_limit, meta.layout(), seed)?;
        picker.restore_missing(meta.layout().piece_count(), &verified);
        let verified_count = verified.iter().map(|b| b.count_ones()).sum();
        let verified_bytes = crate::engine::bitfield::verified_bytes(meta.layout(), &verified);
        let wanted_remaining = meta.layout().piece_count() - verified_count;
        let mut torrent = Self::empty(now, limits, picker, bandwidth, listen_ports);
        if !meta.layers_pending() {
            for (index, file) in meta.layout().files().iter().enumerate() {
                if let Some(root) = file.pieces_root() {
                    torrent.hash_files.entry(root).or_default().push(index);
                }
            }
        }
        torrent.meta = Manifest(Some(meta));
        torrent.excluded = verified.clone();
        torrent.verified = verified;
        torrent.verified_count = verified_count;
        torrent.wanted_remaining = wanted_remaining;
        torrent.verified_bytes = verified_bytes;
        torrent.initial_verified_bytes = verified_bytes;
        torrent.wanted_verified_bytes = verified_bytes;
        Ok(torrent)
    }
    fn empty(
        now: Instant,
        limits: Profile,
        picker: Picker,
        bandwidth: bandwidth::Throttle,
        listen_ports: [u16; 2],
    ) -> Self {
        Self {
            now,
            started: false,
            own_peer_id: None,
            meta: Manifest(None),
            metadata: None,
            limits,
            bandwidth,
            rate_deadline: None,
            listen_ports,
            external_addresses: [None; 2],
            local_address: None,
            dht_ports: None,
            pex_enabled: false,
            utp_enabled: false,
            families: [false; 2],
            punches: Vec::new(),
            holepunch_status: Default::default(),
            duplex: Duplex {
                completion_reported: false,
                cursor: 0,
            },
            remotes: Vec::new(),
            remote_slots: HashMap::new(),
            peer_cursor: 0,
            banned: VecDeque::new(),
            dialing: Vec::new(),
            turnover_due: now,
            useful_at: now,
            no_progress_timeout: None,
            stall_reported: false,
            excluded: Vec::new(),
            verified: Vec::new(),
            verified_count: 0,
            selection: None,
            wanted_remaining: 0,
            wanted_verified_bytes: 0,
            initial_verified_bytes: 0,
            verified_bytes: 0,
            received_payload_bytes: 0,
            hash_failed_bytes: 0,
            hash_failed_pieces: 0,
            picker,
            choker: Choker::new(),
            choker_dirty: true,
            request_candidates: Vec::new(),
            request_available: Vec::new(),
            asked_counts: HashMap::new(),
            single_asked: requests::Asked::default(),
            endgame_candidates: Vec::new(),
            endgame_peers: Vec::new(),
            endgame_grace: None,
            rescue_due: None,
            write_capacity: 0,
            writing: HashMap::new(),
            reads: Vec::new(),
            upload_read_window: crate::engine::profile::MAX_UPLOAD_READS,
            pipeline_upload_reads: false,
            leaf_reads: 0,
            hash_files: HashMap::new(),
            flushing: false,
            flushed: false,
            failed: false,
            actions: Vec::new(),
            deferred: VecDeque::new(),
        }
    }
    pub(in crate::engine) fn handle(&mut self, now: Instant, input: Input<'_>) -> Vec<Action> {
        self.now = now;
        self.actions.clear();
        if matches!(input, Input::Stop) {
            self.picker.clear();
            self.punches.clear();
            for p in &mut self.remotes {
                p.extensions.holepunch.outbound.clear();
            }
            self.failed = true;
            for p in &self.remotes {
                self.actions.push(Action::Disconnect { id: p.connection });
            }
            self.actions.push(Action::Announce {
                event: AnnounceEvent::Stopped,
            });
            return std::mem::take(&mut self.actions);
        }
        if self.failed {
            return Vec::new();
        }
        if let Input::PeerConnected { id, handshake } = &input
            && (!self
                .info_hash()
                .wire_keys()
                .any(|key| key == handshake.info_hash)
                || self.own_peer_id == Some(handshake.peer_id))
        {
            self.actions.push(Action::Disconnect { id: *id });
            return std::mem::take(&mut self.actions);
        }
        let result = if self.metadata.is_some() {
            self.handle_metadata(input)
        } else {
            self.dispatch(input).and_then(|()| self.pump())
        };
        if let Err(error) = result {
            self.failed = true;
            self.picker.clear_all_requests();
            self.actions.push(Action::Failed(error));
        }
        while let Some(event) = self.deferred.pop_front() {
            self.actions.push(Action::Observed(event));
        }
        std::mem::take(&mut self.actions)
    }
    pub(in crate::engine) fn recycle_actions(&mut self, mut actions: Vec<Action>) {
        actions.clear();
        self.actions = actions;
    }
    fn dispatch(&mut self, input: Input<'_>) -> io::Result<()> {
        match input {
            Input::TrackerChanged => {
                assert!(self.meta.is_private());
                self.dialing.clear();
                for position in 0..self.remotes.len() {
                    self.retire_peer(position, io::Error::other("private tracker changed"))?;
                }
            }
            Input::PeerAttached { id, attachment, .. } => self.on_attach(id, attachment)?,
            Input::PeerConnected { id, handshake } => {
                if !self.remote_slots.contains_key(&id) {
                    self.on_attach(id, PeerAttachment::default())?;
                }
                if let Some(event) = self.on_connect(id, handshake)? {
                    self.deferred.push_back(event);
                }
            }
            Input::Frame { id, msg } => {
                if let Some(event) = self.on_frame(id, msg)? {
                    self.deferred.push_back(event);
                }
            }
            Input::PeerClosed { id } => {
                if let Some(event) = self.on_close(id)? {
                    self.deferred.push_back(event);
                }
            }
            Input::LeavesDone {
                id,
                request,
                leaves,
            } => {
                self.leaf_reads -= 1;
                if let Some(&peer) = self.remote_slots.get(&id) {
                    let job = self.remotes[peer].hashes.front().expect("pending leaf job");
                    assert_eq!(job.request, request, "leaf response correlation");
                    let hashes::Work::Leaves {
                        file,
                        started: true,
                        ..
                    } = job.work
                    else {
                        unreachable!("started leaf job")
                    };
                    let response = (!leaves.is_empty())
                        .then(|| hashes::response(&self.meta, file, request, &leaves));
                    self.remotes[peer]
                        .hashes
                        .front_mut()
                        .expect("leaf job")
                        .work = hashes::Work::Reply {
                        hashes: response,
                        charge: 0,
                    };
                    self.remotes[peer].dirty = true;
                }
            }
            Input::Ready { peers, writes } => {
                self.write_capacity = writes.min(
                    self.limits.write_queue_bytes / crate::engine::profile::BLOCK_LEN as usize,
                );
                for capacity in peers {
                    if let Some(&p) = self.remote_slots.get(&capacity.id) {
                        let limit = if self.remotes[p].web_seed {
                            crate::engine::profile::WEB_SEED_MAX_REQUESTS
                        } else {
                            crate::engine::profile::OUTBOUND_QUEUE
                        };
                        self.remotes[p].output_capacity = capacity.frames.min(limit);
                        self.remotes[p].uploaded = capacity.uploaded;
                        self.remotes[p].dirty = true;
                    }
                }
            }
            Input::BlocksWritten { pieces } => {
                for &piece in pieces {
                    let count = self
                        .writing
                        .get_mut(&piece)
                        .ok_or_else(|| invalid("unexpected write completion"))?;
                    *count -= 1;
                    if *count == 0 {
                        self.writing.remove(&piece);
                        if let Some(connection) = self.picker.piece(piece).and_then(|p| p.source)
                            && let Some(&position) = self.remote_slots.get(&connection)
                        {
                            self.release_or_restart_isolated(position, piece)?;
                        }
                    }
                }
                self.mark_all_dirty();
            }
            Input::HashDone { piece, ok } => {
                let event = self.on_hash(piece, ok)?;
                self.deferred.push_back(event);
            }
            Input::ReadDone { request, block } => {
                if block
                    .as_ref()
                    .is_some_and(|b| b.len() != request.length as usize)
                {
                    return Err(invalid("read length mismatch"));
                }
                let read = self
                    .reads
                    .iter_mut()
                    .find(|read| read.request == request)
                    .ok_or_else(|| invalid("unexpected read completion"))?;
                read.result = Some(block);
                self.mark_all_dirty();
            }
            Input::Flushed => {
                if !self.flushing {
                    return Err(invalid("unexpected flush completion"));
                }
                self.flushed = true;
                self.flushing = false;
            }
            Input::Tick => {
                self.rate_deadline = None;
                self.mark_all_dirty();
            }
            Input::Stop => unreachable!("stop handled before dispatch"),
            Input::ConnectFailed { addr, punchable } => {
                self.dialing.retain(|old| *old != addr);
                if punchable {
                    self.request_holepunch(addr);
                }
            }
            Input::PunchContact { addr } => {
                if self.holepunch_enabled() && self.can_punch() && !self.rejects_contact(addr) {
                    self.dialing.push(addr);
                    self.actions.push(Action::Connect { addr });
                }
            }
            Input::Contacts(contacts) => {
                for addr in contacts
                    .into_iter()
                    .take(crate::engine::profile::MAX_QUEUED)
                {
                    if self.can_connect() && !self.rejects_contact(addr) {
                        self.dialing.push(addr);
                        self.actions.push(Action::Connect { addr });
                    }
                }
            }
            Input::Settings(settings) => {
                self.set_pex(settings.pex);
                if !settings.dht {
                    self.dht_ports = None;
                }
                self.picker
                    .set_picking_policy(settings.sequential, settings.prioritize_first_last);
                let selected = selection::FileSelection::from_priorities(
                    self.meta.layout(),
                    &settings.file_priorities,
                )?;
                let previous = self
                    .selection
                    .clone()
                    .unwrap_or_else(|| selection::FileSelection::all(self.meta.layout()));
                if previous.file_priorities() != selected.file_priorities() {
                    if !self.remotes.is_empty()
                        || self.picker.pieces().len() != 0
                        || self.flushing
                        || self.duplex.completion_reported
                    {
                        return Err(invalid("selection requires readmission"));
                    }
                    self.select_files(selected);
                }
                self.mark_all_dirty();
            }
            Input::SelectFiles(selected) => {
                self.select_files_live(selected);
            }
            Input::PickingPolicy {
                sequential,
                prioritize_first_last,
            } => {
                self.picker
                    .set_picking_policy(sequential, prioritize_first_last);
                self.mark_all_dirty();
            }
        }
        Ok(())
    }
    fn pump(&mut self) -> io::Result<()> {
        if !self.started {
            self.started = true;
            self.actions.push(Action::Announce {
                event: AnnounceEvent::Started,
            });
        }
        self.expire_requests()?;
        self.turn_over_peers()?;
        self.expire_holepunches();
        if let Some(upload_slots) = self.limits.upload_slots {
            if self.choker_dirty
                || (!self.remotes.is_empty() && self.choker.due(self.now, self.wanted_complete()))
            {
                let candidates: Vec<_> = self
                    .remotes
                    .iter()
                    .map(|p| Candidate {
                        id: p.connection,
                        eligible: p.established && p.remote_interested && !p.retiring,
                        downloaded: p.download_rate.total(),
                        uploaded: p.uploaded,
                    })
                    .collect();
                self.choker.update(
                    self.now,
                    self.wanted_complete(),
                    upload_slots.min(self.limits.peers),
                    &candidates,
                );
                self.choker_dirty = false;
                self.mark_all_dirty();
            }
        } else {
            self.choker_dirty = false;
        }
        for peer in 0..self.remotes.len() {
            self.remotes[peer].output_blocked = self.remotes[peer].output_capacity == 0;
            self.remotes[peer].upload_granted = if self.limits.upload_slots.is_some() {
                self.choker.granted(self.remotes[peer].connection)
            } else {
                let p = &self.remotes[peer];
                p.established && p.remote_interested && !p.retiring
            };
            if !self.remotes[peer].upload_granted {
                if self.remotes[peer].rejects_requests() {
                    let queued: Vec<_> = self.remotes[peer].uploads.drain(..).collect();
                    self.remotes[peer].rejects.extend(queued);
                } else {
                    self.remotes[peer].uploads.clear();
                }
            }
            self.pump_peer(peer)?;
        }
        self.schedule_requests()?;
        self.picker.finish_assembly_pass();
        self.pump_uploads()?;
        self.pump_hashes()?;
        self.drain_hints();
        if self.wanted_complete()
            && !self.duplex.completion_reported
            && self.remotes.iter().all(|p| {
                p.retiring
                    || !p.established
                    || (!p.interested && !p.send_bitfield && p.pending_have.is_none())
            })
        {
            if self.flushed {
                self.duplex.completion_reported = true;
                if self.initial_verified_bytes < self.meta.layout().total_length()
                    && self.verified_count == self.meta.layout().piece_count()
                {
                    self.actions.push(Action::Announce {
                        event: AnnounceEvent::Completed,
                    });
                }
                self.actions.push(Action::Completed);
            } else if !self.flushing && self.write_capacity > 0 {
                self.write_capacity -= 1;
                self.flushing = true;
                self.actions.push(Action::Flush);
            }
        }
        if !self.wanted_complete()
            && self.remotes.is_empty()
            && self.writing.is_empty()
            && !self.picker.pieces().any(|p| p.hashing)
            && self.picker.stall().is_none()
        {
            self.set_stall(Stall::NoPeers);
        }
        if let Some(Event::Stalled(reason)) = self.picker.notification() {
            self.actions.push(Action::Stalled(reason));
        }
        let at = self
            .picker
            .next_deadline()
            .into_iter()
            .chain(
                self.remotes
                    .iter()
                    .filter(|p| !p.retiring)
                    .flat_map(|p| p.kept.iter().map(|(_, at)| *at)),
            )
            .chain(self.punches.iter().map(|p| p.deadline))
            .chain(
                self.limits
                    .upload_slots
                    .and_then(|_| self.choker.deadline()),
            )
            .chain(self.rate_deadline)
            .chain(self.endgame_grace.filter(|&due| due > self.now))
            .chain((!self.remotes.is_empty()).then_some(self.turnover_due))
            .min();
        if self.rate_waiting() {
            self.useful_at = self.now;
        }
        let idle_at = self
            .no_progress_timeout
            .filter(|_| !self.wanted_complete())
            .map(|timeout| self.useful_at + timeout);
        if idle_at.is_some_and(|at| self.now >= at) && !self.stall_reported {
            self.stall_reported = true;
            self.actions.push(Action::Stalled(Stall::NoProgress));
        }
        if let Some(at) = at
            .into_iter()
            .chain(idle_at.filter(|_| !self.stall_reported))
            .min()
        {
            self.actions.push(Action::WakeAt(at));
        }
        Ok(())
    }
    fn mark_all_dirty(&mut self) {
        for p in &mut self.remotes {
            p.dirty = true;
        }
    }
    fn retire_peer(&mut self, position: usize, reason: io::Error) -> io::Result<()> {
        let p = &mut self.remotes[position];
        if !p.retiring {
            p.retiring = true;
            p.uploads.clear();
            p.upload_granted = false;
            p.retirement_reason = Some(reason);
            self.picker.on_retiring(p.connection);
            self.choker_dirty = true;
            self.actions.push(Action::Disconnect { id: p.connection });
        }
        Ok(())
    }
    pub(in crate::engine) fn set_identity(&mut self, peer_id: [u8; 20]) {
        self.own_peer_id = Some(peer_id);
    }
    pub(in crate::engine) fn has_metadata_peer_capacity(&self) -> bool {
        self.metadata
            .as_ref()
            .is_none_or(|fetch| fetch.has_peer_capacity(self.limits.peers, self.now))
    }
    pub(in crate::engine) fn can_connect(&self) -> bool {
        self.metadata.as_ref().map_or_else(
            || {
                !self.wanted_complete()
                    && self.remotes.len() + self.dialing.len() < self.limits.peers
            },
            |fetch| fetch.can_connect(self.limits.peers, self.now),
        )
    }
    pub(in crate::engine) fn can_punch(&self) -> bool {
        self.metadata.is_none() && self.remotes.len() + self.dialing.len() < self.limits.peers
    }
    pub(in crate::engine) fn set_transport(&mut self, utp: bool, families: [bool; 2]) {
        self.utp_enabled = utp;
        self.families = families;
    }
    fn connected_contact(&self, addr: SocketAddr) -> bool {
        self.remotes.iter().any(|p| {
            p.extensions.pex.endpoint == Some(addr) || p.extensions.pex.observed == Some(addr)
        })
    }
    pub(in crate::engine) fn rejects_contact(&self, addr: SocketAddr) -> bool {
        self.metadata
            .as_ref()
            .is_some_and(|fetch| fetch.rejects_contact(addr))
            || self.ip_banned(addr.ip())
            || self.dialing.contains(&addr)
            || self.connected_contact(addr)
    }
    pub(in crate::engine) fn set_no_progress_timeout(&mut self, timeout: Option<Duration>) {
        self.no_progress_timeout = timeout;
    }
    pub(in crate::engine) fn rate_waiting(&self) -> bool {
        self.rate_deadline.is_some() && !self.remotes.is_empty()
    }
    pub(in crate::engine) fn info_hash(&self) -> TorrentIdentity {
        self.meta.0.as_ref().map_or_else(
            || self.metadata.as_ref().expect("metadata phase").hash,
            |meta| meta.info_hash(),
        )
    }
    pub(in crate::engine) fn piece_map(&self) -> std::sync::Arc<[bool]> {
        (0..self
            .meta
            .0
            .as_ref()
            .map_or(0, |meta| meta.layout().piece_count()))
            .map(|p| self.contains(p))
            .collect()
    }
    pub(in crate::engine) fn upload_reads_in_flight(&self) -> usize {
        self.leaf_reads
            + self
                .reads
                .iter()
                .filter(|read| read.result.is_none())
                .count()
    }
    pub(in crate::engine) fn upload_reads_finished(&self) -> usize {
        self.reads
            .iter()
            .filter(|read| read.result.is_some())
            .count()
    }
    pub(in crate::engine) fn verified_count(&self) -> u32 {
        self.verified_count
    }
    pub(in crate::engine) fn contains(&self, piece: u32) -> bool {
        self.verified
            .get(piece as usize / 8)
            .is_some_and(|byte| byte & (0x80 >> (piece % 8)) != 0)
    }
    pub(in crate::engine) fn set_ports(&mut self, listen: [u16; 2], dht: Option<[u16; 2]>) {
        self.listen_ports = listen;
        self.dht_ports = dht;
    }
    pub(super) fn listen_port_for(&self, address: Option<SocketAddr>) -> u16 {
        self.listen_ports[usize::from(address.is_some_and(|a| a.is_ipv6()))]
    }
    pub(super) fn dht_port_for(&self, address: Option<SocketAddr>) -> Option<u16> {
        let ports = self.dht_ports?;
        Some(ports[usize::from(address.is_some_and(|a| a.is_ipv6()))])
    }
    fn set_pex(&mut self, pex: bool) {
        let pex = pex && !self.meta.is_private();
        if self.pex_enabled != pex {
            for remote in &mut self.remotes {
                remote.extensions.pex.enabled = pex;
                if !pex {
                    remote.extensions.pex.disabled();
                    remote.extensions.holepunch.outbound.clear();
                }
                remote.extensions.handshake_pending = remote.extensions.enabled;
            }
            if !pex {
                self.punches.clear();
            }
        }
        self.pex_enabled = pex;
    }
    pub(in crate::engine) fn charge_received_payload(&mut self, bytes: usize) {
        self.received_payload_bytes += bytes as u64;
    }
}
