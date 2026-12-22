//! Bounded peer transport, not a BitTorrent peer handler. Caller supplies
//! already-connected sockets; dialing/listening/destination policy remain outside
//! this module. No requests, choking, availability, extension negotiation or
//! storage writes are authorized by transport success.

use crate::engine::transfer_stats::PayloadWrites;
use fault::*;
use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    io,
    sync::Arc,
    time::Duration,
};

use crate::protocol::peer::{HANDSHAKE_LEN, Handshake, message::Message};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::{Notify, Semaphore, mpsc, watch},
    task::{AbortHandle, Id, JoinError, JoinSet},
    time::{Instant, timeout_at},
};
use tracing::Instrument;

pub(in crate::engine) mod encryption;
pub(in crate::engine) mod fault;
mod transport;
use transport::*;

pub(in crate::engine) use crate::engine::core::{ConnectionId, Frame};

pub(in crate::engine) enum Outbound {
    Encoded(Vec<u8>),
    Piece {
        header: [u8; 13],
        block: crate::engine::core::SharedBlock,
    },
}
impl From<Vec<u8>> for Outbound {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Encoded(bytes)
    }
}
impl Outbound {
    pub(in crate::engine) fn header(&self) -> &[u8] {
        match self {
            Self::Encoded(bytes) => bytes,
            Self::Piece { header, .. } => header,
        }
    }
    pub(in crate::engine) fn payload(&self) -> &[u8] {
        match self {
            Self::Encoded(_) => &[],
            Self::Piece { block, .. } => block,
        }
    }
    pub(in crate::engine) fn len(&self) -> usize {
        self.header().len() + self.payload().len()
    }
    pub(in crate::engine) fn message(&self, limit: u32) -> io::Result<Message<'_>> {
        match self {
            Self::Encoded(bytes) => Message::decode(bytes, limit)
                .map(|(m, _)| m)
                .map_err(invalid_message),
            Self::Piece { header, block } => Ok(Message::Piece {
                index: u32::from_be_bytes(header[5..9].try_into().expect("piece index")),
                begin: u32::from_be_bytes(header[9..13].try_into().expect("piece begin")),
                block,
            }),
        }
    }
    pub(in crate::engine) fn payload_start(&self) -> usize {
        match self.message(u32::MAX) {
            Ok(Message::Piece { block, .. }) => self.len() - block.len(),
            _ => self.len(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::engine) enum Role {
    Outbound(
        [u8; 20],
        Option<crate::protocol::peer::mse::Methods>,
        std::net::SocketAddr,
    ),
    Inbound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine) enum Transport {
    Tcp,
    Utp,
}
impl Transport {
    pub(in crate::engine) fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Utp => "utp",
        }
    }
}

pub(in crate::engine) enum Stream {
    Tcp(TcpStream),
    Utp(crate::engine::session::utp::Stream),
}
impl Stream {
    pub(in crate::engine) fn peer_addr(&self) -> io::Result<std::net::SocketAddr> {
        match self {
            Self::Tcp(s) => s.peer_addr().map_err(socket_failure),
            Self::Utp(s) => Ok(s.peer_addr()),
        }
    }
    pub(in crate::engine) fn transport(&self) -> Transport {
        match self {
            Self::Tcp(_) => Transport::Tcp,
            Self::Utp(_) => Transport::Utp,
        }
    }
}
pub(in crate::engine) enum PeerSocket {
    Connected(Stream, Role, Option<Prepared>),
    WebSeed(Box<crate::engine::webseed::Seed>),
}
pub(in crate::engine) struct Prepared {
    pub(in crate::engine) negotiated: Option<Box<crate::protocol::peer::mse::Negotiated>>,
    pub(in crate::engine) deadline: Instant,
}
struct HandshakeStart {
    role: Role,
    deadline: Instant,
    negotiated: Option<Box<crate::protocol::peer::mse::Negotiated>>,
}

#[derive(Debug)]
pub(in crate::engine) enum PeerEvent {
    MseNegotiated {
        connection: ConnectionId,
    },
    Handshake {
        connection: ConnectionId,
        reserved: [u8; 8],
        peer_id: [u8; 20],
        info_hash: [u8; 20],
        encryption: Option<crate::protocol::peer::mse::Method>,
    },
    Frame {
        connection: ConnectionId,
        frame: Frame,
    },
    /// Clean EOF at a frame boundary is Ok; truncated frames/deadlines are errors.
    /// Closure acknowledgement is emitted only after task join, even
    /// when a clean close was previously queued. Task failure/disconnect may
    /// overtake buffered events; ignore traffic for IDs already closed by the
    /// scheduling owner. IDs are never reused.
    Closed {
        connection: ConnectionId,
        result: io::Result<()>,
    },
}

struct SocketContext {
    incoming: Arc<std::sync::Mutex<crate::engine::session::incoming::Incoming>>,
    bandwidth: crate::engine::bandwidth::Throttle,
    read_pause: watch::Receiver<bool>,
    local: Handshake,
    identity: crate::protocol::identity::TorrentIdentity,
    written: Arc<PayloadWrites>,
    capacity_changed: Arc<Notify>,
}

struct Entry {
    written: Arc<PayloadWrites>,
    commands: mpsc::Sender<Outbound>,
    capacity: usize,
    uploaded: u64,
    connected: bool,
    encryption: Option<crate::protocol::peer::mse::Method>,
    abort: AbortHandle,
    disconnecting: bool,
    closed: Option<io::Result<()>>,
}
impl Entry {
    fn send(&mut self, frame: Outbound) -> io::Result<()> {
        if self.disconnecting {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "peer disconnecting",
            ));
        }
        match self.commands.try_send(frame) {
            Ok(()) => {
                assert!(self.capacity > 0, "core peer capacity grant");
                self.capacity -= 1;
                Ok(())
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(io::Error::new(io::ErrorKind::BrokenPipe, "peer closed"))
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                unreachable!("core peer queue reservation");
            }
        }
    }
}
// Both variants share the peer-count ceiling; no separate result backlog.
enum Finished {
    Task(ConnectionId, Option<JoinError>),
    Closed(ConnectionId, io::Result<()>),
}

struct PendingSocket {
    connection: ConnectionId,
    socket: PeerSocket,
    replaces: Option<ConnectionId>,
}

pub(in crate::engine) struct Peers {
    peer_slots: Arc<Semaphore>,
    incoming: Arc<std::sync::Mutex<crate::engine::session::incoming::Incoming>>,
    bandwidth: crate::engine::bandwidth::Throttle,
    read_pause: watch::Sender<bool>,
    capacity_changed: Arc<Notify>,
    local: Handshake,
    identity: crate::protocol::identity::TorrentIdentity,
    written: Arc<PayloadWrites>,
    limits: crate::engine::profile::Profile,
    next_id: u64,
    entries: HashMap<ConnectionId, Entry>,
    tasks: JoinSet<ConnectionId>,
    pending: Option<PendingSocket>,
    events_tx: mpsc::Sender<PeerEvent>,
    events: mpsc::Receiver<PeerEvent>,
    failure: Option<io::Error>,
    // Task(_, None) acknowledges explicit disconnect racing normal completion.
    // All joined task/closure outcomes retain the same connection-count slot.
    finished_errors: VecDeque<Finished>,
}
impl Peers {
    pub(in crate::engine) fn new(
        identity: crate::protocol::identity::TorrentIdentity,
        upgrade: bool,
        peer_id: [u8; 20],
        limits: crate::engine::profile::Profile,
        capacity_changed: Arc<Notify>,
        network: &crate::engine::torrent::Network,
        bandwidth: crate::engine::bandwidth::Throttle,
    ) -> io::Result<Self> {
        let (events_tx, events) = mpsc::channel(crate::engine::profile::EVENT_QUEUE);
        Ok(Self {
            peer_slots: network.peer_slots.clone(),
            incoming: network.incoming.clone(),
            bandwidth,
            read_pause: watch::channel(false).0,
            capacity_changed,
            // The scheduling owners implement BEP 10 and BEP 9.
            local: Handshake {
                reserved: {
                    let mut reserved = crate::engine::core::extensions::RESERVED;
                    if upgrade {
                        reserved[7] |= 0x10;
                    }
                    reserved
                },
                info_hash: identity.wire_key(),
                peer_id,
            },
            identity,
            limits,
            written: Arc::new(PayloadWrites::default()),
            next_id: 0,
            entries: HashMap::new(),
            tasks: JoinSet::new(),
            pending: None,
            events_tx,
            events,
            failure: None,
            finished_errors: VecDeque::new(),
        })
    }

    pub(in crate::engine) fn has_session_capacity(&self) -> bool {
        self.peer_slots.available_permits() != 0
    }

    pub(in crate::engine) fn set_dht_enabled(&mut self, enabled: bool) {
        if enabled {
            self.local.reserved[7] |= 0x01;
        } else {
            self.local.reserved[7] &= !0x01;
        }
    }

    pub(in crate::engine) fn attach_socket(
        &mut self,
        socket: PeerSocket,
        replaces: Option<ConnectionId>,
    ) -> io::Result<ConnectionId> {
        self.reap_ready();
        if self.pending.is_some()
            || self.tasks.len() + self.finished_errors.len() > self.limits.peers
        {
            return Err(busy("peer replacement pending"));
        }
        let connection = ConnectionId(self.next_id);
        self.next_id += 1;
        if replaces.is_some() || self.tasks.len() + self.finished_errors.len() >= self.limits.peers
        {
            // The core rejects this candidate or evicts an incumbent. Do not
            // start its task until that incumbent's closure has been consumed.
            self.pending = Some(PendingSocket {
                connection,
                socket,
                replaces,
            });
        } else {
            self.start_socket(connection, socket)?;
        }
        Ok(connection)
    }
    fn start_socket(&mut self, connection: ConnectionId, socket: PeerSocket) -> io::Result<()> {
        assert!(
            self.tasks.len() < self.limits.peers,
            "peer task reservation"
        );
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| invalid("Tokio runtime required"))?;
        let deadline = Instant::now() + crate::engine::profile::HANDSHAKE_TIMEOUT;
        let permit = if matches!(&socket, PeerSocket::Connected(..)) {
            Some(
                self.peer_slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| busy("session peer limit"))?,
            )
        } else {
            None
        };
        let queue = if matches!(socket, PeerSocket::WebSeed(_)) {
            crate::engine::profile::WEB_SEED_MAX_REQUESTS
        } else {
            crate::engine::profile::OUTBOUND_QUEUE
        };
        let (commands, receiver) = mpsc::channel(queue);
        let events = self.events_tx.clone();
        let written = Arc::new(PayloadWrites::child(self.written.clone()));
        let context = SocketContext {
            incoming: self.incoming.clone(),
            bandwidth: self.bandwidth.clone(),
            read_pause: self.read_pause.subscribe(),
            local: self.local.clone(),
            identity: self.identity,
            written: written.clone(),
            capacity_changed: self.capacity_changed.clone(),
        };
        let abort = self.tasks.spawn_on(
            async move {
                // The socket and both loop futures drop before waiting to report exit.
                let result = match socket {
                    PeerSocket::Connected(socket, role, prepared) => {
                        let Prepared {
                            negotiated,
                            deadline,
                        } = prepared.unwrap_or(Prepared {
                            negotiated: None,
                            deadline,
                        });
                        run_socket(
                            socket,
                            HandshakeStart {
                                role,
                                deadline,
                                negotiated,
                            },
                            context,
                            connection,
                            receiver,
                            &events,
                        )
                        .await
                    }
                    PeerSocket::WebSeed(seed) => {
                        let result = seed
                            .run(connection, receiver, &events, &context.capacity_changed)
                            .await;
                        if let Err(error) = &result {
                            tracing::debug!(?connection, kind = ?error.kind(), %error, "web_seed_failed");
                        }
                        result
                    }
                };
                drop(permit);
                tracing::trace!(?connection,error_kind=?result.as_ref().err().map(|e|e.kind()),error=%result.as_ref().err().map(ToString::to_string).unwrap_or_default(),"peer_transport_finished");
                let result = result.map_err(socket_failure);
                let _ = events.send(PeerEvent::Closed { connection, result }).await;
                connection
            }
            .instrument(tracing::debug_span!("peer", ?connection)),
            &runtime,
        );
        self.entries.insert(
            connection,
            Entry {
                written,
                commands,
                capacity: 0,
                uploaded: 0,
                connected: false,
                encryption: None,
                abort,
                disconnecting: false,
                closed: None,
            },
        );
        Ok(())
    }

    pub(in crate::engine) fn send(
        &mut self,
        connection: ConnectionId,
        frame: Frame,
    ) -> io::Result<()> {
        let entry = self
            .entries
            .get_mut(&connection)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown peer"))?;
        entry.send(Outbound::Encoded(Arc::unwrap_or_clone(frame.bytes)))
    }

    pub(in crate::engine) fn send_piece(
        &mut self,
        connection: ConnectionId,
        index: u32,
        begin: u32,
        block: crate::engine::core::SharedBlock,
    ) -> io::Result<()> {
        let entry = self
            .entries
            .get_mut(&connection)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown peer"))?;
        let mut header = [0; 13];
        header[..4].copy_from_slice(&((block.len() + 9) as u32).to_be_bytes());
        header[4] = 7;
        header[5..9].copy_from_slice(&index.to_be_bytes());
        header[9..13].copy_from_slice(&begin.to_be_bytes());
        entry.send(Outbound::Piece { header, block })
    }

    pub(in crate::engine) fn disconnect(&mut self, connection: ConnectionId) -> io::Result<()> {
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| pending.connection == connection)
        {
            self.pending = None;
            self.finished_errors
                .push_back(Finished::Task(connection, None));
            return Ok(());
        }
        let entry = self
            .entries
            .get_mut(&connection)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown peer"))?;
        entry.disconnecting = true;
        entry.abort.abort();
        Ok(())
    }

    /// Pause at frame boundaries without canceling a partially read frame.
    /// One in-flight frame per socket and the event queue remain transport-bounded.
    pub(in crate::engine) fn pause_reads(&self, paused: bool) {
        self.read_pause.send_if_modified(|old| {
            if *old == paused {
                false
            } else {
                *old = paused;
                true
            }
        });
    }
    pub(in crate::engine) fn encryption(&self, connection: ConnectionId) -> Option<&'static str> {
        // Core observations can outlive joined I/O until the closure is consumed.
        self.entries
            .get(&connection)
            .and_then(|entry| entry.encryption)
            .map(|method| match method {
                crate::protocol::peer::mse::Method::Rc4 => "rc4",
                crate::protocol::peer::mse::Method::Plaintext => "plaintext",
            })
    }
    pub(in crate::engine) fn handshake_received(
        &mut self,
        connection: ConnectionId,
        encryption: Option<crate::protocol::peer::mse::Method>,
    ) {
        if let Some(entry) = self.entries.get_mut(&connection) {
            entry.connected = true;
            entry.encryption = encryption;
            tracing::trace!(?connection, ?encryption, "peer_handshake_received");
            self.capacity_changed.notify_one();
        }
    }
    pub(in crate::engine) fn set_identity(
        &mut self,
        identity: crate::protocol::identity::TorrentIdentity,
        upgrade: bool,
    ) {
        self.identity = identity;
        self.local.info_hash = identity.wire_key();
        if upgrade {
            self.local.reserved[7] |= 0x10;
        } else {
            self.local.reserved[7] &= !0x10;
        }
    }
    pub(in crate::engine) fn promote(
        &mut self,
        identity: crate::protocol::identity::TorrentIdentity,
        upgrade: bool,
    ) {
        self.set_identity(identity, upgrade);
        for entry in self.entries.values_mut() {
            entry.capacity = 0;
        }
        self.capacity_changed.notify_one();
    }
    /// Report only changes since the previous grant, net of our own sends.
    pub(in crate::engine) fn capacity_changes(
        &mut self,
        changes: &mut Vec<crate::engine::core::Capacity>,
    ) {
        for (&id, entry) in &mut self.entries {
            // The core creates metadata peer state on the handshake, not attach.
            // Do not lose its initial capacity grant before that state exists.
            if !entry.connected {
                continue;
            }
            let frames = if entry.disconnecting || entry.commands.is_closed() {
                0
            } else {
                entry.commands.capacity()
            };
            let uploaded = entry.written.snapshot();
            if frames != entry.capacity || uploaded != entry.uploaded {
                entry.capacity = frames;
                entry.uploaded = uploaded;
                changes.push(crate::engine::core::Capacity {
                    id,
                    frames,
                    uploaded,
                });
            }
        }
    }
    pub(in crate::engine) fn upload_counter(&self) -> Arc<PayloadWrites> {
        self.written.clone()
    }
    pub(in crate::engine) fn has_work(&self) -> bool {
        !self.tasks.is_empty()
            || self.pending.is_some()
            || !self.events.is_empty()
            || !self.finished_errors.is_empty()
    }

    fn joined(&mut self, result: Result<(Id, ConnectionId), JoinError>) {
        match result {
            Ok((_, connection)) => {
                let entry = self.entries.remove(&connection).expect("tracked peer task");
                tracing::trace!(
                    ?connection,
                    reason = if entry.disconnecting {
                        "disconnect_requested"
                    } else {
                        "transport_finished"
                    },
                    "peer_transport_joined"
                );
                if entry.disconnecting {
                    self.finished_errors
                        .push_back(Finished::Task(connection, None));
                } else if let Some(result) = entry.closed {
                    self.finished_errors
                        .push_back(Finished::Closed(connection, result));
                }
                // Otherwise the real Closed remains in the event queue and is
                // safe to deliver now that this task has actually joined.
            }
            Err(error) => {
                let task_id = error.id();
                let connection = self
                    .entries
                    .iter()
                    .find_map(|(id, entry)| (entry.abort.id() == task_id).then_some(*id))
                    .expect("tracked peer task");
                tracing::trace!(
                    ?connection,
                    reason = if error.is_cancelled() {
                        "cancelled"
                    } else {
                        "task_failed"
                    },
                    "peer_transport_joined"
                );
                self.entries.remove(&connection);
                self.finished_errors
                    .push_back(Finished::Task(connection, Some(error)));
            }
        }
    }
    fn reap_ready(&mut self) {
        while let Some(result) = self.tasks.try_join_next_with_id() {
            self.joined(result);
        }
    }

    pub(in crate::engine) async fn next(&mut self) -> Option<PeerEvent> {
        loop {
            self.reap_ready();
            if let Some(finished) = self.finished_errors.pop_front() {
                let (connection, result) = match finished {
                    Finished::Closed(connection, result) => (connection, result),
                    Finished::Task(connection, error) => {
                        let failure = match error {
                            Some(error) if !error.is_cancelled() => task_failed(error),
                            _ => socket_failure(io::Error::new(
                                io::ErrorKind::Interrupted,
                                "peer disconnected",
                            )),
                        };
                        (connection, Err(failure))
                    }
                };
                return Some(PeerEvent::Closed { connection, result });
            }
            if self.tasks.len() < self.limits.peers
                && self.pending.as_ref().is_some_and(|pending| {
                    pending
                        .replaces
                        .is_none_or(|id| !self.entries.contains_key(&id))
                })
                && let Some(PendingSocket {
                    connection, socket, ..
                }) = self.pending.take()
                && let Err(error) = self.start_socket(connection, socket)
            {
                return Some(PeerEvent::Closed {
                    connection,
                    result: Err(error),
                });
            }
            let event = if self.tasks.is_empty() {
                self.events.try_recv().ok()?
            } else {
                tokio::select! {
                    event = self.events.recv() => event?,
                    joined = self.tasks.join_next_with_id() => {
                        self.joined(joined.expect("nonempty task set"));
                        continue;
                    }
                }
            };
            let connection = match &event {
                PeerEvent::MseNegotiated { connection }
                | PeerEvent::Handshake { connection, .. }
                | PeerEvent::Frame { connection, .. }
                | PeerEvent::Closed { connection, .. } => *connection,
            };
            // Retain a consumed natural result until the reporting task joins.
            // Cancellation of next() cannot lose it or release the peer slot.
            // Explicit disconnect still wins over a queued natural result.
            if let Some(entry) = self.entries.get_mut(&connection) {
                if entry.disconnecting {
                    continue;
                }
                if let PeerEvent::Closed { result, .. } = event {
                    entry.closed = Some(result);
                    continue;
                }
            }
            return Some(event);
        }
    }

    pub(in crate::engine) async fn cancel_and_join(&mut self) -> io::Result<()> {
        self.pending = None;
        self.tasks.abort_all();
        // Retain failures in the owner across canceled barrier waits.
        while let Some(result) = self.tasks.join_next_with_id().await {
            let connection = match &result {
                Ok((_, connection)) => Some(*connection),
                Err(error) => self.entries.iter().find_map(|(connection, entry)| {
                    (entry.abort.id() == error.id()).then_some(*connection)
                }),
            };
            if let Some(connection) = connection {
                tracing::trace!(
                    ?connection,
                    reason = "owner_shutdown",
                    "peer_transport_joined"
                );
            }
            if let Err(error) = result
                && !error.is_cancelled()
            {
                self.failure.get_or_insert_with(|| task_failed(error));
            }
        }
        self.entries.clear();
        for finished in self.finished_errors.drain(..) {
            if let Finished::Task(_, Some(error)) = finished
                && !error.is_cancelled()
            {
                self.failure.get_or_insert_with(|| task_failed(error));
            }
        }
        while self.events.try_recv().is_ok() {}
        self.failure.take().map_or(Ok(()), Err)
    }
}
