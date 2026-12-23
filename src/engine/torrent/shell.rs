//! Transport/storage adapter. All protocol and scheduling choices belong to core.
use crate::engine::{
    core::fault::is_local,
    core::{self, Action, Capacity, ConnectionId, Event, Input, Torrent},
    peer_io::{PeerEvent, PeerSocket, Peers, Role},
    profile::Profile,
    storage::writer::{Output, Writer},
};
use crate::protocol::{identity::TorrentIdentity, metainfo::OwnedMetainfo, peer::Handshake};
use std::{collections::VecDeque, io, sync::Arc};
use tokio::{sync::Notify, time::Instant};

pub(in crate::engine) struct Shell {
    core: Torrent,
    peers: Peers,
    writer: Option<Writer>,
    capacity_changed: Arc<Notify>,
    ready: Vec<Capacity>,
    writes: usize,
    assembly_changes: Option<tokio::sync::watch::Receiver<()>>,
    metadata_budget_changes: Option<tokio::sync::watch::Receiver<()>>,
    events: VecDeque<Event>,
    metadata: Option<OwnedMetainfo>,
    metadata_progress: Option<(u64, u64)>,
    pub(super) metadata_v2: Option<(TorrentIdentity, Vec<std::net::SocketAddr>)>,
    wake_at: Option<Instant>,
    changes: crate::engine::bandwidth::Changes,
    peer_hints: Vec<Vec<std::net::SocketAddr>>,
    hint_limit: usize,
    dht_hints: Vec<std::net::SocketAddr>,
    connects: Vec<std::net::SocketAddr>,
    holepunches: Vec<std::net::SocketAddr>,
    log_peer_endpoints: bool,
    announces: Vec<core::AnnounceEvent>,
    advertised_port: tokio::sync::watch::Receiver<u16>,
    local_port: u16,
    local_address: std::net::IpAddr,
    mapping: tokio::sync::watch::Receiver<crate::engine::session::port_map::Status>,
    address_source: Option<crate::engine::session::dht::Handle>,
    dht: bool,
    stopped: bool,
    negotiating: std::collections::HashMap<ConnectionId, std::net::SocketAddr>,
    negotiated: Vec<(
        std::net::SocketAddr,
        crate::engine::session::dial::NegotiationOutcome,
    )>,
}
impl Shell {
    pub(in crate::engine) fn new(
        meta: OwnedMetainfo,
        peer_id: [u8; 20],
        profile: Profile,
        writer: &Writer,
        verified: Vec<u8>,
        network: &super::Network,
        bandwidth: crate::engine::bandwidth::Throttle,
    ) -> io::Result<Self> {
        let mut entropy = [0; 8];
        getrandom::fill(&mut entropy).map_err(io::Error::other)?;
        let core = Torrent::new(
            Instant::now().into_std(),
            meta.clone(),
            profile,
            verified,
            u64::from_ne_bytes(entropy),
            bandwidth.clone(),
            [
                *network.advertised_port.borrow(),
                network.tracker_udp.address.port(),
            ],
        )?;
        let upgrade =
            matches!(meta.info_hash(), TorrentIdentity::Hybrid(..)) && !meta.layers_pending();
        Self::with_core(
            core,
            upgrade,
            peer_id,
            profile,
            Some(writer),
            network,
            bandwidth,
        )
    }
    fn with_core(
        mut core: Torrent,
        upgrade: bool,
        peer_id: [u8; 20],
        profile: Profile,
        writer: Option<&Writer>,
        network: &super::Network,
        bandwidth: crate::engine::bandwidth::Throttle,
    ) -> io::Result<Self> {
        core.set_identity(peer_id);
        let capacity_changed =
            writer.map_or_else(|| Arc::new(Notify::new()), Writer::capacity_changed);
        let changes = bandwidth.changes();
        let peers = Peers::new(
            core.info_hash(),
            upgrade,
            peer_id,
            profile,
            capacity_changed.clone(),
            network,
            bandwidth,
        )?;
        capacity_changed.notify_one();
        Ok(Self {
            core,
            peers,
            writer: None,
            capacity_changed,
            ready: Vec::with_capacity(profile.peers),
            writes: 0,
            assembly_changes: None,
            metadata_budget_changes: None,
            events: VecDeque::new(),
            metadata: None,
            metadata_progress: None,
            metadata_v2: None,
            wake_at: None,
            changes,
            peer_hints: Vec::new(),
            hint_limit: profile.peers,
            dht_hints: Vec::new(),
            connects: Vec::new(),
            holepunches: Vec::new(),
            log_peer_endpoints: false,
            announces: Vec::new(),
            advertised_port: network.advertised_port.clone(),
            local_port: network.tracker_udp.address.port(),
            local_address: network.tracker_udp.socket.local_addr()?.ip().to_canonical(),
            mapping: network.mapping.clone(),
            address_source: None,
            dht: false,
            stopped: false,
            negotiating: std::collections::HashMap::new(),
            negotiated: Vec::new(),
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn magnet(
        hash: TorrentIdentity,
        peer_id: [u8; 20],
        profile: Profile,
        info_prefix: Vec<u8>,
        require_piece_layers: bool,
        network: &super::Network,
        bandwidth: crate::engine::bandwidth::Throttle,
        dht: Option<&crate::engine::session::dht::Handle>,
    ) -> io::Result<Self> {
        let core = Torrent::magnet(
            Instant::now().into_std(),
            hash,
            profile,
            info_prefix,
            require_piece_layers,
            network.metadata_budget.lease(),
            bandwidth.clone(),
            [
                *network.advertised_port.borrow(),
                network.tracker_udp.address.port(),
            ],
        )?;
        let mut shell = Self::with_core(
            core,
            matches!(hash, TorrentIdentity::Hybrid(..)),
            peer_id,
            profile,
            None,
            network,
            bandwidth,
        )?;
        shell.metadata_budget_changes = Some(network.metadata_budget.changes());
        shell.address_source = dht.cloned();
        shell.refresh_addresses();
        Ok(shell)
    }
    pub(in crate::engine) fn metadata_error(&self) -> Option<&str> {
        self.core.metadata_error()
    }
    pub(super) fn metadata_deadline(&self) -> Instant {
        Instant::from_std(self.core.metadata_deadline())
    }
    pub(in crate::engine) fn storage_status(&self) -> Option<super::telemetry::StorageStatus> {
        self.writer.as_ref().map(Writer::snapshot)
    }
    pub(in crate::engine) fn holepunch_status(&self) -> super::telemetry::HolepunchStatus {
        self.core.holepunch_status()
    }
    pub(in crate::engine) fn take_metadata_progress(&mut self) -> Option<(u64, u64)> {
        self.metadata_progress.take()
    }
    pub(in crate::engine) fn take_metadata(&mut self) -> Option<OwnedMetainfo> {
        self.metadata.take()
    }
    pub(in crate::engine) fn promote(
        &mut self,
        meta: OwnedMetainfo,
        verified: Vec<u8>,
        selection: crate::engine::selection::FileSelection,
    ) -> io::Result<()> {
        let mut entropy = [0; 8];
        getrandom::fill(&mut entropy).map_err(io::Error::other)?;
        let identity = meta.info_hash();
        let upgrade = matches!(identity, TorrentIdentity::Hybrid(..)) && !meta.layers_pending();
        let actions = self.core.promote(
            Instant::now().into_std(),
            meta,
            verified,
            u64::from_ne_bytes(entropy),
            selection,
        )?;
        self.peers.promote(identity, upgrade);
        self.metadata_budget_changes = None;
        self.events.clear();
        // Metadata resolution used a separate Contacts queue that is now dropped.
        self.negotiating.clear();
        self.negotiated.clear();
        self.wake_at = None;
        for action in actions {
            self.apply(action)?;
        }
        Ok(())
    }
    pub(in crate::engine) fn attach_writer(&mut self, writer: Writer) {
        assert!(self.writer.is_none());
        if let Some((budget, read_window)) = &writer.assembly {
            self.assembly_changes = Some(budget.changes());
            self.core.set_assembly_budget(budget.clone(), *read_window);
        }
        self.writer = Some(writer);
    }
    fn writer(&mut self) -> io::Result<&mut Writer> {
        self.writer
            .as_mut()
            .ok_or_else(|| io::Error::other("payload before storage admission"))
    }
    fn refresh_addresses(&mut self) {
        let external = self.address_source.as_ref().map_or([None; 2], |dht| {
            (*dht.identities.borrow()).map(|(_, ip)| ip)
        });
        let mapped = self.mapping.borrow().external_ip;
        self.core
            .set_addresses(external, mapped, Some(self.local_address));
    }
    fn feed(&mut self, input: Input<'_>) -> io::Result<()> {
        self.refresh_addresses();
        let ports = [*self.advertised_port.borrow(), self.local_port];
        self.core.set_ports(ports, self.dht.then_some(ports));
        let mut actions = self.core.handle(Instant::now().into_std(), input);
        self.wake_at = None;
        let result = actions.drain(..).try_for_each(|action| self.apply(action));
        self.core.recycle_actions(actions);
        result
    }
    fn apply(&mut self, action: Action) -> io::Result<()> {
        match action {
            Action::Send { id, msg } => {
                Self::send_result(self.peers.send(id, msg))?;
            }
            Action::SendPiece { id, request, block } => {
                Self::send_result(
                    self.peers
                        .send_piece(id, request.index, request.begin, block),
                )?;
            }
            Action::Disconnect { id } => {
                let _ = self.peers.disconnect(id);
            }
            Action::Write {
                piece,
                begin,
                block,
            } => {
                if let Some(assembly) = self.core.assembly_reservation(piece) {
                    self.writer()?.reserve_epoch(piece, assembly);
                }
                self.writer()?.write_shared(piece, begin, block)?;
                self.used_write_slot();
            }
            Action::Hash { piece } => {
                if let Some(assembly) = self.core.assembly_reservation(piece) {
                    self.writer()?.reserve_epoch(piece, assembly);
                }
                self.writer()?.hash(piece)?;
                self.used_write_slot();
            }
            Action::Read { request } => {
                self.writer()?
                    .read(request.index, request.begin, request.length)?;
                self.used_write_slot();
            }
            Action::ReadLeaves { id, request, piece } => {
                self.writer()?.leaves(id, request, piece)?;
                self.used_write_slot();
            }
            Action::Discard { piece } => self.writer()?.discard(piece),
            Action::Flush => {
                self.writer()?.flush()?;
                self.used_write_slot();
            }
            Action::WakeAt(at) => self.wake_at = Some(Instant::from_std(at)),
            Action::Completed => self.events.push_back(Event::Complete),
            Action::Stalled(reason) => self.events.push_back(Event::Stalled(reason)),
            Action::Observed(event) => self.events.push_back(event),
            Action::MetadataV2(hybrid, retry) => {
                self.peers.set_identity(self.core.info_hash(), false);
                self.metadata_v2 = Some((hybrid, retry));
            }
            Action::MetadataProgress {
                hash_bytes,
                hash_total_bytes,
            } => {
                self.metadata_progress = Some((hash_bytes, hash_total_bytes));
            }
            Action::MetadataResolved(resolved) => {
                self.metadata = Some(resolved);
                self.events.push_back(Event::Complete);
            }
            Action::Connect { addr } => self.connects.push(addr),
            Action::Holepunch { addr } => {
                tracing::trace!(endpoint = ?self.log_peer_endpoints.then_some(addr), "holepunch_connect_received");
                self.holepunches.push(addr);
            }
            Action::Announce { event } => self.announces.push(event),
            Action::DhtHint { addr } => {
                if self.dht_hints.len() < self.hint_limit {
                    self.dht_hints.push(addr);
                }
            }
            Action::PeerHints { contacts } => {
                if self.peer_hints.len() < self.hint_limit {
                    self.peer_hints.push(contacts);
                }
            }
            Action::Failed(error) => return Err(error),
        }
        Ok(())
    }
    fn used_write_slot(&mut self) {
        assert!(self.writes > 0, "core writer capacity grant");
        self.writes -= 1;
    }
    fn send_result(result: io::Result<()>) -> io::Result<()> {
        match result {
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::BrokenPipe | io::ErrorKind::NotFound
                ) =>
            {
                Ok(())
            }
            result => result,
        }
    }
    fn refresh_capacity(&mut self) -> io::Result<()> {
        let mut peers = std::mem::take(&mut self.ready);
        self.peers.capacity_changes(&mut peers);
        let writes = self.writer.as_ref().map_or(0, Writer::capacity);
        let result = if !peers.is_empty() || writes != self.writes {
            self.writes = writes;
            self.feed(Input::Ready {
                peers: &peers,
                writes,
            })
        } else {
            Ok(())
        };
        peers.clear();
        self.ready = peers;
        result
    }
    pub(in crate::engine) async fn next(&mut self) -> io::Result<Option<Event>> {
        if let Some(event) = self.events.pop_front() {
            return Ok(Some(event));
        }
        if let Some(writer) = &mut self.writer
            && !writer.healthy()
        {
            return Err(writer
                .shutdown()
                .await
                .expect_err("active storage writer cannot exit successfully"));
        }
        if self
            .writer
            .as_ref()
            .is_some_and(|w| w.capacity() != self.writes)
        {
            self.refresh_capacity()?;
            if let Some(event) = self.events.pop_front() {
                return Ok(Some(event));
            }
        }
        let storage_work = self.writer.as_ref().is_some_and(|w| w.has_job());
        let full = self.writer.is_some() && self.writes == 0;
        self.peers.pause_reads(full);
        let at = self.wake_at;
        let storage_capacity = self.writer.as_ref().map(Writer::capacity_changed);
        let watch_assembly = self.assembly_changes.is_some() && !self.core.wanted_complete();
        let assembly_changed = async {
            match &mut self.assembly_changes {
                Some(changes) if watch_assembly => {
                    let _ = changes.changed().await;
                }
                _ => std::future::pending().await,
            }
        };
        let metadata_budget_changed = async {
            match &mut self.metadata_budget_changes {
                Some(changes) => {
                    let _ = changes.changed().await;
                }
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = assembly_changed => self.feed(Input::Tick)?,
            () = metadata_budget_changed => self.feed(Input::Tick)?,
            // notify_one retains a permit even if another branch wins or next()
            // is canceled. No per-sender reservations or boxed waiters are needed.
            () = self.capacity_changed.notified() => self.refresh_capacity()?,
            () = async {
                match storage_capacity {
                    Some(changed) => changed.notified().await,
                    None => std::future::pending().await,
                }
            } => self.refresh_capacity()?,
            event = self.peers.next(), if self.peers.has_work() && !full => {
                if let Some(event) = event { self.peer_event(event)?; }
            }
            result = async { self.writer.as_mut().expect("writer enabled").next().await }, if storage_work => {
                self.storage_event(result?)?;
            }
            () = async { if let Some(at) = at { tokio::time::sleep_until(at).await; } else { std::future::pending().await } } => self.feed(Input::Tick)?,
            () = self.changes.changed() => self.feed(Input::Tick)?,
        }
        Ok(self.events.pop_front())
    }
    fn negotiation_succeeded(&mut self, id: ConnectionId) {
        if let Some(address) = self.negotiating.remove(&id) {
            self.negotiated.push((
                address,
                crate::engine::session::dial::NegotiationOutcome::Success,
            ));
        }
    }
    fn peer_event(&mut self, event: PeerEvent) -> io::Result<()> {
        match event {
            PeerEvent::MseNegotiated { connection } => {
                self.negotiation_succeeded(connection);
                Ok(())
            }
            PeerEvent::Handshake {
                connection: id,
                reserved,
                peer_id,
                info_hash,
                encryption,
            } => {
                self.negotiation_succeeded(id);
                self.peers.handshake_received(id, encryption);
                self.feed(Input::PeerConnected {
                    id,
                    handshake: Handshake {
                        reserved,
                        peer_id,
                        info_hash,
                    },
                })
            }
            PeerEvent::Frame {
                connection: id,
                frame: msg,
            } => self.feed(Input::Frame { id, msg }),
            PeerEvent::Closed {
                connection: id,
                result,
            } => {
                if let Some(address) = self.negotiating.remove(&id) {
                    let closed = result.as_ref().err().is_some_and(|error| {
                        matches!(
                            error.kind(),
                            io::ErrorKind::UnexpectedEof
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::ConnectionAborted
                                | io::ErrorKind::BrokenPipe
                        )
                    });
                    self.negotiated.push((
                        address,
                        if closed {
                            crate::engine::session::dial::NegotiationOutcome::Closed
                        } else {
                            crate::engine::session::dial::NegotiationOutcome::Failed
                        },
                    ));
                }
                if let Err(error) = &result
                    && is_local(error)
                {
                    return Err(result.unwrap_err());
                }
                self.feed(Input::PeerClosed { id })?;
                if let Err(error) = result
                    && error.kind() != io::ErrorKind::Interrupted
                    && let Some(Event::PeerClosed { result, .. }) = self
                        .events
                        .iter_mut()
                        .rev()
                        .find(|event| matches!(event, Event::PeerClosed { connection, .. } if *connection == id))
                {
                    *result = Err(error);
                }
                Ok(())
            }
        }
    }
    fn storage_event(&mut self, output: Output) -> io::Result<()> {
        match output {
            Output::Written(blocks) => {
                self.feed(Input::BlocksWritten { pieces: &blocks })?;
            }
            Output::Hashed {
                index: piece,
                verified: ok,
            } => self.feed(Input::HashDone { piece, ok })?,
            Output::Leaves {
                id,
                request,
                leaves,
            } => {
                self.feed(Input::LeavesDone {
                    id,
                    request,
                    leaves,
                })?;
            }
            Output::Read {
                index,
                offset,
                length,
                block,
            } => {
                self.feed(Input::ReadDone {
                    request: crate::protocol::peer::message::BlockRequest {
                        index,
                        begin: offset,
                        length,
                    },
                    block,
                })?;
            }
            Output::Flushed => self.feed(Input::Flushed)?,
            Output::Error(error) => return Err(error),
        }
        Ok(())
    }
    pub(super) fn has_session_peer_capacity(&self) -> bool {
        self.peers.has_session_capacity()
    }
    pub(super) fn can_attach_metadata_peer(&self) -> bool {
        self.core.has_metadata_peer_capacity()
            && (self.has_session_peer_capacity() || self.core.metadata_replacement(true).is_some())
    }
    pub(in crate::engine) fn attach_peer(
        &mut self,
        socket: crate::engine::peer_io::Stream,
        role: Role,
        prepared: Option<crate::engine::peer_io::Prepared>,
    ) -> io::Result<ConnectionId> {
        let id = self.attach_socket(PeerSocket::Connected(socket, role, prepared))?;
        if let Role::Outbound(_, _, address) = role {
            self.negotiating.insert(id, address);
        }
        Ok(id)
    }
    pub(in crate::engine) fn resolve_negotiations(
        &mut self,
        contacts: &mut crate::engine::session::dial::Contacts,
    ) {
        for (address, outcome) in self.negotiated.drain(..) {
            contacts.negotiated(address, outcome);
        }
    }
    pub(in crate::engine) fn peer_encryption(&self, id: ConnectionId) -> Option<&'static str> {
        self.peers.encryption(id)
    }
    pub(in crate::engine) fn attach_socket(
        &mut self,
        socket: PeerSocket,
    ) -> io::Result<ConnectionId> {
        let attachment = match &socket {
            PeerSocket::Connected(socket, role, _) => {
                let remote = crate::engine::network::canonical(socket.peer_addr()?);
                let mut endpoint = remote;
                let observed =
                    matches!(socket, crate::engine::peer_io::Stream::Utp(_)).then_some(endpoint);
                let inbound = matches!(role, Role::Inbound);
                if inbound {
                    endpoint.set_port(0);
                }
                core::PeerAttachment {
                    endpoint: Some(endpoint),
                    remote: Some(remote),
                    observed,
                    local_ip: match socket {
                        crate::engine::peer_io::Stream::Tcp(s) => Some(
                            s.local_addr()
                                .map_err(crate::engine::peer_io::fault::socket_failure)?
                                .ip()
                                .to_canonical(),
                        ),
                        crate::engine::peer_io::Stream::Utp(_) => Some(self.local_address),
                    },
                    inbound,
                    web_seed: false,
                }
            }
            PeerSocket::WebSeed(_) => core::PeerAttachment {
                web_seed: true,
                ..Default::default()
            },
        };
        let replaces = self
            .core
            .metadata_replacement(!self.has_session_peer_capacity());
        let id = self.peers.attach_socket(socket, replaces)?;
        self.feed(Input::PeerAttached {
            id,
            attachment,
            replaces,
        })?;
        Ok(id)
    }
    pub(in crate::engine) async fn tracker_changed(&mut self) -> io::Result<()> {
        self.feed(Input::TrackerChanged)?;
        while self.peers.has_work() {
            if let Some(event @ (PeerEvent::Closed { .. } | PeerEvent::Frame { .. })) =
                self.peers.next().await
            {
                self.peer_event(event)?;
            }
        }
        self.negotiating.clear();
        self.negotiated.clear();
        self.connects.clear();
        Ok(())
    }
    pub(in crate::engine) async fn quiesce(&mut self) -> io::Result<()> {
        let stopped = if self.stopped {
            Ok(())
        } else {
            self.stopped = true;
            self.feed(Input::Stop)
        };
        stopped.and(self.peers.cancel_and_join().await)
    }
    pub(in crate::engine) async fn shutdown(&mut self) -> io::Result<()> {
        let peers = self.quiesce().await;
        peers.and(self.drain().await)
    }
    pub(in crate::engine) async fn drain(&mut self) -> io::Result<()> {
        let peers = self.peers.cancel_and_join().await;
        let writer = if let Some(writer) = &mut self.writer {
            writer.shutdown().await
        } else {
            Ok(())
        };
        self.stopped = true;
        peers.and(writer)
    }
    pub(super) fn configure_payload(
        &mut self,
        network: &super::Network,
        options: &super::RuntimeOptions,
    ) -> io::Result<()> {
        self.core.set_transport(network.utp, network.families);
        self.log_peer_endpoints = options.log_peer_endpoints;
        self.core
            .set_no_progress_timeout(options.no_progress_timeout);
        self.address_source = options.dht.clone();
        self.refresh_addresses();
        self.dht = options.dht.is_some();
        self.peers.set_dht_enabled(self.dht);
        self.feed(Input::Settings(options.settings.clone()))
    }
    pub(in crate::engine) fn drain_pex(
        &mut self,
        queue: &mut crate::engine::session::dial::Contacts,
    ) {
        if self.wanted_complete() {
            self.peer_hints.clear();
            return;
        }
        // Hybrid PEX may include v1-only peers even on an upgraded connection.
        let hash = self.info_hash().wire_key();
        for contacts in self.peer_hints.drain(..) {
            let _ = queue.add_pex(hash, &contacts);
        }
    }
    pub(in crate::engine) fn drain_holepunches(
        &mut self,
        queue: &mut crate::engine::session::dial::Contacts,
    ) {
        let hash = self.info_hash().wire_key();
        for address in self.holepunches.drain(..) {
            let _ = queue.add_holepunch(hash, address);
        }
    }
    pub(in crate::engine) fn drain_dht(&mut self, node: &crate::engine::session::dht::Handle) {
        for addr in self.dht_hints.drain(..) {
            let _ = node.try_ping(addr);
        }
    }
    pub(in crate::engine) fn contact(
        &mut self,
        addr: std::net::SocketAddr,
        punch: bool,
    ) -> io::Result<Option<std::net::SocketAddr>> {
        self.feed(if punch {
            Input::PunchContact { addr }
        } else {
            Input::Contacts(vec![addr])
        })?;
        Ok(self.connects.pop())
    }
    pub(in crate::engine) fn connect_failed(
        &mut self,
        addr: std::net::SocketAddr,
        punchable: bool,
    ) -> io::Result<()> {
        self.feed(Input::ConnectFailed { addr, punchable })
    }
    pub(in crate::engine) fn take_announces(&mut self) -> Vec<core::AnnounceEvent> {
        std::mem::take(&mut self.announces)
    }
    pub(in crate::engine) fn select_files(
        &mut self,
        selection: crate::engine::selection::FileSelection,
    ) {
        self.core.select_files(selection);
    }
    pub(in crate::engine) fn select_files_live(
        &mut self,
        selection: crate::engine::selection::FileSelection,
    ) -> io::Result<()> {
        self.feed(Input::SelectFiles(selection))
    }
    pub(in crate::engine) fn set_picking_policy(
        &mut self,
        sequential: bool,
        prioritize_first_last: bool,
    ) -> io::Result<()> {
        self.feed(Input::PickingPolicy {
            sequential,
            prioritize_first_last,
        })
    }
    pub(in crate::engine) fn writer_free_slots(&self) -> usize {
        self.writer.as_ref().map_or(0, Writer::capacity)
    }
    pub(in crate::engine) fn uploaded_bytes(&self) -> u64 {
        self.peers.upload_counter().snapshot()
    }
}

impl std::ops::Deref for Shell {
    type Target = Torrent;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}
