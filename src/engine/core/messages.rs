use super::*;
use crate::protocol::peer::message::WireMode;

impl Torrent {
    pub(super) fn release_or_restart_isolated(
        &mut self,
        position: usize,
        index: u32,
    ) -> io::Result<()> {
        let connection = self.remotes[position].connection;
        let Some(piece) = self.picker.piece(index) else {
            return Ok(());
        };
        if piece.source != Some(connection)
            || piece.hashing
            || self
                .picker
                .requests(index)
                .iter()
                .any(|pending| pending.connection == Some(connection))
        {
            return Ok(());
        }
        if piece.sources.is_empty() {
            self.picker.release_source(index);
        } else if piece.isolated
            && !has(&self.remotes[position].pieces, index)
            && !self.writing.contains_key(&index)
        {
            self.picker.clear_requests(index);
            let event = self.restart_piece(index, false)?;
            self.deferred.push_back(event);
        }
        Ok(())
    }

    fn on_dont_have(&mut self, position: usize, payload: &[u8]) -> io::Result<bool> {
        if !self.remotes[position].extensions.enabled {
            return Ok(false);
        }
        let bytes: [u8; 4] = payload
            .try_into()
            .map_err(|_| invalid_data_text("invalid lt_donthave length"))?;
        let index = u32::from_be_bytes(bytes);
        if index >= self.meta.layout().piece_count() {
            return Err(invalid_data_text("lt_donthave index out of range"));
        }
        let peer = &mut self.remotes[position];
        let had = has(&peer.pieces, index);
        if had {
            let old = peer.pieces.clone();
            clear(&mut peer.pieces, index);
            peer.have_count -= 1;
            self.picker.availability_changed(&old, &peer.pieces);
            peer.first_needed = first_difference(&peer.pieces, &self.excluded, 0);
        }
        // Fast (and v2) peers still owe an explicit answer for each request.
        if !peer.rejects_requests() {
            let connection = peer.connection;
            let deadline = self.now + crate::engine::profile::REQUEST_TIMEOUT;
            self.retain_peer_asked(
                position,
                |request| request.index != index,
                |this, request| {
                    this.picker.rejected(request, connection, deadline);
                },
            );
            self.remotes[position]
                .cancels
                .retain(|request| request.index != index);
        }
        self.release_or_restart_isolated(position, index)?;
        self.deferred.push_back(Event::PieceWithdrawn {
            connection: self.remotes[position].connection,
            index,
        });
        self.mark_all_dirty();
        Ok(had)
    }

    pub(super) fn on_frame(
        &mut self,
        connection: ConnectionId,
        frame: Frame,
    ) -> io::Result<Option<Event>> {
        if let Message::Piece { block, .. } = frame.message() {
            self.charge_received_payload(block.len());
        }
        self.expire_requests()?;
        let Some(&position) = self.remote_slots.get(&connection) else {
            return Ok(None);
        };
        if self.remotes[position].retiring {
            return Ok(None);
        }
        self.remotes[position].dirty = true;
        if matches!(frame.message(), Message::Choke | Message::Reject(_)) {
            self.mark_all_dirty();
        }
        let wire_bytes = frame.wire_len();
        let message = frame.message();
        let block_limit = crate::engine::profile::BLOCK_LEN;
        let mode = self.remotes[position].wire_mode;
        let limit_to_data_end = mode == WireMode::V2 && self.meta.info_hash().v1().is_none();
        if mode == WireMode::V2 {
            if let Message::Request(request) = message
                && limit_to_data_end
                && request
                    .validate(self.meta.layout(), block_limit, false)
                    .is_ok()
                && request
                    .validate(self.meta.layout(), block_limit, true)
                    .is_err()
            {
                self.remotes[position].first_message = false;
                if let Err(error) = self.remotes[position].unsolicited.charge(wire_bytes) {
                    self.retire_peer(position, error)?;
                } else {
                    self.reject_upload(position, request)?;
                }
                return Ok(None);
            }
            if let Message::Piece {
                index,
                begin,
                block,
            } = message
            {
                let request = BlockRequest {
                    index,
                    begin,
                    length: block.len() as u32,
                };
                if let Some(kept) = self.remotes[position]
                    .kept
                    .iter()
                    .position(|(r, _)| *r == request)
                {
                    self.remotes[position].kept.swap_remove(kept);
                    self.remotes[position].first_message = false;
                    return Ok(Some(Event::IgnoredBlock { index, begin }));
                }
                if !self.remotes[position].asked.contains(&request) {
                    self.retire_peer(position, invalid_data_text("unsolicited v2 piece"))?;
                    return Ok(None);
                }
            }
        }
        if let Message::Request(request) | Message::Cancel(request) = message
            && request.length > block_limit
            && request
                .validate(self.meta.layout(), u32::MAX, limit_to_data_end)
                .is_ok()
        {
            // A valid range above our upload block policy is not a bad
            // connection. Fast peers get a reject; legacy peers cannot
            // receive that extension, so ignore it. Repeated unsupported
            // traffic still spends the normal bounded ignored budget.
            if let Err(error) = self.remotes[position].unsolicited.charge(wire_bytes) {
                self.retire_peer(position, error)?;
            } else {
                self.remotes[position].first_message = false;
                if matches!(message, Message::Request(_))
                    && self.remotes[position].rejects_requests()
                {
                    self.reject_upload(position, request)?;
                }
            }
            return Ok(None);
        }
        if let Err(error) =
            message.validate_layout(self.meta.layout(), block_limit, limit_to_data_end)
        {
            self.retire_peer(position, invalid_data(error))?;
            return Ok(None);
        }
        if matches!(
            message,
            Message::HashRequest(_) | Message::Hashes { .. } | Message::HashReject(_)
        ) && mode != WireMode::V2
        {
            self.retire_peer(position, invalid_data_text("hash message outside v2 mode"))?;
            return Ok(None);
        }
        if let Message::Hashes { request, .. } | Message::HashReject(request) = message {
            if let Some((file, expected)) = self.remotes[position].promoted_hash.take()
                && request == expected
            {
                if let Message::Hashes { hashes, .. } = message
                    && let Err(error) =
                        request.verify(self.meta.layout().files()[file].length(), 512, hashes)
                {
                    self.retire_peer(position, invalid_data(error))?;
                }
                return Ok(None);
            }
            self.retire_peer(position, invalid_data_text("unsolicited hash response"))?;
            return Ok(None);
        }
        if let Message::HashRequest(request) = message {
            self.remotes[position].first_message = false;
            self.request_hashes(position, request, wire_bytes)?;
            return Ok(None);
        }
        if let Message::Extended { id, payload } = message {
            let result = if id == extensions::DONT_HAVE_ID {
                self.on_dont_have(position, payload)
            } else if id == holepunch::ID {
                self.on_holepunch(position, payload)
            } else {
                self.remotes[position]
                    .extensions
                    .receive(id, payload, &self.meta, self.now)
            }
            .and_then(|handled| {
                if handled {
                    Ok(())
                } else {
                    self.remotes[position].unsolicited.charge(wire_bytes)
                }
            });
            if let Err(error) = result {
                self.retire_peer(position, error)?;
            }
            return Ok(None);
        }
        if matches!(
            message,
            Message::HaveAll
                | Message::HaveNone
                | Message::Reject(_)
                | Message::SuggestPiece(_)
                | Message::AllowedFast(_)
        ) && !self.remotes[position].fast
            && !(matches!(message, Message::Reject(_)) && mode == WireMode::V2)
        {
            self.retire_peer(
                position,
                invalid_data_text("Fast message without negotiation"),
            )?;
            return Ok(None);
        }
        let peer = &mut self.remotes[position];
        let first = peer.first_message;
        if !matches!(message, Message::KeepAlive) {
            peer.first_message = false;
        }
        match message {
            Message::Bitfield(bits) => {
                if !first {
                    if let Err(error) = peer.unsolicited.charge(wire_bytes) {
                        self.retire_peer(position, error)?;
                        return Ok(None);
                    }
                    // Bounded additional availability hints: union only,
                    // never erase HAVE history or grant upload authority.
                    let mut union = peer.pieces.clone();
                    for (old, new) in union.iter_mut().zip(bits) {
                        *old |= new;
                    }
                    self.picker.availability_changed(&peer.pieces, &union);
                    peer.have_count = union.iter().map(|b| b.count_ones()).sum();
                    peer.pieces = union;
                    peer.first_needed = first_difference(&peer.pieces, &self.excluded, 0);
                    return Ok(None);
                }
                self.picker.availability_changed(&peer.pieces, bits);
                peer.pieces.copy_from_slice(bits);
                peer.have_count = bits.iter().map(|b| b.count_ones()).sum();
                peer.first_needed = first_difference(bits, &self.excluded, 0);
            }
            Message::HaveAll | Message::HaveNone => {
                if !first {
                    self.retire_peer(
                        position,
                        invalid_data_text("late Fast availability message"),
                    )?;
                    return Ok(None);
                }
                let mut bits = vec![0; peer.pieces.len()];
                if matches!(message, Message::HaveAll) {
                    for index in 0..self.meta.layout().piece_count() {
                        set(&mut bits, index);
                    }
                }
                self.picker.availability_changed(&peer.pieces, &bits);
                peer.have_count = if matches!(message, Message::HaveAll) {
                    self.meta.layout().piece_count()
                } else {
                    0
                };
                peer.pieces = bits;
                peer.first_needed = first_difference(&peer.pieces, &self.excluded, 0);
            }
            Message::AllowedFast(index) => {
                set(&mut peer.allowed_fast, index);
            }
            Message::SuggestPiece(_) => {
                if let Err(error) = peer.unsolicited.charge(wire_bytes) {
                    self.retire_peer(position, error)?;
                }
            }
            Message::Reject(request) => {
                if let Some(kept) = peer.kept.iter().position(|(r, _)| *r == request) {
                    peer.kept.swap_remove(kept);
                    self.mark_all_dirty();
                } else if self.unask_peer(position, request).is_some() {
                    let deadline = self.now + crate::engine::profile::REQUEST_TIMEOUT;
                    let primary = self.picker.rejected(request, connection, deadline);
                    if primary {
                        self.peer_cursor = position + 1;
                    }

                    if self.remotes[position].choked {
                        clear(&mut self.remotes[position].allowed_fast, request.index);
                    }
                    self.release_or_restart_isolated(position, request.index)?;
                } else if let Err(error) = self.remotes[position].unsolicited.charge(wire_bytes) {
                    self.retire_peer(position, error)?;
                }
            }
            Message::Have(index) => {
                if !has(&peer.pieces, index) {
                    // O(1): HAVE arrives once per piece per peer.
                    set(&mut peer.pieces, index);
                    peer.have_count += 1;
                    self.picker.gained(index);
                }
                if !has(&self.excluded, index) {
                    peer.first_needed = Some(peer.first_needed.map_or(index, |old| old.min(index)));
                }
            }
            Message::Choke => {
                peer.choked = true;
                let deadline = self.now + crate::engine::profile::REQUEST_TIMEOUT;
                if !peer.rejects_requests() {
                    peer.cancels.clear();
                    self.clear_peer_asked(position);
                    self.picker.on_peer_gone(connection, deadline, true);
                }
            }
            Message::Unchoke => {
                peer.choked = false;
            }
            Message::Piece {
                index,
                begin,
                block,
            } => {
                let Some(pending) = self.picker.matching_block(index, begin, &peer.asked) else {
                    return self.ignored_block(position, wire_bytes, index, begin);
                };
                if pending.connection == Some(connection)
                    && pending
                        .deadline
                        .is_some_and(|deadline| deadline <= self.now)
                {
                    // The deadline can cross during frame validation,
                    // after peer_event's initial clock check. Apply the
                    // same retirement policy, never stage this late frame.
                    self.expire_requests()?;
                    if self.remotes[position].retiring {
                        return Ok(None);
                    }
                    // A different peer's exhausted budget can suspend
                    // deadline retirement. Such dropped late traffic must
                    // still spend this active connection's allowance.
                    return self.ignored_block(position, wire_bytes, index, begin);
                }
                if u64::try_from(block.len()).ok() != Some(u64::from(pending.request.length)) {
                    self.retire_peer(
                        position,
                        invalid_data_text("block response length differs from request"),
                    )?;
                    return Ok(None);
                }
                if !self.picker.accepts_peer(index, connection) {
                    return self.ignored_block(position, wire_bytes, index, begin);
                }
                let fulfilled = pending.request;
                let primary_seq = (pending.connection == Some(connection)).then_some(pending.seq);
                if self.write_capacity == 0 {
                    return Err(invalid("frame without writer capacity"));
                }
                self.write_capacity -= 1;
                *self.writing.entry(index).or_default() += 1;
                self.actions.push(Action::Write {
                    piece: index,
                    begin,
                    block: frame.piece_block(),
                });
                peer.download_rate.received(self.now, block.len());
                if let Some(seq) = primary_seq {
                    peer.max_delivered_seq = peer.max_delivered_seq.max(seq);
                }
                peer.last_useful = self.now;
                self.useful_at = self.now;
                self.picker.on_block(fulfilled, connection)?;
                // Only scan peers for cancellation when another peer still holds this block.
                if self
                    .unask_peer(position, fulfilled)
                    .expect("fulfilled request was authorized")
                    > 0
                {
                    for other in &mut self.remotes {
                        if other.asked.contains(&fulfilled) {
                            other.cancels.push_back(fulfilled);
                            other.dirty = true;
                        }
                    }
                }
                return Ok(Some(Event::Block {
                    connection,
                    index,
                    begin,
                    length: u32::try_from(block.len()).expect("validated block"),
                }));
            }
            Message::Request(request) => {
                self.request_upload(position, request, wire_bytes)?;
            }
            Message::Cancel(request) => {
                self.cancel_upload(position, request, wire_bytes)?;
            }
            Message::Interested | Message::NotInterested => {
                self.remote_interest(position, matches!(message, Message::Interested));
            }
            Message::Port(port) => {
                let admitted =
                    self.dht_ports.is_some() && peer.remote_dht && !peer.dht_port_seen && port != 0;
                if let Err(error) = peer.unsolicited.charge(wire_bytes) {
                    self.retire_peer(position, error)?;
                } else if admitted {
                    peer.received_dht_port = Some(port);
                    peer.dht_port_seen = true;
                }
            }
            Message::KeepAlive => {}
            _ => {
                // Unsupported/inadmissible work, never negotiated extensions. Bound
                // ignored payloads/work, not only retained queue memory.
                if let Err(error) = peer.unsolicited.charge(wire_bytes) {
                    self.retire_peer(position, error)?;
                }
            }
        }
        Ok(None)
    }
}
