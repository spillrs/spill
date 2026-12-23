//! Indexed scheduling owns selection, requests, provenance and retry epochs.
//! Peeking never charges work; only successful transport admission advances it.
use super::{Event, Stall};
use crate::engine::{core::ConnectionId, selection::FilePriority};
use crate::protocol::{
    metainfo::{FileKind, Layout},
    peer::message::BlockRequest,
};
use std::time::Instant;
use std::{
    cell::Cell,
    collections::{BTreeMap, HashMap},
    io,
};

mod blocks;
use blocks::*;

pub(in crate::engine) struct Pending {
    pub(in crate::engine) connection: Option<ConnectionId>,
    pub(in crate::engine) request: BlockRequest,
    pub(in crate::engine) deadline: Option<Instant>,
    pub(in crate::engine) seq: u64,
    pub(in crate::engine) reassignments: u32,
    pub(in crate::engine) retry_grant: bool,
}
impl Pending {
    fn can_reassign(&self, limit: u32) -> bool {
        self.retry_grant || self.reassignments < limit
    }
}
pub(in crate::engine) struct Piece {
    pub(in crate::engine) index: u32,
    pub(in crate::engine) cursor: u32,
    // Last data end learned by the peek; only transport admission commits it.
    exhausted_at: Option<u32>,
    pub(in crate::engine) hashing: bool,
    reserved: bool,
    pub(in crate::engine) assembly:
        Option<std::sync::Arc<crate::engine::storage::assembly::Reservation>>,
    pub(in crate::engine) retries: u32,
    pub(in crate::engine) retry_deadline: Option<Instant>,
    pub(in crate::engine) isolated: bool,
    pub(in crate::engine) source: Option<ConnectionId>,
    pub(super) sources: Vec<(BlockRequest, ConnectionId)>,
    requests: Vec<Pending>,
}
// Replay-cache ceiling for in-RAM piece verification in `live.rs`.
pub(in crate::engine) const PIECE_BYTES: u64 = 12 * 1024 * 1024;
// Local-disk scheduling target; payload streams straight to disk under `write_queue_bytes`,
// so active pieces only hold block-tracking metadata.
const LOCAL_ACTIVE_BYTES: u64 = 512 * 1024 * 1024;

struct PieceBudget {
    piece_length: u64,
    total_length: u64,
}
impl PieceBudget {
    fn length(&self, index: u32) -> u64 {
        self.piece_length.min(
            self.total_length
                .saturating_sub(u64::from(index) * self.piece_length),
        )
    }
}

pub(in crate::engine) struct Picker {
    pieces: BTreeMap<u32, Piece>,
    // Positions in each piece's bounded Vec; swap-remove repairs the moved key.
    requests: HashMap<(u32, u32), usize>,
    deadlines: BTreeMap<Instant, usize>,
    not_live: usize,
    unrequested: Vec<u8>,
    unrequested_count: u32,
    availability: Vec<u32>,
    priorities: Vec<FilePriority>,
    max_priority: FilePriority,
    edge_pieces: Vec<u8>,
    sequential: bool,
    prioritize_first_last: bool,
    random: Cell<u64>,
    window: usize,
    max_pieces: usize,
    byte_budget: Option<PieceBudget>,
    assembly: Option<crate::engine::storage::assembly::Contender>,
    source_limit: usize,
    stall: Option<Stall>,
    reported: bool,
}
impl Picker {
    pub(in crate::engine) fn bounded(
        window: usize,
        source_limit: usize,
        layout: &Layout<'_>,
        seed: u64,
    ) -> io::Result<Self> {
        let piece_length = u64::from(layout.piece_length());
        let slots = (LOCAL_ACTIVE_BYTES / piece_length).clamp(2, 64) as usize;
        let mut picker = Self::new(window, source_limit, slots, seed)?;
        picker.byte_budget = Some(PieceBudget {
            piece_length,
            total_length: layout.total_length(),
        });
        Ok(picker)
    }

    pub(super) fn set_assembly_budget(
        &mut self,
        budget: std::sync::Arc<crate::engine::storage::assembly::Budget>,
    ) {
        // Bound picker metadata even when small pieces are cheap to assemble.
        self.max_pieces = 64;
        self.assembly = Some(budget.register());
    }

    pub(super) fn finish_assembly_pass(&self) {
        if let Some(assembly) = &self.assembly {
            assembly.finish_pass();
        }
    }

    pub(in crate::engine) fn set_priorities(&mut self, priorities: &[FilePriority]) {
        self.priorities = priorities.to_vec();
        self.max_priority = priorities
            .iter()
            .copied()
            .max()
            .unwrap_or(FilePriority::Normal);
    }

    pub(in crate::engine) fn set_edge_pieces(&mut self, edge_pieces: Vec<u8>) {
        self.edge_pieces = edge_pieces;
    }

    pub(in crate::engine) fn set_picking_policy(
        &mut self,
        sequential: bool,
        prioritize_first_last: bool,
    ) {
        self.sequential = sequential;
        self.prioritize_first_last = prioritize_first_last;
    }

    pub(in crate::engine) fn restore_missing(&mut self, piece_count: u32, verified: &[u8]) {
        self.unrequested = vec![0; piece_count.div_ceil(8) as usize];
        self.unrequested_count = 0;
        for index in 0..piece_count {
            self.unrequested(index, !super::has(verified, index));
        }
    }
    pub(in crate::engine) fn unrequested(&mut self, index: u32, wanted: bool) {
        let Some(byte) = self.unrequested.get_mut(index as usize / 8) else {
            return;
        };
        let mask = 0x80 >> (index % 8);
        if (*byte & mask != 0) != wanted {
            if wanted {
                *byte |= mask;
                self.unrequested_count += 1;
            } else {
                *byte &= !mask;
                self.unrequested_count -= 1;
            }
        }
    }
    // Count reservations, not dormant corrupt-retry metadata. A failed piece
    // owns no payload after discard and must reacquire capacity before retrying.
    fn remaining_bytes(&self) -> Option<u64> {
        let active = self.pieces.values().filter(|p| p.reserved);
        if active.clone().count() >= self.max_pieces {
            return None;
        }
        if let Some(assembly) = &self.assembly {
            return Some(u64::from(assembly.budget.bytes / 2));
        }
        Some(u64::MAX)
    }
    fn fits(&self, index: u32, remaining: u64) -> bool {
        self.byte_budget.as_ref().is_none_or(|budget| {
            let length = budget.length(index);
            length != 0 && length <= remaining
        })
    }
    fn can_reserve(&self, index: u32) -> bool {
        self.remaining_bytes()
            .is_some_and(|bytes| self.fits(index, bytes))
    }

    pub(in crate::engine) fn new(
        window: usize,
        source_limit: usize,
        max_pieces: usize,
        seed: u64,
    ) -> io::Result<Self> {
        Ok(Self {
            pieces: BTreeMap::new(),
            requests: HashMap::new(),
            deadlines: BTreeMap::new(),
            not_live: 0,
            unrequested: Vec::new(),
            unrequested_count: 0,
            availability: Vec::new(),
            priorities: Vec::new(),
            max_priority: FilePriority::Normal,
            edge_pieces: Vec::new(),
            sequential: false,
            prioritize_first_last: false,
            random: Cell::new(seed.max(1)),
            window,
            max_pieces,
            byte_budget: None,
            assembly: None,
            source_limit,
            stall: None,
            reported: false,
        })
    }
    /// Update from old/new membership; repeated HAVE/bitfield hints are idempotent.
    pub(in crate::engine) fn availability_changed(&mut self, old: &[u8], new: &[u8]) {
        let bytes = old.len().max(new.len());
        if self.availability.len() < bytes * 8 {
            self.availability.resize(bytes * 8, 0);
        }
        // Scan bytes, updating counts only for changed bits. Single HAVEs
        // bypass this scan entirely via `gained`.
        for byte in 0..bytes {
            let before = old.get(byte).copied().unwrap_or(0);
            let after = new.get(byte).copied().unwrap_or(0);
            let mut changed = before ^ after;
            while changed != 0 {
                let bit = changed.leading_zeros() as usize;
                changed &= !(0x80 >> bit);
                let count = &mut self.availability[byte * 8 + bit];
                if after & (0x80 >> bit) != 0 {
                    *count += 1;
                } else {
                    *count = count.checked_sub(1).expect("availability underflow");
                }
            }
        }
    }
    /// One peer newly has `index` (HAVE). Equivalent to `availability_changed`
    /// for a single set bit, without touching the rest of the bitfield.
    pub(in crate::engine) fn gained(&mut self, index: u32) {
        let index = index as usize;
        if self.availability.len() <= index {
            self.availability.resize((index / 8 + 1) * 8, 0);
        }
        self.availability[index] += 1;
    }
    fn random(&self) -> u64 {
        let mut value = self.random.get();
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.random.set(value);
        value
    }
    /// File selection precedes edge priority and rarity, including during
    /// initial random picking. When sequential is enabled, picks the lowest
    /// piece index within the highest available priority tier; otherwise random
    /// first four verified pieces, then rarest-first with random ties.
    /// Admitted pieces are handled before new selection by the scheduler.
    pub(in crate::engine) fn select_piece<'a, I>(
        &self,
        available: I,
        verified: &[u8],
        verified_count: u32,
    ) -> Option<u32>
    where
        I: IntoIterator<Item = &'a [u8]>,
        I::IntoIter: Clone,
    {
        let remaining = self.remaining_bytes()?;
        if remaining == 0 {
            return None;
        }
        let available = available.into_iter();
        let initial = verified_count < 4;
        let max_rank = (self.max_priority, self.prioritize_first_last);
        let mut best = None;
        let mut rarity = u32::MAX;
        let mut best_rank = (FilePriority::Skip, false);
        let mut ties = 0;
        for (byte, &done) in verified.iter().enumerate() {
            // Skip whole bytes with nothing both offered and still needed.
            let offered = available
                .clone()
                .fold(0u8, |acc, bits| acc | bits.get(byte).copied().unwrap_or(0));
            let mut wanted = offered & !done;
            while wanted != 0 {
                let bit = wanted.leading_zeros();
                wanted &= !(0x80 >> bit);
                let index = byte as u32 * 8 + bit;
                let candidate_priority = if self.priorities.is_empty() {
                    FilePriority::Normal
                } else {
                    self.priorities
                        .get(index as usize)
                        .copied()
                        .unwrap_or(FilePriority::Skip)
                };
                if candidate_priority == FilePriority::Skip
                    || self.pieces.contains_key(&index)
                    || !self.fits(index, remaining)
                {
                    continue;
                }
                let rank = (
                    candidate_priority,
                    self.prioritize_first_last && super::has(&self.edge_pieces, index),
                );
                if rank < best_rank {
                    continue;
                }
                if rank > best_rank {
                    best_rank = rank;
                    rarity = u32::MAX;
                    ties = 0;
                    best = None;
                }
                if self.sequential {
                    if best.is_none() {
                        if rank == max_rank {
                            return Some(index);
                        }
                        best = Some(index);
                    }
                    continue;
                }
                let count = if initial {
                    0
                } else {
                    self.availability.get(index as usize).copied().unwrap_or(0)
                };
                if count < rarity {
                    rarity = count;
                    ties = 0;
                }
                if count == rarity {
                    ties += 1;
                    if self.random().is_multiple_of(ties) {
                        best = Some(index);
                    }
                }
            }
        }
        best
    }
    fn reserve_assembly(
        &self,
        index: u32,
    ) -> Option<Option<std::sync::Arc<crate::engine::storage::assembly::Reservation>>> {
        match &self.assembly {
            None => Some(None),
            Some(budget) => budget
                .reserve(
                    self.byte_budget
                        .as_ref()
                        .expect("bounded picker")
                        .length(index) as u32,
                )
                .map(Some),
        }
    }

    pub(in crate::engine) fn start(&mut self, index: u32) -> io::Result<bool> {
        if !self.can_reserve(index) || self.pieces.contains_key(&index) {
            return Err(io::Error::other(
                "piece concurrency limit or duplicate piece",
            ));
        }
        let Some(assembly) = self.reserve_assembly(index) else {
            return Ok(false);
        };
        let sources = Vec::new();
        let requests = Vec::new();
        self.unrequested(index, true);
        self.pieces.insert(
            index,
            Piece {
                index,
                cursor: 0,
                exhausted_at: None,
                hashing: false,
                reserved: true,
                assembly,
                retries: 0,
                retry_deadline: None,
                isolated: false,
                source: None,
                sources,
                requests,
            },
        );
        Ok(true)
    }
    pub(in crate::engine) fn prefer(&mut self, index: u32, connection: ConnectionId) {
        self.pieces.get_mut(&index).expect("admitted piece").source = Some(connection);
    }
    pub(in crate::engine) fn pin(&mut self, index: u32, connection: ConnectionId) {
        let piece = self.pieces.get_mut(&index).expect("admitted piece");
        piece.isolated = true;
        piece.source = Some(connection);
    }
    pub(in crate::engine) fn piece(&self, index: u32) -> Option<&Piece> {
        self.pieces.get(&index)
    }
    pub(in crate::engine) fn pieces(
        &self,
    ) -> impl DoubleEndedIterator<Item = &Piece> + ExactSizeIterator {
        self.pieces.values()
    }
    pub(in crate::engine) fn requests(&self, index: u32) -> &[Pending] {
        self.piece(index)
            .map_or(&[], |piece| piece.requests.as_slice())
    }
    pub(in crate::engine) fn all_requests(&self) -> impl Iterator<Item = &Pending> {
        self.pieces.values().flat_map(|piece| &piece.requests)
    }
    pub(in crate::engine) fn request_count(&self) -> usize {
        self.requests.len()
    }
    pub(in crate::engine) fn pending(&self, request: BlockRequest) -> Option<&Pending> {
        let position = *self.requests.get(&(request.index, request.begin))?;
        self.piece(request.index)?
            .requests
            .get(position)
            .filter(|pending| pending.request == request)
    }
    pub(in crate::engine) fn finish(&mut self, index: u32) {
        self.unrequested(index, false);
        self.clear_requests(index);
        if let Some(piece) = self.pieces.remove(&index) {
            change_deadline(&mut self.deadlines, piece.retry_deadline, None);
        }
    }
    pub(in crate::engine) fn clear(&mut self) {
        let active: Vec<_> = self.pieces.keys().copied().collect();
        for index in active {
            self.unrequested(index, true);
        }
        self.requests.clear();
        self.deadlines.clear();
        self.not_live = 0;
        self.pieces.clear();
    }
    pub(in crate::engine) fn stall(&self) -> Option<Stall> {
        self.stall
    }
    pub(in crate::engine) fn set_stall(&mut self, reason: Stall) {
        if self.stall != Some(reason) {
            self.stall = Some(reason);
            self.reported = false;
        }
    }
    pub(in crate::engine) fn clear_wait_stall(&mut self) {
        self.stall = None;
        self.reported = false;
    }
    pub(in crate::engine) fn notification(&mut self) -> Option<Event> {
        if self.reported {
            return None;
        }
        let reason = self.stall?;
        self.reported = true;
        Some(Event::Stalled(reason))
    }
    pub(in crate::engine) fn next_deadline(&self) -> Option<Instant> {
        self.deadlines
            .first_key_value()
            .map(|(&deadline, _)| deadline)
    }
    pub(in crate::engine) fn has_assignable_blocks(&self, index: u32) -> bool {
        self.not_live != 0 || super::has(&self.unrequested, index)
    }
    pub(in crate::engine) fn next_request(
        &mut self,
        index: u32,
        layout: &Layout<'_>,
        now: Instant,
    ) -> Option<BlockRequest> {
        if !self.has_assignable_blocks(index) {
            return None;
        }
        if self
            .piece(index)?
            .retry_deadline
            .is_some_and(|due| due > now)
        {
            return None;
        }
        if !self.piece(index)?.reserved {
            if !self.can_reserve(index) {
                return None;
            }
            let assembly = self.reserve_assembly(index)?;
            let piece = self.pieces.get_mut(&index)?;
            piece.reserved = true;
            piece.assembly = assembly;
        }
        if self.not_live != 0 {
            for pending in self.requests(index) {
                if pending.connection.is_none() {
                    if !pending.can_reassign(crate::engine::profile::MAX_REASSIGNMENTS) {
                        let piece = self.pieces.get_mut(&index)?;
                        for request in &mut piece.requests {
                            if request.connection.is_none() {
                                request.reassignments = 0;
                                request.retry_grant = true;
                            }
                        }
                        let deadline = now + crate::engine::profile::STALL_RETRY_INITIAL;
                        change_deadline(&mut self.deadlines, piece.retry_deadline, Some(deadline));
                        piece.retry_deadline = Some(deadline);
                        return None;
                    }
                    return Some(pending.request);
                }
            }
        }
        if !super::has(&self.unrequested, index) {
            return None;
        }
        let full = self.request_count() >= self.window;
        let piece = self.pieces.get_mut(&index)?;
        if piece.hashing {
            return None;
        }
        let request = next_block(piece, layout, crate::engine::profile::BLOCK_LEN);
        if full && request.is_some() {
            return None;
        }
        if let Some(request) = request {
            let end = request.begin + request.length;
            if next_block_at(index, end, layout, crate::engine::profile::BLOCK_LEN).is_none() {
                piece.exhausted_at = Some(end);
            }
        } else {
            let range = layout.piece_range(index).expect("piece index");
            piece.cursor = u32::try_from(range.end - range.start).expect("piece length");
            self.unrequested(index, false);
        }
        request
    }
    /// Endgame starts only after every missing block has a live request.
    pub(in crate::engine) fn endgame(&self) -> bool {
        self.request_count() != 0 && self.unrequested_count == 0 && self.not_live == 0
    }
    pub(in crate::engine) fn accepts_peer(&self, index: u32, connection: ConnectionId) -> bool {
        self.piece(index)
            .is_some_and(|p| !p.isolated || p.source.is_none_or(|s| s == connection))
    }
    pub(in crate::engine) fn admitted(
        &mut self,
        request: BlockRequest,
        connection: ConnectionId,
        deadline: Instant,
        seq: u64,
    ) {
        let count = self.request_count();
        let piece = self.pieces.get_mut(&request.index).expect("piece");
        if let Some(&position) = self.requests.get(&(request.index, request.begin)) {
            let pending = &mut piece.requests[position];
            assert_eq!(pending.request, request);
            set_pending(
                pending,
                Some(connection),
                Some(deadline),
                &mut self.deadlines,
                &mut self.not_live,
            );
            pending.seq = seq;
            if pending.retry_grant {
                pending.retry_grant = false;
            } else {
                pending.reassignments += 1;
            }
        } else {
            assert!(count < self.window, "request window exceeded");
            self.requests
                .insert((request.index, request.begin), piece.requests.len());
            change_deadline(&mut self.deadlines, None, Some(deadline));
            piece.requests.push(Pending {
                request,
                connection: Some(connection),
                deadline: Some(deadline),
                seq,
                reassignments: 0,
                retry_grant: false,
            });
            piece.cursor = request.begin + request.length;
        }
        change_deadline(&mut self.deadlines, piece.retry_deadline, None);
        piece.retry_deadline = None;
        if piece.isolated || piece.source.is_none() {
            piece.source = Some(connection);
        }
        let exhausted = piece.exhausted_at == Some(piece.cursor);
        if exhausted {
            self.unrequested(request.index, false);
        }
        self.clear_wait_stall();
    }
    pub(in crate::engine) fn ready_to_hash(&self, index: u32, layout: &Layout<'_>) -> bool {
        self.piece(index).is_some_and(|p| {
            p.reserved
                && (p.hashing
                    || (p.requests.is_empty()
                        && next_block(p, layout, crate::engine::profile::BLOCK_LEN).is_none()))
        })
    }
    pub(in crate::engine) fn hash_started(&mut self, index: u32) {
        let piece = self.pieces.get_mut(&index).expect("piece");
        piece.hashing = true;
        change_deadline(&mut self.deadlines, piece.retry_deadline, None);
        piece.retry_deadline = None;
        self.unrequested(index, false);
    }
    pub(in crate::engine) fn matching_block(
        &self,
        index: u32,
        begin: u32,
        authorized: &[BlockRequest],
    ) -> Option<&Pending> {
        let position = *self.requests.get(&(index, begin))?;
        let pending = self.piece(index)?.requests.get(position)?;
        authorized.contains(&pending.request).then_some(pending)
    }
    pub(in crate::engine) fn on_block(
        &mut self,
        request: BlockRequest,
        connection: ConnectionId,
    ) -> io::Result<()> {
        let piece = self
            .pieces
            .get_mut(&request.index)
            .ok_or_else(|| io::Error::other("block without piece"))?;
        if piece.sources.len() >= self.source_limit {
            return Err(io::Error::other("block provenance bound violated"));
        }
        let position = *self
            .requests
            .get(&(request.index, request.begin))
            .filter(|&&position| piece.requests[position].request == request)
            .ok_or_else(|| io::Error::other("block without request"))?;
        piece.sources.push((request, connection));
        let removed = piece.requests.swap_remove(position);
        change_deadline(&mut self.deadlines, removed.deadline, None);
        self.not_live -= usize::from(removed.connection.is_none() || removed.deadline.is_none());
        self.requests.remove(&(request.index, request.begin));
        if let Some(moved) = piece.requests.get(position) {
            self.requests
                .insert((moved.request.index, moved.request.begin), position);
        }
        self.clear_wait_stall();
        Ok(())
    }
    pub(in crate::engine) fn used_peer(&self, index: u32, connection: ConnectionId) -> bool {
        self.piece(index).is_some_and(|piece| {
            piece
                .sources
                .iter()
                .any(|(_, source)| *source == connection)
        })
    }
    pub(in crate::engine) fn culprit(&self, index: u32) -> Option<ConnectionId> {
        let sources = &self.piece(index)?.sources;
        let source = sources.first()?.1;
        sources
            .iter()
            .all(|(_, other)| *other == source)
            .then_some(source)
    }
    pub(in crate::engine) fn retry_piece(&mut self, index: u32, now: Instant) -> io::Result<u32> {
        if !self.requests(index).is_empty() {
            return Err(io::Error::other("restart with outstanding requests"));
        }
        let piece = self
            .pieces
            .get_mut(&index)
            .ok_or_else(|| io::Error::other("missing failed piece"))?;
        piece.retries = piece.retries.saturating_add(1);
        let delay = if piece.retries > crate::engine::profile::MAX_PIECE_RETRIES {
            crate::engine::profile::STALL_RETRY_INITIAL
                .saturating_mul(
                    1u32 << piece
                        .retries
                        .saturating_sub(crate::engine::profile::MAX_PIECE_RETRIES)
                        .saturating_sub(1)
                        .min(31),
                )
                .min(crate::engine::profile::STALL_RETRY_MAX)
        } else {
            std::time::Duration::ZERO
        };
        let deadline = now + delay;
        piece.cursor = 0;
        piece.exhausted_at = None;
        piece.sources.clear();
        piece.source = None;
        piece.hashing = false;
        piece.isolated = true;
        change_deadline(&mut self.deadlines, piece.retry_deadline, Some(deadline));
        piece.retry_deadline = Some(deadline);
        if self.byte_budget.is_some() {
            piece.reserved = false;
            piece.assembly = None;
            // Dormant entries are bounded by the metainfo piece count, not the
            // active-piece limit. Retain only retry metadata, not block arrays.
            piece.sources.shrink_to_fit();
            piece.requests.shrink_to_fit();
        }
        let retry = piece.retries;
        self.unrequested(index, true);
        self.clear_wait_stall();
        Ok(retry)
    }
    pub(in crate::engine) fn rejected(
        &mut self,
        request: BlockRequest,
        connection: ConnectionId,
        deadline: Instant,
    ) -> bool {
        if let Some(piece) = self.pieces.get_mut(&request.index)
            && let Some(&position) = self.requests.get(&(request.index, request.begin))
            && let Some(pending) = piece.requests.get_mut(position)
            && pending.request == request
            && pending.connection == Some(connection)
        {
            set_pending(
                pending,
                None,
                Some(deadline),
                &mut self.deadlines,
                &mut self.not_live,
            );
            pending.retry_grant = true;
            // Whole-piece affinity is a preference, not authority to monopolize
            // rejected work. Isolated retries keep one source once blocks are
            // written, but release an unused pin so another peer can try.
            if piece.source == Some(connection)
                && (!piece.isolated
                    || (piece.sources.is_empty()
                        && !piece
                            .requests
                            .iter()
                            .any(|p| p.connection == Some(connection))))
            {
                piece.source = None;
            }
            return true;
        }
        false
    }
    pub(in crate::engine) fn on_retiring(&mut self, connection: ConnectionId) {
        for piece in self.pieces.values_mut() {
            for pending in &mut piece.requests {
                if pending.connection == Some(connection) {
                    set_pending(
                        pending,
                        pending.connection,
                        None,
                        &mut self.deadlines,
                        &mut self.not_live,
                    );
                }
            }
        }
    }
    pub(in crate::engine) fn on_peer_gone(
        &mut self,
        connection: ConnectionId,
        deadline: Instant,
        choke: bool,
    ) {
        for piece in self.pieces.values_mut() {
            for pending in &mut piece.requests {
                if pending.connection == Some(connection) {
                    set_pending(
                        pending,
                        None,
                        Some(deadline),
                        &mut self.deadlines,
                        &mut self.not_live,
                    );
                    pending.retry_grant |= choke;
                }
            }
            if choke
                && piece.source == Some(connection)
                && (!piece.isolated || piece.sources.is_empty())
            {
                piece.source = None;
            }
        }
    }
    pub(in crate::engine) fn release_source(&mut self, index: u32) {
        self.pieces.get_mut(&index).expect("piece").source = None;
    }
    pub(in crate::engine) fn clear_requests(&mut self, index: u32) {
        let Some(piece) = self.pieces.get_mut(&index) else {
            return;
        };
        for pending in &piece.requests {
            self.requests.remove(&(index, pending.request.begin));
            change_deadline(&mut self.deadlines, pending.deadline, None);
            self.not_live -=
                usize::from(pending.connection.is_none() || pending.deadline.is_none());
        }
        piece.requests.clear();
    }
    pub(in crate::engine) fn clear_all_requests(&mut self) {
        self.requests.clear();
        self.not_live = 0;
        for piece in self.pieces.values_mut() {
            for pending in &piece.requests {
                change_deadline(&mut self.deadlines, pending.deadline, None);
            }
            piece.requests.clear();
        }
    }
    pub(in crate::engine) fn tick(&mut self, now: Instant) -> Option<ConnectionId> {
        if self.next_deadline().is_none_or(|deadline| deadline > now) {
            return None;
        }
        let mut expired_piece = false;
        for piece in self.pieces.values_mut() {
            if piece.retry_deadline.is_some_and(|at| at <= now) {
                change_deadline(&mut self.deadlines, piece.retry_deadline, None);
                piece.retry_deadline = None;
                expired_piece = true;
            }
        }
        if expired_piece {
            self.set_stall(Stall::AwaitingPeers);
        }
        while let Some((index, position)) = self.pieces.iter().find_map(|(&index, piece)| {
            piece
                .requests
                .iter()
                .position(|p| p.deadline.is_some_and(|at| at <= now))
                .map(|position| (index, position))
        }) {
            let piece = self.piece(index).expect("piece");
            let pending = &piece.requests[position];
            if let Some(connection) = pending.connection {
                self.on_retiring(connection);
                return Some(connection);
            }
            let pending = &mut self.pieces.get_mut(&index).expect("piece").requests[position];
            set_pending(pending, None, None, &mut self.deadlines, &mut self.not_live);
            self.set_stall(Stall::AwaitingPeers);
        }
        None
    }
}
