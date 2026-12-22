use super::*;

impl Torrent {
    pub(super) fn set_stall(&mut self, reason: Stall) {
        self.picker.set_stall(reason);
    }
    pub(super) fn clear_wait_stall(&mut self) {
        self.picker.clear_wait_stall();
    }
    pub(in crate::engine) fn retry_status(&self) -> crate::engine::torrent::TorrentRetryStatus {
        use crate::engine::torrent::TorrentRetryStatus;
        if let Some(piece) = self
            .picker
            .pieces()
            .filter(|p| p.retries > 0 && p.retry_deadline.is_some_and(|due| due > self.now))
            .min_by_key(|p| p.retry_deadline)
        {
            TorrentRetryStatus::Backoff {
                attempt: piece.retries,
                retry_at: piece.retry_deadline.expect("retry deadline"),
            }
        } else if let Some(piece) = self
            .picker
            .pieces()
            .filter(|p| p.retries > 0)
            .max_by_key(|p| p.retries)
        {
            TorrentRetryStatus::Retrying {
                attempt: piece.retries,
            }
        } else {
            TorrentRetryStatus::Idle
        }
    }
    pub(super) fn turn_over_peers(&mut self) -> io::Result<()> {
        let now = self.now;
        if now < self.turnover_due {
            return Ok(());
        }
        self.turnover_due = now + Duration::from_secs(1);
        self.mark_all_dirty();
        let complete = self.verified_count == self.meta.layout().piece_count();
        let upload_only = self.wanted_complete();
        for position in 0..self.remotes.len() {
            let peer = &mut self.remotes[position];
            if !peer.established || peer.retiring || peer.web_seed {
                continue;
            }
            let uploaded = peer.uploaded;
            if uploaded > peer.last_uploaded {
                peer.last_useful = now;
                peer.last_uploaded = uploaded;
            }
            let seed = upload_only
                && (peer.extensions.upload_only
                    || peer.have_count == self.meta.layout().piece_count());
            if peer.first_needed.is_some() || peer.remote_interested {
                peer.uninteresting_since = None;
            } else {
                peer.uninteresting_since.get_or_insert(now);
            }
            let uninteresting = peer
                .uninteresting_since
                .is_some_and(|at| now.duration_since(at) >= Duration::from_secs(60));
            let waiting_for_upload = peer.remote_interested
                && peer.upload_choked
                && if complete {
                    peer.have_count < self.meta.layout().piece_count()
                } else {
                    self.verified
                        .iter()
                        .zip(&peer.pieces)
                        .any(|(ours, theirs)| ours & !theirs != 0)
                };
            if seed
                || uninteresting
                || (!waiting_for_upload
                    && now.duration_since(peer.last_useful) >= Duration::from_secs(180))
            {
                self.retire_peer(
                    position,
                    io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        if seed {
                            "seed-to-seed connection"
                        } else {
                            "unproductive peer"
                        },
                    ),
                )?;
            }
        }
        Ok(())
    }
    pub(super) fn expire_requests(&mut self) -> io::Result<()> {
        for peer in 0..self.remotes.len() {
            if self.remotes[peer]
                .kept
                .iter()
                .any(|(_, at)| *at <= self.now)
            {
                self.retire_peer(peer, request_timeout())?;
            }
        }
        while let Some(connection) = self.picker.tick(self.now) {
            let position = *self
                .remote_slots
                .get(&connection)
                .ok_or_else(|| io::Error::other("request owner missing"))?;
            self.retire_peer(position, request_timeout())?;
        }
        Ok(())
    }
    pub(super) fn record_ask(&mut self, request: BlockRequest) {
        let count = self
            .asked_counts
            .entry((request.index, request.begin, request.length))
            .or_default();
        *count += 1;
        match *count {
            1 => {
                self.single_asked.push(request);
            }
            2 => {
                self.single_asked.remove_request(&request);
            }
            _ => {}
        }
    }
    pub(super) fn record_unask(&mut self, request: BlockRequest) -> u16 {
        let key = (request.index, request.begin, request.length);
        let count = self
            .asked_counts
            .get_mut(&key)
            .expect("unasked request missing from asked_counts");
        *count -= 1;
        let remaining = *count;
        match remaining {
            0 => {
                self.asked_counts.remove(&key);
                self.single_asked.remove_request(&request);
            }
            1 => {
                self.single_asked.push(request);
            }
            _ => {}
        }
        remaining
    }
    pub(super) fn ask_peer(&mut self, peer: usize, request: BlockRequest) {
        if self.remotes[peer].asked.push(request) {
            self.record_ask(request);
        }
    }
    pub(super) fn unask_peer(&mut self, peer: usize, request: BlockRequest) -> Option<u16> {
        self.remotes[peer]
            .asked
            .remove_request(&request)
            .then(|| self.record_unask(request))
    }
    pub(super) fn clear_peer_asked(&mut self, peer: usize) {
        for index in 0..self.remotes[peer].asked.len() {
            let request = self.remotes[peer].asked[index];
            self.record_unask(request);
        }
        self.remotes[peer].asked.clear();
    }
    pub(super) fn retain_peer_asked(
        &mut self,
        peer: usize,
        mut keep: impl FnMut(&BlockRequest) -> bool,
        mut on_remove: impl FnMut(&mut Self, BlockRequest),
    ) {
        let mut index = 0;
        while index < self.remotes[peer].asked.len() {
            let request = self.remotes[peer].asked[index];
            if keep(&request) {
                index += 1;
            } else {
                self.remotes[peer].asked.remove_request(&request);
                self.record_unask(request);
                on_remove(self, request);
            }
        }
    }
    pub(super) fn schedule_requests(&mut self) -> io::Result<()> {
        if self.write_capacity == 0 {
            return Ok(());
        }
        self.maybe_hash()?;
        self.rescue_overdue()?;
        let count = self.remotes.len();
        for step in 0..count {
            let peer = (self.peer_cursor + step) % count;
            let remote = &self.remotes[peer];
            if !remote.dirty || !ready(remote) || remote.output_blocked {
                continue;
            }
            let connection = remote.connection;
            let window = if remote.web_seed {
                remote
                    .download_rate
                    .window(
                        crate::engine::profile::BLOCK_LEN,
                        crate::engine::profile::WEB_SEED_MAX_REQUESTS as u32,
                    )
                    .max(crate::engine::profile::MAX_REQUEST_QUEUE)
            } else {
                remote.download_rate.window(
                    crate::engine::profile::BLOCK_LEN,
                    remote.extensions.request_queue,
                )
            };
            if self.remotes[peer].asked.len() >= window
                || self.remotes[peer].asked.len() + self.remotes[peer].kept.len()
                    >= peer::MAX_REQUESTS
            {
                continue;
            }
            // Reuse the bounded candidate buffer for this peer's whole window.
            // Only new admission/affinity changes require reordering it.
            self.request_candidates.clear();
            self.request_candidates.extend(
                self.picker
                    .pieces()
                    .filter(|p| {
                        !p.hashing
                            && self.picker.has_assignable_blocks(p.index)
                            && eligible(&self.remotes[peer], p.index)
                            && !self.remotes[peer]
                                .kept
                                .iter()
                                .any(|(r, _)| r.index == p.index)
                            && self.picker.accepts_peer(p.index, connection)
                    })
                    .map(|p| (p.source != Some(connection), p.index)),
            );
            self.request_candidates.sort_unstable();
            while self.remotes[peer].asked.len() < window
                && self.remotes[peer].asked.len() + self.remotes[peer].kept.len()
                    < peer::MAX_REQUESTS
            {
                let request = self
                    .request_candidates
                    .iter()
                    .copied()
                    .find_map(|(_, index)| {
                        self.picker
                            .next_request(index, self.meta.layout(), self.now)
                    });
                let request = if let Some(request) = request {
                    request
                } else {
                    let remote = &self.remotes[peer];
                    let available = if remote.choked || !remote.kept.is_empty() {
                        self.request_available.clone_from(&remote.pieces);
                        if remote.choked {
                            for (bits, allowed) in
                                self.request_available.iter_mut().zip(&remote.allowed_fast)
                            {
                                *bits &= allowed;
                            }
                        }
                        for (request, _) in &remote.kept {
                            clear(&mut self.request_available, request.index);
                        }
                        self.request_available.as_slice()
                    } else {
                        remote.pieces.as_slice()
                    };
                    let Some(index) =
                        self.picker
                            .select_piece([available], &self.verified, self.verified_count)
                    else {
                        break;
                    };
                    if !self.picker.start(index)? {
                        break;
                    }
                    if self.remotes[peer].web_seed {
                        self.picker.pin(index, connection);
                    } else {
                        self.picker.prefer(index, connection);
                    }
                    self.request_candidates.push((false, index));
                    self.request_candidates.sort_unstable();
                    // Padding-only pieces go directly to read-back verification.
                    let Some(request) =
                        self.picker
                            .next_request(index, self.meta.layout(), self.now)
                    else {
                        self.maybe_hash()?;
                        continue;
                    };
                    request
                };
                let deadline = self.now + crate::engine::profile::REQUEST_TIMEOUT;
                let was_idle = self.remotes[peer].asked.is_empty();
                if !self.remotes[peer].asked.contains(&request) {
                    if !self.send(peer, Message::Request(request))? {
                        break;
                    }
                    self.ask_peer(peer, request);
                }
                self.remotes[peer].download_rate.start(self.now, was_idle);

                self.remotes[peer].next_request_seq += 1;
                let seq = self.remotes[peer].next_request_seq;
                self.picker.admitted(request, connection, deadline, seq);
                let affinity =
                    self.picker.piece(request.index).expect("piece").source != Some(connection);
                if let Some(candidate) = self
                    .request_candidates
                    .iter_mut()
                    .find(|p| p.1 == request.index)
                    && candidate.0 != affinity
                {
                    candidate.0 = affinity;
                    self.request_candidates.sort_unstable();
                }
            }
        }
        if count > 0 {
            self.peer_cursor = (self.peer_cursor + 1) % count;
        }
        self.schedule_endgame()?;
        self.maybe_hash()?;
        Ok(())
    }
    fn assign_duplicates(&mut self, use_grace: bool) -> io::Result<()> {
        const ENDGAME_GRACE: Duration = Duration::from_millis(250);
        if self.endgame_candidates.is_empty() {
            if use_grace {
                self.endgame_grace = None;
            }
            return Ok(());
        }
        self.endgame_peers.clear();
        let mut max_busy_rate = 0u64;
        for (peer, remote) in self.remotes.iter().enumerate() {
            if !ready(remote) || remote.web_seed {
                continue;
            }
            let window = remote.download_rate.window(
                crate::engine::profile::BLOCK_LEN,
                remote.extensions.request_queue,
            );
            let rate = remote
                .download_rate
                .recent_rate(self.now, !remote.asked.is_empty());
            if !remote.output_blocked
                && remote.asked.len() < window
                && remote.asked.len() + remote.kept.len() < peer::MAX_REQUESTS
            {
                self.endgame_peers.push((rate, peer, window));
            } else if rate > max_busy_rate {
                max_busy_rate = rate;
            }
        }
        if self.endgame_peers.is_empty() {
            if use_grace && self.endgame_grace.is_some_and(|due| self.now < due) {
                self.endgame_grace = None;
            }
            return Ok(());
        }
        // Prefer peers with recent useful download throughput so silent or slow peers
        // at lower slot indices do not consume the sole duplicate copy.
        self.endgame_peers
            .sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let defer_to_faster = !use_grace || self.endgame_grace.is_none_or(|due| self.now < due);
        let mut deferred = false;
        for index in 0..self.endgame_peers.len() {
            if self.endgame_candidates.is_empty() {
                break;
            }
            let (peer_rate, peer, window) = self.endgame_peers[index];
            let mut cursor = 0;
            while cursor < self.endgame_candidates.len()
                && self.remotes[peer].asked.len() < window
                && self.remotes[peer].asked.len() + self.remotes[peer].kept.len()
                    < peer::MAX_REQUESTS
            {
                let (request, owner, prefer_fast) = self.endgame_candidates[cursor];
                let remote = &self.remotes[peer];
                if owner == remote.connection
                    || !eligible(remote, request.index)
                    || remote.asked.contains(&request)
                    || remote.kept.iter().any(|(r, _)| *r == request)
                {
                    cursor += 1;
                    continue;
                }
                // Defer handing the sole duplicate to an unproven or much slower peer
                // while a proven eligible alternative is momentarily window-full or
                // outbound-queue backpressured. Endgame bounds deferral with a 250 ms
                // grace timer; mid-download rescue bounds preference by request age
                // and never touches endgame_grace.
                let proven_busy = prefer_fast
                    && defer_to_faster
                    && max_busy_rate > 0
                    && (peer_rate == 0 || max_busy_rate >= peer_rate.saturating_mul(4))
                    && self.remotes.iter().any(|alt| {
                        if alt.connection == owner
                            || alt.connection == remote.connection
                            || !ready(alt)
                            || alt.web_seed
                            || !eligible(alt, request.index)
                            || alt.asked.contains(&request)
                            || alt.kept.iter().any(|(r, _)| *r == request)
                        {
                            return false;
                        }
                        let alt_window = alt.download_rate.window(
                            crate::engine::profile::BLOCK_LEN,
                            alt.extensions.request_queue,
                        );
                        if !alt.output_blocked
                            && alt.asked.len() < alt_window
                            && alt.asked.len() + alt.kept.len() < peer::MAX_REQUESTS
                        {
                            return false;
                        }
                        let alt_rate = alt
                            .download_rate
                            .recent_rate(self.now, !alt.asked.is_empty());
                        alt_rate > 0 && (peer_rate == 0 || alt_rate >= peer_rate.saturating_mul(4))
                    });
                if proven_busy {
                    if use_grace {
                        self.endgame_grace.get_or_insert(self.now + ENDGAME_GRACE);
                    }
                    deferred = true;
                    cursor += 1;
                    continue;
                }
                let was_idle = remote.asked.is_empty();
                if !self.send(peer, Message::Request(request))? {
                    max_busy_rate = max_busy_rate.max(peer_rate);
                    break;
                }
                self.ask_peer(peer, request);
                self.remotes[peer].download_rate.start(self.now, was_idle);
                if self.remotes[peer].asked.len() >= window
                    || self.remotes[peer].asked.len() + self.remotes[peer].kept.len()
                        >= peer::MAX_REQUESTS
                {
                    max_busy_rate = max_busy_rate.max(peer_rate);
                }
                self.endgame_candidates.swap_remove(cursor);
            }
        }
        if use_grace && !deferred {
            self.endgame_grace = None;
        }
        Ok(())
    }
    fn rescue_overdue(&mut self) -> io::Result<()> {
        const SKIP_AGE: Duration = Duration::from_secs(5);
        const PREFER_FAST: Duration = Duration::from_secs(2);
        const SKIP_DISTANCE: u64 = 16;
        const SCAN_INTERVAL: Duration = Duration::from_secs(1);
        const RETRY_INTERVAL: Duration = Duration::from_millis(250);
        if self.picker.endgame() || self.single_asked.is_empty() {
            self.rescue_due = None;
            return Ok(());
        }
        let timeout = crate::engine::profile::REQUEST_TIMEOUT;
        if self
            .picker
            .next_deadline()
            .is_none_or(|deadline| self.now + (timeout - SKIP_AGE) < deadline)
        {
            self.rescue_due = None;
            return Ok(());
        }
        if self.rate_waiting() || self.rescue_due.is_some_and(|at| self.now < at) {
            return Ok(());
        }
        // Avoid scanning single_asked while every eligible peer is full or output-blocked;
        // leaving rescue_due unset lets the first freed slot rescue before normal scheduling.
        let any_free = self.remotes.iter().any(|remote| {
            if !ready(remote) || remote.web_seed || remote.output_blocked {
                return false;
            }
            let window = remote.download_rate.window(
                crate::engine::profile::BLOCK_LEN,
                remote.extensions.request_queue,
            );
            remote.asked.len() < window
                && remote.asked.len() + remote.kept.len() < peer::MAX_REQUESTS
        });
        if !any_free {
            return Ok(());
        }
        let skip_cutoff = self.now + (timeout - SKIP_AGE);
        let fallback_cutoff = self.now + (timeout - SKIP_AGE - PREFER_FAST);
        self.endgame_candidates.clear();
        for &request in self.single_asked.iter() {
            let Some(pending) = self.picker.pending(request) else {
                continue;
            };
            let (Some(owner), Some(deadline)) = (pending.connection, pending.deadline) else {
                continue;
            };
            if skip_cutoff < deadline
                || self
                    .picker
                    .piece(request.index)
                    .is_none_or(|piece| piece.isolated)
            {
                continue;
            }
            let Some(&owner_slot) = self.remote_slots.get(&owner) else {
                continue;
            };
            if self.remotes[owner_slot].max_delivered_seq >= pending.seq + SKIP_DISTANCE {
                self.endgame_candidates
                    .push((request, owner, deadline > fallback_cutoff));
            }
        }
        if self.endgame_candidates.is_empty() {
            self.rescue_due = Some(self.now + SCAN_INTERVAL);
            return Ok(());
        }
        self.assign_duplicates(false)?;
        // Bound repeated single_asked scans if remaining overdue blocks could not be
        // placed immediately (e.g. only unrelated peers had free slots or the alternative
        // is output-blocked).
        self.rescue_due = Some(
            self.now
                + if self.endgame_candidates.is_empty() {
                    SCAN_INTERVAL
                } else {
                    RETRY_INTERVAL
                },
        );
        Ok(())
    }
    pub(super) fn schedule_endgame(&mut self) -> io::Result<()> {
        // Stalled duplicates must not block unrelated endgame requests.
        if !self.picker.endgame() || self.single_asked.is_empty() {
            self.endgame_grace = None;
            return Ok(());
        }
        // Build duplicate-eligible candidates once per pass from single-copy requests.
        self.endgame_candidates.clear();
        for &request in self.single_asked.iter() {
            let Some(pending) = self.picker.pending(request) else {
                continue;
            };
            let Some(owner) = pending.connection else {
                continue;
            };
            if self
                .picker
                .piece(request.index)
                .is_some_and(|piece| !piece.isolated)
            {
                self.endgame_candidates.push((request, owner, true));
            }
        }
        self.assign_duplicates(true)
    }
}
