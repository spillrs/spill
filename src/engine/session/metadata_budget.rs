//! Session-wide receive memory budget for concurrent magnet metadata resolutions.
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::watch;

pub(in crate::engine) struct Budget {
    limit: usize,
    state: Mutex<State>,
    changed: watch::Sender<()>,
    next_id: AtomicU64,
}

#[derive(Default)]
struct State {
    used: usize,
    /// Active borrowers in admission order; the front borrower has priority so
    /// concurrent partial assemblies cannot deadlock on the shared limit.
    borrowers: VecDeque<(u64, usize)>,
    head_starved: bool,
}

impl Budget {
    pub(in crate::engine) fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::default(),
            changed: watch::channel(()).0,
            next_id: AtomicU64::default(),
        }
    }

    pub(in crate::engine) fn lease(self: &Arc<Self>) -> Lease {
        Lease {
            budget: self.clone(),
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            held: 0,
        }
    }

    pub(in crate::engine) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}

pub(in crate::engine) struct Lease {
    budget: Arc<Budget>,
    id: u64,
    held: usize,
}

impl Lease {
    pub(in crate::engine) fn limit(&self) -> usize {
        self.budget.limit
    }

    pub(in crate::engine) fn held(&self) -> usize {
        self.held
    }

    /// True when the priority borrower is waiting for memory and this lease
    /// should hold off starting new work (or yield its partial assembly).
    pub(in crate::engine) fn is_blocked_by_priority(&self) -> bool {
        let state = self.budget.state.lock().unwrap();
        state.head_starved
            && state
                .borrowers
                .front()
                .is_some_and(|&(id, _)| id != self.id)
    }

    /// True when the priority borrower is waiting for memory and this lease
    /// currently holds bytes that must be yielded to prevent deadlock.
    pub(in crate::engine) fn should_yield(&self) -> bool {
        self.held > 0 && self.is_blocked_by_priority()
    }

    /// Reserve enough capacity to cover `required`, opportunistically growing
    /// up to `preferred` when budget headroom allows.
    pub(in crate::engine) fn try_reserve(
        &mut self,
        required: usize,
        preferred: usize,
    ) -> Option<usize> {
        let preferred = preferred.max(required);
        if required <= self.held {
            return Some(self.held);
        }
        let mut state = self.budget.state.lock().unwrap();
        let pos = state.borrowers.iter().position(|&(id, _)| id == self.id);
        let is_head = match pos {
            Some(0) => true,
            Some(_) => false,
            None => state.borrowers.is_empty(),
        };
        if state.head_starved && !is_head {
            return None;
        }
        let available = self.budget.limit.saturating_sub(state.used);
        let need_delta = required - self.held;
        if need_delta > available {
            if is_head && !state.head_starved {
                state.head_starved = true;
                self.budget.changed.send_replace(());
            }
            return None;
        }
        let grant_delta = (preferred - self.held).min(available);
        state.used += grant_delta;
        self.held += grant_delta;
        if let Some(pos) = pos {
            state.borrowers[pos].1 = self.held;
        } else {
            state.borrowers.push_back((self.id, self.held));
        }
        if is_head && state.head_starved {
            state.head_starved = false;
            self.budget.changed.send_replace(());
        }
        Some(self.held)
    }

    pub(in crate::engine) fn shrink_to(&mut self, target: usize) {
        if target >= self.held {
            return;
        }
        if target == 0 {
            self.release();
            return;
        }
        let mut state = self.budget.state.lock().unwrap();
        let freed = self.held - target;
        state.used -= freed;
        self.held = target;
        if let Some(pos) = state.borrowers.iter().position(|&(id, _)| id == self.id) {
            state.borrowers[pos].1 = target;
            if pos == 0 {
                state.head_starved = false;
            }
        }
        self.budget.changed.send_replace(());
    }

    pub(in crate::engine) fn release(&mut self) {
        let mut state = self.budget.state.lock().unwrap();
        let Some(pos) = state.borrowers.iter().position(|&(id, _)| id == self.id) else {
            assert_eq!(self.held, 0);
            return;
        };
        let (_, held) = state.borrowers.remove(pos).expect("borrower entry");
        assert_eq!(held, self.held);
        state.used -= held;
        self.held = 0;
        if pos == 0 {
            state.head_starved = false;
        }
        self.budget.changed.send_replace(());
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.release();
    }
}
