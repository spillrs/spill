use std::{
    cell::Cell,
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

pub(in crate::engine) struct Budget {
    permits: Arc<Semaphore>,
    changed: watch::Sender<()>,
    waiting: Mutex<VecDeque<u64>>,
    waiting_count: Arc<AtomicUsize>,
    next: AtomicU64,
    pub(in crate::engine) bytes: u32,
}

impl Budget {
    pub(super) fn new(bytes: u32) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(bytes as usize)),
            changed: watch::channel(()).0,
            waiting: Mutex::default(),
            waiting_count: Arc::default(),
            next: AtomicU64::default(),
            bytes,
        }
    }

    pub(in crate::engine) fn register(self: &Arc<Self>) -> Contender {
        Contender {
            budget: self.clone(),
            id: self.next.fetch_add(1, Ordering::Relaxed),
            waiting: Cell::new(false),
            attempted: Cell::new(false),
        }
    }

    pub(in crate::engine) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}

pub(in crate::engine) struct Contender {
    pub(in crate::engine) budget: Arc<Budget>,
    id: u64,
    waiting: Cell<bool>,
    attempted: Cell<bool>,
}

impl Contender {
    pub(in crate::engine) fn reserve(&self, logical: u32) -> Option<Arc<Reservation>> {
        self.attempted.set(true);
        let mut waiting = self.budget.waiting.lock().unwrap();
        // Do not let smaller arrivals consume the head waiter's next reservation.
        if waiting.front().is_none_or(|head| *head == self.id)
            && let Ok(permit) = self
                .budget
                .permits
                .clone()
                .try_acquire_many_owned(logical * 2)
        {
            if self.waiting.replace(false) {
                waiting.pop_front();
                self.budget
                    .waiting_count
                    .store(waiting.len(), Ordering::Release);
                if !waiting.is_empty() {
                    self.budget.changed.send_replace(());
                }
            }
            return Some(Arc::new(Reservation {
                permit: Some(permit),
                changed: self.budget.changed.clone(),
                waiting_count: self.budget.waiting_count.clone(),
            }));
        }
        if !self.waiting.replace(true) {
            waiting.push_back(self.id);
            self.budget
                .waiting_count
                .store(waiting.len(), Ordering::Release);
        }
        None
    }

    pub(in crate::engine) fn finish_pass(&self) {
        if !self.attempted.replace(false) {
            self.withdraw();
        }
    }

    fn withdraw(&self) {
        if self.waiting.replace(false) {
            let mut waiting = self.budget.waiting.lock().unwrap();
            let head = waiting.front() == Some(&self.id);
            waiting.retain(|&id| id != self.id);
            self.budget
                .waiting_count
                .store(waiting.len(), Ordering::Release);
            if head && !waiting.is_empty() {
                self.budget.changed.send_replace(());
            }
        }
    }
}

impl Drop for Contender {
    fn drop(&mut self) {
        self.withdraw();
    }
}

pub(in crate::engine) struct Reservation {
    permit: Option<OwnedSemaphorePermit>,
    changed: watch::Sender<()>,
    waiting_count: Arc<AtomicUsize>,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        drop(self.permit.take());
        if self.waiting_count.load(Ordering::Acquire) != 0 {
            self.changed.send_replace(());
        }
    }
}
