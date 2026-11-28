//! Shared payload accounting and async capacity notifications. Core supplies its
//! clock to take(); transports wait on the same budgets without an adapter layer.
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::watch;

const SCALE: i128 = 1_000_000_000;
const BLOCK: u64 = 16 * 1024;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(in crate::engine) struct Limits {
    pub down: u64,
    pub up: u64,
}
#[derive(Clone, Copy)]
pub(in crate::engine) enum Direction {
    Down,
    Up,
}
#[derive(Default)]
pub(in crate::engine) struct Bucket {
    pub(in crate::engine) rate: u64,
    credit: i128,
    at: Option<Instant>,
}
impl Bucket {
    pub(in crate::engine) fn new(rate: u64, now: Instant) -> Self {
        Self {
            rate,
            credit: if rate == 0 {
                0
            } else {
                i128::from(rate.max(BLOCK)) * SCALE
            },
            at: Some(now),
        }
    }
    fn capacity(&self) -> i128 {
        i128::from(self.rate.max(BLOCK)) * SCALE
    }
    pub(in crate::engine) fn refill(&mut self, now: Instant) {
        if self.rate != 0 {
            let missing = self.capacity() - self.credit;
            let nanos = self
                .at
                .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
                .as_nanos()
                .min((missing / i128::from(self.rate) + 1) as u128);
            self.credit =
                (self.credit + nanos as i128 * i128::from(self.rate)).min(self.capacity());
        }
        self.at = Some(now);
    }
    pub(in crate::engine) fn delay(&self, bytes: u32) -> u64 {
        if self.rate == 0 {
            return 0;
        }
        let needed = (i128::from(bytes) * SCALE).min(self.capacity()) - self.credit;
        if needed <= 0 {
            0
        } else {
            ((needed + i128::from(self.rate) - 1) / i128::from(self.rate)) as u64
        }
    }
    pub(in crate::engine) fn debit(&mut self, bytes: u32) {
        if self.rate != 0 {
            self.credit -= i128::from(bytes) * SCALE;
        }
    }
    fn refund(&mut self, bytes: u32) {
        if self.rate != 0 {
            self.credit = (self.credit + i128::from(bytes) * SCALE).min(self.capacity());
        }
    }
    fn set(&mut self, rate: u64, now: Instant) {
        self.refill(now);
        if self.rate == 0 && rate != 0 {
            self.credit = i128::from(rate.max(BLOCK)) * SCALE;
        }
        self.rate = rate;
        self.credit = if rate == 0 {
            0
        } else {
            self.credit.min(self.capacity())
        };
    }
}
#[derive(Default)]
struct State {
    down: Bucket,
    up: Bucket,
}
impl State {
    fn bucket(&mut self, direction: Direction) -> &mut Bucket {
        match direction {
            Direction::Down => &mut self.down,
            Direction::Up => &mut self.up,
        }
    }
}
struct Inner {
    state: Mutex<State>,
    down_rate: AtomicU64,
    up_rate: AtomicU64,
    changed: watch::Sender<()>,
}
#[derive(Clone)]
pub(in crate::engine) struct Budget(Arc<Inner>);
impl Default for Budget {
    fn default() -> Self {
        Self::new(Limits::default())
    }
}
impl Budget {
    pub(in crate::engine) fn new(limits: Limits) -> Self {
        let now = tokio::time::Instant::now().into_std();
        Self(Arc::new(Inner {
            state: Mutex::new(State {
                down: Bucket::new(limits.down, now),
                up: Bucket::new(limits.up, now),
            }),
            down_rate: AtomicU64::new(limits.down),
            up_rate: AtomicU64::new(limits.up),
            changed: watch::channel(()).0,
        }))
    }
    pub(in crate::engine) fn limits(&self) -> Limits {
        Limits {
            down: self.0.down_rate.load(Ordering::Relaxed),
            up: self.0.up_rate.load(Ordering::Relaxed),
        }
    }
    pub(in crate::engine) fn set(&self, now: Instant, limits: Limits) {
        let mut state = self.0.state.lock().unwrap();
        if state.down.rate == limits.down && state.up.rate == limits.up {
            return;
        }
        state.down.set(limits.down, now);
        state.up.set(limits.up, now);
        self.0.down_rate.store(limits.down, Ordering::Relaxed);
        self.0.up_rate.store(limits.up, Ordering::Relaxed);
        drop(state);
        self.0.changed.send_replace(());
    }
}
#[derive(Clone)]
pub(in crate::engine) struct Throttle {
    global: Budget,
    local: Budget,
}
impl Throttle {
    pub(in crate::engine) fn new(global: Budget, local: Budget) -> Self {
        assert!(!Arc::ptr_eq(&global.0, &local.0));
        Self { global, local }
    }
    pub(in crate::engine) fn limited(&self, direction: Direction) -> bool {
        let rate = |budget: &Budget| match direction {
            Direction::Down => budget.0.down_rate.load(Ordering::Relaxed),
            Direction::Up => budget.0.up_rate.load(Ordering::Relaxed),
        };
        rate(&self.global) != 0 || rate(&self.local) != 0
    }
    pub(in crate::engine) fn take(
        &self,
        now: Instant,
        direction: Direction,
        bytes: u32,
    ) -> Result<Permit, Instant> {
        if bytes == 0 || !self.limited(direction) {
            return Ok(Permit(None));
        }
        let mut global = self.global.0.state.lock().unwrap();
        let mut local = self.local.0.state.lock().unwrap();
        let a = global.bucket(direction);
        let b = local.bucket(direction);
        a.refill(now);
        b.refill(now);
        let delay = a.delay(bytes).max(b.delay(bytes));
        if delay != 0 {
            return Err(now + Duration::from_nanos(delay));
        }
        let charged = (a.rate != 0, b.rate != 0);
        a.debit(bytes);
        b.debit(bytes);
        Ok(Permit(Some((self.clone(), direction, bytes, charged))))
    }
    pub(in crate::engine) fn set_local(&self, now: Instant, limits: Limits) {
        self.local.set(now, limits);
    }
    pub(in crate::engine) fn changes(&self) -> Changes {
        Changes {
            global: self.global.0.changed.subscribe(),
            local: self.local.0.changed.subscribe(),
        }
    }
    pub(in crate::engine) async fn acquire(&self, direction: Direction, bytes: u32) -> Permit {
        let mut changes = self.changes();
        loop {
            match self.take(tokio::time::Instant::now().into_std(), direction, bytes) {
                Ok(permit) => return permit,
                Err(deadline) => tokio::select! {
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {},
                    _ = changes.changed() => {},
                },
            }
        }
    }
}
pub(in crate::engine) struct Changes {
    global: watch::Receiver<()>,
    local: watch::Receiver<()>,
}
impl Changes {
    pub(in crate::engine) async fn changed(&mut self) {
        tokio::select! { _ = self.global.changed() => {}, _ = self.local.changed() => {} }
    }
}
pub(in crate::engine) struct Permit(Option<(Throttle, Direction, u32, (bool, bool))>);
impl Permit {
    pub(in crate::engine) fn commit(mut self) {
        self.0 = None;
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        if let Some((throttle, direction, bytes, charged)) = self.0.take() {
            if charged.0 {
                throttle
                    .global
                    .0
                    .state
                    .lock()
                    .unwrap()
                    .bucket(direction)
                    .refund(bytes);
                throttle.global.0.changed.send_replace(());
            }
            if charged.1 {
                throttle
                    .local
                    .0
                    .state
                    .lock()
                    .unwrap()
                    .bucket(direction)
                    .refund(bytes);
                throttle.local.0.changed.send_replace(());
            }
        }
    }
}
