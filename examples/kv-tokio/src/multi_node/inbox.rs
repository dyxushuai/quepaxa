//! Wakeable bounded per-shard event inbox, reliable control queue, and lossless WAL mailbox.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use quepaxa_multi::BatchPersistId;
use tokio::sync::mpsc as tmpsc;

use super::ShardEv;
use crate::sync::{Arc, Condvar, Mutex};

/// Maximum queued events processed per shard loop turn before draining WAL/timers.
pub const SHARD_BATCH_CAP: usize = 512;

/// Outcome of waiting on [`ShardInbox::recv`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvStatus {
    Events,
    Timeout,
    Shutdown,
    Closed,
}

#[derive(Default, Debug)]
struct BellState {
    rung: bool,
    waiting: bool,
}

#[derive(Default, Debug)]
struct Bell {
    state: Mutex<BellState>,
    rung: Condvar,
}

impl Wake for Bell {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        let waiting = {
            let mut state = self.state.lock().expect("shard bell lock poisoned");
            state.rung = true;
            state.waiting
        };
        if waiting {
            self.rung.notify_one();
        }
    }
}

impl Bell {
    fn wait(&self, until: Option<Instant>) {
        let mut state = self.state.lock().expect("shard bell lock poisoned");
        state.waiting = true;
        while !state.rung {
            state = match until.map(|t| t.saturating_duration_since(Instant::now())) {
                None => self.rung.wait(state).expect("shard bell lock poisoned"),
                Some(Duration::ZERO) => break,
                Some(wait) => self.rung.wait_timeout(state, wait).expect("shard bell lock poisoned").0,
            };
        }
        *state = BellState::default();
    }
}

/// Lossless completion queue between `WalEngine` and a shard worker.
#[derive(Clone, Default, Debug)]
pub struct WalMailbox {
    reports: Arc<Mutex<Vec<(BatchPersistId, bool)>>>,
}

impl WalMailbox {
    /// Pushes one `(batch_id, ok)` completion without blocking.
    pub fn push(&self, id: BatchPersistId, ok: bool) {
        self.reports.lock().expect("wal mailbox lock poisoned").push((id, ok));
    }

    /// Drains all pending WAL completions into `out`.
    pub fn drain_into(&self, out: &mut Vec<(BatchPersistId, bool)>) {
        let mut guard = self.reports.lock().expect("wal mailbox lock poisoned");
        out.append(&mut guard);
    }
}

/// Reliable lossless control mailbox + atomic shutdown signal sharing the shard [`Bell`].
#[derive(Clone, Default, Debug)]
pub struct CtrlMailbox {
    queue: Arc<Mutex<VecDeque<ShardEv>>>,
    shutdown: Arc<AtomicBool>,
    idle: Arc<AtomicBool>,
    wakeups: Arc<AtomicU64>,
    timeout_wakeups: Arc<AtomicU64>,
    snapshots_installed: Arc<AtomicU64>,
    bell: std::sync::Arc<Bell>,
}

impl CtrlMailbox {
    /// Enqueues a reliable control event (`CreateSplitChild`, `InstallMergedKv`, etc.) and wakes
    /// the shard worker immediately.
    pub fn push(&self, ev: ShardEv) {
        self.queue.lock().expect("ctrl mailbox lock poisoned").push_back(ev);
        self.bell.wake_by_ref();
    }

    /// Marks the shard for shutdown and wakes it immediately without ever dropping on full queues.
    pub fn trigger_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.bell.wake_by_ref();
    }

    /// Returns whether shutdown has been requested.
    #[must_use]
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// Drains all pending control events into `out`.
    pub fn drain_into(&self, out: &mut Vec<ShardEv>) {
        let mut g = self.queue.lock().expect("ctrl mailbox lock poisoned");
        out.extend(g.drain(..));
    }

    /// Updates the shard worker's latest `MultiShard::is_idle()` observation.
    pub fn set_idle(&self, idle: bool) {
        self.idle.store(idle, Ordering::Release);
    }

    /// Returns whether the shard worker last observed `MultiShard::is_idle() == true`.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.idle.load(Ordering::Acquire)
    }

    /// Returns `(bell_wakeups, timeout_wakeups)`.
    #[must_use]
    pub fn wakeup_counts(&self) -> (u64, u64) {
        (self.wakeups.load(Ordering::Acquire), self.timeout_wakeups.load(Ordering::Acquire))
    }

    /// Records one completed snapshot disk + core + KV install.
    pub fn note_snapshot_installed(&self) {
        self.snapshots_installed.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns snapshots installed on this shard.
    #[must_use]
    pub fn snapshots_installed(&self) -> u64 {
        self.snapshots_installed.load(Ordering::Acquire)
    }
}

/// Exclusive bounded event receiver + reliable [`CtrlMailbox`] for one [`ShardWorker`](super::worker::ShardWorker).
pub struct ShardInbox {
    rx: tmpsc::Receiver<ShardEv>,
    ctrl: CtrlMailbox,
    waker: Waker,
}

impl ShardInbox {
    /// Wraps `rx` with a default [`CtrlMailbox`].
    #[allow(dead_code, reason = "used by shuttle multi-group tests")]
    #[must_use]
    pub fn new(rx: tmpsc::Receiver<ShardEv>) -> Self {
        Self::with_ctrl(rx, CtrlMailbox::default())
    }

    /// Wraps `rx` and `ctrl` using `ctrl`'s shared [`Bell`].
    #[must_use]
    pub fn with_ctrl(rx: tmpsc::Receiver<ShardEv>, ctrl: CtrlMailbox) -> Self {
        let waker = Waker::from(ctrl.bell.clone());
        Self { rx, ctrl, waker }
    }

    /// Receives reliable control events and up to [`SHARD_BATCH_CAP`] queued bounded events,
    /// sleeping until `deadline` if idle.
    pub fn recv(&mut self, deadline: Option<Instant>, out: &mut Vec<ShardEv>) -> RecvStatus {
        let mut cx = Context::from_waker(&self.waker);
        loop {
            self.ctrl.drain_into(out);
            if self.ctrl.is_shutdown() {
                return RecvStatus::Shutdown;
            }
            let mut count = 0usize;
            while count < SHARD_BATCH_CAP {
                match self.rx.poll_recv(&mut cx) {
                    Poll::Ready(Some(ev)) => {
                        out.push(ev);
                        count += 1;
                    }
                    Poll::Ready(None) => {
                        return if out.is_empty() { RecvStatus::Closed } else { RecvStatus::Events };
                    }
                    Poll::Pending => break,
                }
            }
            if !out.is_empty() {
                return RecvStatus::Events;
            }
            if deadline.is_some_and(|t| t <= Instant::now()) {
                self.ctrl.timeout_wakeups.fetch_add(1, Ordering::Relaxed);
                return RecvStatus::Timeout;
            }
            self.ctrl.bell.wait(deadline);
            self.ctrl.wakeups.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Drains any remaining events from `ctrl` and `rx` during worker shutdown so held permits can
    /// be returned cleanly.
    pub fn drain_remaining(&mut self, out: &mut Vec<ShardEv>) {
        self.rx.close();
        self.ctrl.drain_into(out);
        while let Ok(ev) = self.rx.try_recv() {
            out.push(ev);
        }
    }
}
