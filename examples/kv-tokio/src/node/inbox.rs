//! Wakeable bounded event inbox for the replica event loop thread.

use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use tokio::sync::mpsc as tmpsc;

use super::Ev;
use crate::sync::{Condvar, Mutex};

/// How many queued events are handled before their persists are flushed together.
pub const GROUP: usize = 512;

pub enum Received {
    /// At least one event, in the batch.
    Events,
    Timeout,
    /// Every sender is gone.
    Closed,
}

/// The event loop's end of the bounded event queue. IO tasks await room in it (`send`), so
/// a busy loop holds them back without polling; the loop sleeps while the queue is empty,
/// and the queue's waker rings the bell to wake it.
pub struct Inbox {
    rx: tmpsc::Receiver<Ev>,
    bell: std::sync::Arc<Bell>,
    waker: Waker,
}

/// A wake-up that outlives the moment it is rung: one rung between the loop's poll and its
/// wait ends that wait at once. A lock and a condition variable rather than thread parking,
/// whose spurious wake-ups shuttle would explore as an endless poll loop.
#[derive(Default)]
struct Bell {
    state: Mutex<BellState>,
    rung: Condvar,
}

#[derive(Default)]
struct BellState {
    rung: bool,
    /// The loop waits: only then does a ring notify (a system call).
    waiting: bool,
}

impl Wake for Bell {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        let waiting = {
            let mut state = self.state.lock().expect("bell lock poisoned");
            state.rung = true;
            state.waiting
        };
        // After unlocking: the woken loop would otherwise block on the lock at once.
        if waiting {
            self.rung.notify_one();
        }
    }
}

impl Bell {
    /// Waits until rung or `until` (for ever if `None`), and unrings.
    fn wait(&self, until: Option<Instant>) {
        let mut state = self.state.lock().expect("bell lock poisoned");
        state.waiting = true;
        while !state.rung {
            state = match until.map(|t| t.saturating_duration_since(Instant::now())) {
                None => self.rung.wait(state).expect("bell lock poisoned"),
                Some(Duration::ZERO) => break,
                Some(wait) => self.rung.wait_timeout(state, wait).expect("bell lock poisoned").0,
            };
        }
        *state = BellState::default();
    }
}

impl Inbox {
    pub fn new(rx: tmpsc::Receiver<Ev>) -> Self {
        let bell = std::sync::Arc::new(Bell::default());
        Self { rx, waker: Waker::from(bell.clone()), bell }
    }

    /// Up to `GROUP + 1` queued events into `batch`, waiting for the first until `until`
    /// (for ever if `None`). Taken together, their queue slots are released at once: one
    /// wake-up of the senders waiting for room rather than one per event.
    pub fn recv(&mut self, until: Option<Instant>, batch: &mut Vec<Ev>) -> Received {
        let mut cx = Context::from_waker(&self.waker);
        // No spinning before the wait: measured, it cost CPU at low load and throughput at
        // overload, where the loop shares its CPUs with the IO workers it waits on.
        loop {
            match self.rx.poll_recv_many(&mut cx, batch, GROUP + 1) {
                Poll::Ready(0) => return Received::Closed,
                Poll::Ready(_) => return Received::Events,
                Poll::Pending if until.is_some_and(|t| t <= Instant::now()) => return Received::Timeout,
                Poll::Pending => self.bell.wait(until),
            }
        }
    }
}
