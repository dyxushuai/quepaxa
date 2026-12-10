//! Reusable condition-variable wake-up [`Bell`] implementing [`std::task::Wake`].

use std::task::Wake;
use std::time::{Duration, Instant};

use crate::sync::{Condvar, Mutex};

#[derive(Default, Debug)]
struct BellState {
    rung: bool,
    /// The loop waits: only then does a ring notify (a system call).
    waiting: bool,
}

/// A wake-up that outlives the moment it is rung: one rung between the loop's poll and its
/// wait ends that wait at once. Uses a mutex and condition variable rather than thread parking,
/// whose spurious wake-ups shuttle would explore as an endless poll loop.
#[derive(Default, Debug)]
pub(crate) struct Bell {
    state: Mutex<BellState>,
    rung: Condvar,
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
    /// Waits until rung or `until` (forever if `None`), and clears the rung flag.
    pub(crate) fn wait(&self, until: Option<Instant>) {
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
