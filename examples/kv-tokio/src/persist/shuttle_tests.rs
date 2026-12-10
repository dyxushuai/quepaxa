//! Writer handoff tests under shuttle's DFS scheduler: explores every interleaving of
//! `Persister`, `Written`, `write_persists`, and `Inbox` without node or replica scaffolding.

use std::io;

use bytes::Bytes;
use quepaxa::{Frame, PersistId};
use tokio::sync::mpsc as tmpsc;

use super::{PersistOutcome, Persister};
use crate::node::Ev;
use crate::node::inbox::Inbox;
use crate::storage::Log;
use crate::sync::Arc;

/// Runs `f` under every interleaving.
pub fn dfs(f: impl Fn() + Send + Sync + 'static) {
    let mut config = shuttle::Config::new();
    // Replica calls in whole-node tests need more than the default 60 KiB of stack.
    config.stack_size = 1 << 20;
    shuttle::Runner::new(shuttle::scheduler::DfsScheduler::new(None, false), config).run(f);
}

/// A record log in memory that fails its `fail_at`-th append (1-based).
#[derive(Clone, Default)]
pub struct MemLog {
    /// The records, and how many appends were attempted. A std lock: the log's own locking
    /// is no part of the handoff, and every shuttle lock would multiply the schedules.
    pub state: Arc<std::sync::Mutex<(Vec<Bytes>, usize)>>,
    pub fail_at: Option<usize>,
}

impl Log for MemLog {
    fn append(&mut self, records: &[Frame]) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.1 += 1;
        if self.fail_at == Some(state.1) {
            return Err(io::Error::other("the disk failed"));
        }
        state.0.extend(records.iter().map(Frame::to_bytes));
        Ok(())
    }

    fn replace(&mut self, records: &[Frame]) -> io::Result<()> {
        self.state.lock().unwrap().0 = records.iter().map(Frame::to_bytes).collect();
        Ok(())
    }
}

/// The handoff alone: flushes `persists` persists of 10 bytes each, waiting as `flush` does
/// whenever more than `max_unwritten` bytes are unwritten, and takes reports until the last
/// (or a failure) is reported.
fn handoff(persists: u64, max_unwritten: u64, log: MemLog) -> (Vec<(u64, bool)>, usize) {
    let (events, rx) = tmpsc::channel(1);
    events.try_send(Ev::Written).unwrap();
    let mut inbox = Inbox::new(rx);
    let state = log.state.clone();
    let mut persister = Persister::new();
    persister.start(
        log,
        move || !matches!(events.try_send(Ev::Written), Err(tmpsc::error::TrySendError::Closed(_))),
        max_unwritten,
    );
    for id in 0..persists {
        persister.queue(
            PersistId(id),
            vec![Frame::from_bytes(Bytes::from_static(&[0; 10]))],
            Vec::new(),
            false,
        );
        persister.flush();
    }
    let mut reports: Vec<(u64, bool)> = Vec::new();
    while !reports.iter().any(|&(id, ok)| id + 1 == persists || !ok) {
        // A lost wake-up leaves this thread parked for good: shuttle reports a deadlock.
        let _ = inbox.recv(None, &mut Vec::new());
        for outcome in persister.drain_outcomes() {
            match outcome {
                PersistOutcome::Durable { id, .. } => reports.push((id.0, true)),
                PersistOutcome::Failed { id } => reports.push((id.0, false)),
            }
        }
    }
    let appends = state.lock().unwrap().1;
    (reports, appends)
}

/// `QPX_SHUTTLE_PERSISTS`, or 1: two take 3 minutes to explore, so only nightly runs them.
fn persists() -> u64 {
    std::env::var("QPX_SHUTTLE_PERSISTS").ok().and_then(|s| s.parse().ok()).unwrap_or(1)
}

#[test]
fn the_handoff_reports_every_persist_in_order_under_every_schedule() {
    let count = persists();
    // One byte: each flush waits for the writer to finish the one before.
    dfs(move || {
        let (reports, appends) = handoff(count, 1, MemLog::default());
        let ids: Vec<u64> =
            reports.iter().map(|&(id, ok)| if ok { id } else { panic!("{reports:?}") }).collect();
        assert_eq!(ids, (0..count).collect::<Vec<_>>(), "each persist reported once, in order");
        assert_eq!(appends as u64, count);
    });
}

#[test]
fn the_writer_wakes_the_event_loop_under_every_schedule() {
    // No flush waits: only the writer's wake-up, sent while the queued event is still
    // there (the queue is full) or after it was taken, ends the event loop's waits. One
    // persist: two take longer than the nightly budget to explore.
    dfs(|| assert_eq!(handoff(1, u64::MAX, MemLog::default()), (vec![(0, true)], 1)));
}

#[test]
fn a_failed_append_stops_the_writer_and_releases_a_waiting_flush() {
    dfs(|| {
        let (reports, appends) =
            handoff(persists().max(2), 1, MemLog { fail_at: Some(1), ..MemLog::default() });
        assert_eq!(reports, [(0, false)], "the failure is reported and nothing after it");
        assert_eq!(appends, 1, "the writer stopped at the failure");
    });
}
