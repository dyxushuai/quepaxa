//! Group-commit persistence pipeline (ADR 0002): queues `Action::Persist` work, batches it
//! onto the dedicated writer thread with bounded unwritten backpressure, gates `then`
//! outbound messages until durable, and fences permanently on any storage failure.

use quepaxa::{Frame, PersistId};

use crate::storage::Log;
use crate::sync::mpsc::{self, Receiver};
use crate::sync::{Arc, Condvar, Mutex, MutexGuard, thread};

/// Record bytes that may be handed to the writer thread and not yet be durable. Past this,
/// the event loop waits for the disk: a slow disk then backs up the event queue, and through
/// it peers and clients, instead of piling records up in memory. A group of events is
/// flushed early past an eighth of it, so one hand-off cannot overshoot it by much.
pub const MAX_UNWRITTEN: u64 = 64 << 20;

/// One durability outcome reported back from the writer thread to the event loop.
#[derive(Debug)]
pub enum PersistOutcome {
    /// Persists up to `id` are durable; gated `then` messages may now leave.
    Durable { id: PersistId, then: Vec<quepaxa::Outbound> },
    /// Storage failed on `id`; the pipeline is fenced and no further persists run.
    Failed { id: PersistId },
}

/// The writer thread made persists up to `id` durable (or failed to).
#[derive(Debug)]
struct Report {
    id: PersistId,
    then: Vec<quepaxa::Outbound>,
    ok: bool,
}

/// What the writer thread has done, shared with the event loop. Reports pass here rather
/// than through the event queue so the writer never blocks: the event loop may be waiting
/// for it (see `MAX_UNWRITTEN`) and so not making room in that queue.
#[derive(Default)]
struct Written {
    state: Mutex<(u64, Vec<Report>)>,
    advanced: Condvar,
}

impl Written {
    fn lock(&self) -> MutexGuard<'_, (u64, Vec<Report>)> {
        self.state.lock().expect("written lock poisoned")
    }

    /// `bytes` of records are now durable (or will never be written), with `report`.
    fn advance(&self, bytes: u64, report: Option<Report>) {
        let mut state = self.lock();
        state.0 = bytes;
        state.1.extend(report);
        self.advanced.notify_all();
    }

    fn wait_for(&self, bytes: u64) {
        let mut state = self.lock();
        while state.0 < bytes {
            state = self.advanced.wait(state).expect("written lock poisoned");
        }
    }

    fn reports(&self) -> Vec<Report> {
        std::mem::take(&mut self.lock().1)
    }
}

#[derive(Debug)]
struct PendingPersist {
    id: PersistId,
    records: Vec<Frame>,
    then: Vec<quepaxa::Outbound>,
    replace: bool,
}

#[derive(Debug)]
enum WriterPhase {
    /// No writer thread started yet (initial pre-run state or manual synchronous tests).
    Manual,
    /// Writer thread is active; `handed` is cumulative record bytes handed to it.
    Running { jobs: mpsc::Sender<Vec<PendingPersist>>, handed: u64, max_unwritten: u64 },
    /// Storage failed; pending persists were discarded and future persists are ignored.
    Fenced,
}

/// Owns the pending persist buffer, writer thread handoff, and `Written` completion state.
pub struct Persister {
    phase: WriterPhase,
    written: Arc<Written>,
    pending: Vec<PendingPersist>,
    pending_bytes: u64,
    writer_handle: Option<thread::JoinHandle<()>>,
}

impl Default for Persister {
    fn default() -> Self {
        Self::new()
    }
}

impl Persister {
    pub fn new() -> Self {
        Self {
            phase: WriterPhase::Manual,
            written: Arc::default(),
            pending: Vec::new(),
            pending_bytes: 0,
            writer_handle: None,
        }
    }

    /// Spawns the background writer thread on `log`, enforcing `max_unwritten` backpressure.
    /// `on_written` wakes the event loop after each durable batch and returns `false` once the
    /// event loop has closed.
    pub fn start(
        &mut self,
        log: impl Log + Send + 'static,
        on_written: impl Fn() -> bool + Send + 'static,
        max_unwritten: u64,
    ) {
        let (jobs, queue) = mpsc::channel();
        let written = self.written.clone();
        let handle = thread::spawn(move || {
            write_persists(log, &queue, &on_written, &written);
            // Nothing more will be written: the event loop must not wait for it.
            written.advance(u64::MAX, None);
        });
        self.phase = WriterPhase::Running { jobs, handed: 0, max_unwritten };
        self.writer_handle = Some(handle);
    }

    /// Closes the writer queue and joins the background writer thread.
    pub fn shutdown(&mut self) {
        self.clear_and_fence();
        if let Some(handle) = self.writer_handle.take() {
            let _ = handle.join();
        }
    }

    /// Buffers a persist action until `flush()`; ignored once fenced.
    pub fn queue(&mut self, id: PersistId, records: Vec<Frame>, then: Vec<quepaxa::Outbound>, replace: bool) {
        if matches!(self.phase, WriterPhase::Fenced) {
            return;
        }
        self.pending_bytes += records.iter().map(|r| r.len() as u64).sum::<u64>();
        self.pending.push(PendingPersist { id, records, then, replace });
    }

    /// Whether pending bytes exceed one eighth of `max_unwritten` and should flush mid-batch.
    pub fn should_flush_early(&self) -> bool {
        matches!(self.phase, WriterPhase::Running { max_unwritten, .. } if self.pending_bytes > max_unwritten / 8)
    }

    /// Hands pending persists to the writer thread; their messages leave, and the replica
    /// hears of them, once durable. Waits only if unwritten bytes exceed `max_unwritten`.
    pub fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        if let WriterPhase::Running { jobs, handed, max_unwritten } = &mut self.phase {
            let batch = std::mem::take(&mut self.pending);
            let bytes = std::mem::take(&mut self.pending_bytes);
            *handed += bytes;
            let _ = jobs.send(batch);
            self.written.wait_for(handed.saturating_sub(*max_unwritten));
        }
    }

    /// Collects completed persist outcomes in order; on failure, fences immediately and drops
    /// any gated outbound messages or later reports.
    pub fn drain_outcomes(&mut self) -> Vec<PersistOutcome> {
        if matches!(self.phase, WriterPhase::Fenced) {
            let _ = self.written.reports();
            return Vec::new();
        }
        let mut out = Vec::new();
        for Report { id, then, ok } in self.written.reports() {
            if !ok {
                self.clear_and_fence();
                out.push(PersistOutcome::Failed { id });
                break;
            }
            out.push(PersistOutcome::Durable { id, then });
        }
        out
    }

    /// Discards pending persists, fences the pipeline, and returns the last pending id if any.
    pub fn fence_last_id(&mut self) -> Option<PersistId> {
        let last = self.pending.last().map(|p| p.id);
        self.clear_and_fence();
        last
    }

    fn clear_and_fence(&mut self) {
        self.pending.clear();
        self.pending_bytes = 0;
        self.phase = WriterPhase::Fenced;
    }

    #[cfg(test)]
    pub fn is_fenced(&self) -> bool {
        matches!(self.phase, WriterPhase::Fenced)
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub fn is_settled(&self) -> bool {
        match &self.phase {
            WriterPhase::Fenced => true,
            WriterPhase::Manual => self.pending.is_empty() && self.written.lock().1.is_empty(),
            WriterPhase::Running { handed, .. } => {
                let written = self.written.lock();
                self.pending.is_empty() && written.0 >= *handed && written.1.is_empty()
            }
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn last_pending_id(&self) -> Option<PersistId> {
        self.pending.last().map(|p| p.id)
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn push_test_report(&self, id: PersistId, ok: bool) {
        self.written.advance(0, Some(Report { id, then: Vec::new(), ok }));
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn settle_manual_next(&mut self) -> bool {
        let Some(id) = self.pending.last().map(|p| p.id) else { return false };
        self.pending.clear();
        self.pending_bytes = 0;
        self.written.advance(0, Some(Report { id, then: Vec::new(), ok: true }));
        true
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn flush_manual_to(&mut self, log: &mut impl Log) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        let mut last = None;
        let mut then = Vec::new();
        for p in std::mem::take(&mut self.pending) {
            if p.replace {
                log.replace(&p.records).unwrap();
            } else {
                log.append(&p.records).unwrap();
            }
            last = Some(p.id);
            then.extend(p.then);
        }
        self.pending_bytes = 0;
        self.written.advance(0, Some(Report { id: last.unwrap(), then, ok: true }));
        true
    }
}

fn batch_bytes(batch: &[PendingPersist]) -> u64 {
    batch.iter().flat_map(|p| &p.records).map(|r| r.len() as u64).sum()
}

/// The writer thread: makes persists durable in order, each group with one fsync, and
/// reports them; after a failure it writes nothing more (later records assume it).
fn write_persists(
    mut disk: impl Log,
    queue: &Receiver<Vec<PendingPersist>>,
    on_written: &impl Fn() -> bool,
    written: &Written,
) {
    let mut total = 0;
    while let Ok(mut batch) = queue.recv() {
        while let Ok(more) = queue.try_recv() {
            batch.extend(more);
        }
        total += batch_bytes(&batch);
        let mut appends: Vec<Frame> = Vec::new();
        let (mut last, mut then, mut ok) = (None, Vec::new(), true);
        for p in batch {
            if p.replace {
                appends.clear();
                ok = ok && disk.replace(&p.records).is_ok();
            } else {
                appends.extend(p.records);
            }
            then.extend(p.then);
            last = Some(p.id);
        }
        ok = ok && (appends.is_empty() || disk.append(&appends).is_ok());
        let Some(id) = last else {
            written.advance(total, None);
            continue;
        };
        written.advance(total, Some(Report { id, then, ok }));
        // A full queue needs no wake-up: the event loop has events to handle and takes
        // the reports with them.
        if !on_written() || !ok {
            return;
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn waiting_for_the_disk_ends_once_the_writer_catches_up() {
        let written = Arc::new(Written::default());
        let writer = written.clone();
        let t = std::thread::spawn(move || {
            for bytes in [10, 20, 30] {
                std::thread::sleep(Duration::from_millis(5));
                writer.advance(bytes, None);
            }
        });
        written.wait_for(0);
        written.wait_for(25);
        assert!(written.lock().0 >= 25);
        t.join().unwrap();
        written.advance(u64::MAX, None);
        written.wait_for(u64::MAX - 1);
    }

    #[test]
    fn failed_report_fences_pipeline_and_discards_gated_messages() {
        let mut p = Persister::new();
        let msg = quepaxa::Outbound::new(
            quepaxa::NodeId(1),
            Frame::from_bytes(bytes::Bytes::from_static(b"gated")),
        );
        p.queue(PersistId(1), vec![Frame::from_bytes(bytes::Bytes::from_static(b"r1"))], vec![msg], false);
        p.push_test_report(PersistId(1), false);
        let outcomes = p.drain_outcomes();
        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0], PersistOutcome::Failed { id: PersistId(1) }));
        assert!(p.is_fenced());
        assert!(p.last_pending_id().is_none(), "pending persists were cleared on fence");

        // Late in-flight `ok: true` reports after fencing must never emit PersistOutcome::Durable.
        p.push_test_report(PersistId(2), true);
        assert!(p.drain_outcomes().is_empty());
    }
}

#[cfg(all(test, feature = "shuttle"))]
pub(crate) mod shuttle_tests;
