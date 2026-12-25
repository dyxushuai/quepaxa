//! Shared segmented group-commit WAL (`WalEngine`, `WalWriter`, `WalConfig`).
//!
//! Multiple exclusive [`quepaxa_multi::MultiShard`] worker threads submit [`PersistBatch`] items
//! tagged with their owning [`ShardId`]. A single writer thread drains all pending shard batches,
//! writes them in one vectored I/O + `fdatasync` call, and routes durability outcomes back to the
//! exact owning `(ShardId, BatchPersistId)`.

#[cfg(all(test, not(feature = "shuttle")))]
mod audit_tests;
pub mod format;
pub(crate) mod fsutil;
#[cfg(all(test, not(feature = "shuttle")))]
mod p0_gc_tests;
#[cfg(all(test, target_os = "linux", feature = "io-uring", not(feature = "shuttle")))]
mod p1_uring_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod prop_tests;
pub(crate) mod recovery;
#[cfg(all(test, not(feature = "shuttle")))]
mod regression_tests;
pub(crate) mod scan;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
pub(crate) mod tombstones;
pub mod uring;
pub mod vectored;
#[cfg(all(test, not(feature = "shuttle")))]
mod wave3_regression_tests;
pub mod writer;

use std::collections::{BTreeSet, VecDeque};
use std::io;

use quepaxa_multi::{BatchPersistId, GroupId, PersistBatch, ShardId};

use crate::sync::{Arc, Condvar, Mutex, mpsc, thread};
pub use format::WalRecovery;
pub use uring::AutoWalBackend;
pub use vectored::WalBackend;
pub use writer::{WalConfig, WalMetrics, WalWriter};

enum WalCmd {
    Batch { shard_id: ShardId, batch: PersistBatch, bytes: u64 },
    RemoveGroup { group: GroupId, reply: mpsc::SyncSender<io::Result<()>> },
    Shutdown,
}

struct SharedQueue {
    state: Mutex<QueueState>,
    has_work: Condvar,
    drained: Condvar,
}

struct QueueState {
    cmds: VecDeque<WalCmd>,
    handed_bytes: u64,
    durable_bytes: u64,
    failed: bool,
    closed: bool,
    metrics: WalMetrics,
}

struct WorkerGuard {
    shared: Arc<SharedQueue>,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
}

impl WorkerGuard {
    fn shutdown(&self) {
        {
            let mut st = self.shared.state.lock().expect("WAL queue lock poisoned");
            if !st.closed {
                st.closed = true;
                st.cmds.push_back(WalCmd::Shutdown);
                self.shared.has_work.notify_all();
            }
        }
        if let Some(handle) = self.handle.lock().expect("WAL worker lock poisoned").take() {
            let _ = handle.join();
        }
    }
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Shared multi-shard group-commit WAL engine backed by a single writer thread.
#[derive(Clone)]
pub struct WalEngine {
    shared: Arc<SharedQueue>,
    max_unwritten: u64,
    worker: Arc<WorkerGuard>,
}

impl std::fmt::Debug for WalEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalEngine")
            .field("max_unwritten", &self.max_unwritten)
            .field("metrics", &self.metrics())
            .finish_non_exhaustive()
    }
}

impl WalEngine {
    /// Opens the segmented WAL in `cfg.dir` using [`AutoWalBackend`] and spawns the dedicated
    /// group-commit writer thread.
    ///
    /// `on_complete` is invoked on the writer thread for every completed `(ShardId,
    /// BatchPersistId, ok)` outcome.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] on directory/recovery failure.
    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn open<F>(cfg: WalConfig, on_complete: F) -> io::Result<(Self, WalRecovery)>
    where
        F: FnMut(ShardId, BatchPersistId, bool) + Send + 'static,
    {
        let backend = AutoWalBackend::open(cfg.prefer_io_uring);
        Self::open_with_backend(cfg, backend, on_complete)
    }

    pub(crate) fn open_recovered<F>(
        cfg: WalConfig,
        recovery: WalRecovery,
        on_complete: F,
    ) -> io::Result<(Self, WalRecovery)>
    where
        F: FnMut(ShardId, BatchPersistId, bool) + Send + 'static,
    {
        let backend = AutoWalBackend::open(cfg.prefer_io_uring);
        let max_unwritten = cfg.max_unwritten_bytes;
        let writer = WalWriter::open_with_backend_and_recovery(cfg, backend, &recovery)?;
        Ok((Self::spawn_writer(writer, max_unwritten, on_complete), recovery))
    }

    /// Like [`Self::open`], accepting an explicit [`WalBackend`] (e.g. for fallback testing).
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] on directory/recovery failure.
    #[cfg(test)]
    pub fn open_with_backend<B, F>(
        cfg: WalConfig,
        backend: B,
        on_complete: F,
    ) -> io::Result<(Self, WalRecovery)>
    where
        B: WalBackend + Send + 'static,
        F: FnMut(ShardId, BatchPersistId, bool) + Send + 'static,
    {
        let max_unwritten = cfg.max_unwritten_bytes;
        let (writer, recovery) = WalWriter::open_with_backend(cfg, backend)?;
        Ok((Self::spawn_writer(writer, max_unwritten, on_complete), recovery))
    }

    fn spawn_writer<B, F>(writer: WalWriter<B>, max_unwritten: u64, on_complete: F) -> Self
    where
        B: WalBackend + Send + 'static,
        F: FnMut(ShardId, BatchPersistId, bool) + Send + 'static,
    {
        let init_metrics = writer.metrics();
        let shared = Arc::new(SharedQueue {
            state: Mutex::new(QueueState {
                cmds: VecDeque::new(),
                handed_bytes: 0,
                durable_bytes: 0,
                failed: false,
                closed: false,
                metrics: init_metrics,
            }),
            has_work: Condvar::new(),
            drained: Condvar::new(),
        });
        let s2 = shared.clone();
        let handle = thread::spawn(move || writer_loop(writer, &s2, on_complete));
        Self {
            shared: shared.clone(),
            max_unwritten,
            worker: Arc::new(WorkerGuard { shared, handle: Mutex::new(Some(handle)) }),
        }
    }

    /// Enqueues `batch` from `shard_id` for group-committed WAL durability, blocking only if
    /// unwritten bytes exceed `max_unwritten_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if the WAL writer has already failed or been shut down.
    pub fn submit_batch(&self, shard_id: ShardId, batch: PersistBatch) -> io::Result<()> {
        let bytes: u64 = batch.groups.iter().flat_map(|g| g.records.iter()).map(|r| r.len() as u64).sum();
        let mut st = self.shared.state.lock().expect("WAL queue lock poisoned");
        if st.closed {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "WAL engine shut down"));
        }
        if st.failed {
            return Err(io::Error::other("WAL writer fenced after storage error"));
        }
        st.handed_bytes = st.handed_bytes.saturating_add(bytes);
        let wait_target = st.handed_bytes.saturating_sub(self.max_unwritten);
        st.cmds.push_back(WalCmd::Batch { shard_id, batch, bytes });
        self.shared.has_work.notify_one();
        while !st.failed && st.durable_bytes < wait_target {
            st = self.shared.drained.wait(st).expect("WAL queue lock poisoned");
        }
        if st.failed {
            return Err(io::Error::other("WAL writer fenced after storage error"));
        }
        Ok(())
    }

    /// Durably records removal of `group` and clears its segment pin synchronously.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if writing the tombstone fails or the WAL writer is closed.
    pub fn mark_group_removed(&self, group: GroupId) -> io::Result<()> {
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let mut st = self.shared.state.lock().expect("WAL queue lock poisoned");
            if st.closed {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "WAL engine shut down"));
            }
            if st.failed {
                return Err(io::Error::other("WAL writer fenced after storage error"));
            }
            st.cmds.push_back(WalCmd::RemoveGroup { group, reply: tx });
            self.shared.has_work.notify_one();
        }
        rx.recv().unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::BrokenPipe, "WAL engine shut down")))
    }

    /// Returns the latest WAL metrics snapshot.
    #[must_use]
    pub fn metrics(&self) -> WalMetrics {
        self.shared.state.lock().expect("WAL queue lock poisoned").metrics
    }

    /// Gracefully drains queued writes and joins the WAL writer thread.
    pub fn shutdown(&self) {
        self.worker.shutdown();
    }
}

fn writer_loop<B: WalBackend, F: FnMut(ShardId, BatchPersistId, bool)>(
    mut writer: WalWriter<B>,
    shared: &SharedQueue,
    mut on_complete: F,
) {
    // Groups tainted by a rejected batch stay rejected across all future waves of this
    // `WalEngine` (the failed callback permanently fences them on the shard), preventing any
    // subsequent wave from persisting a `PersistId` hole before the shard processes the failure.
    let mut tainted_groups: BTreeSet<GroupId> = BTreeSet::new();
    loop {
        let mut drained = Vec::new();
        {
            let mut st = shared.state.lock().expect("WAL queue lock poisoned");
            while st.cmds.is_empty() {
                st = shared.has_work.wait(st).expect("WAL queue lock poisoned");
            }
            drained.extend(st.cmds.drain(..));
        }

        let mut batches = Vec::new();
        let mut batch_bytes = 0u64;
        let mut removals = Vec::new();
        let mut shutdown = false;

        for cmd in drained {
            match cmd {
                WalCmd::Batch { shard_id, batch, bytes } => {
                    batch_bytes = batch_bytes.saturating_add(bytes);
                    batches.push((shard_id, batch));
                }
                WalCmd::RemoveGroup { group, reply } => removals.push((group, reply)),
                WalCmd::Shutdown => shutdown = true,
            }
        }

        if !batches.is_empty() {
            enum WaveSlot {
                Valid(ShardId, BatchPersistId),
                Rejected(ShardId, BatchPersistId),
            }

            let mut valid_batches = Vec::with_capacity(batches.len());
            let mut slots = Vec::with_capacity(batches.len());
            for (s, b) in batches {
                let tainted = writer.batch_has_tombstone(&b)
                    || b.groups.iter().any(|g| tainted_groups.contains(&g.group));
                if tainted {
                    for g in &b.groups {
                        tainted_groups.insert(g.group);
                    }
                    slots.push(WaveSlot::Rejected(s, b.id));
                } else {
                    slots.push(WaveSlot::Valid(s, b.id));
                    valid_batches.push((s, b));
                }
            }
            let has_valid = !valid_batches.is_empty();
            let ok = !has_valid || writer.write_coalesced_no_gc(&valid_batches).is_ok();
            let metrics = has_valid.then(|| writer.metrics());
            {
                let mut st = shared.state.lock().expect("WAL queue lock poisoned");
                st.durable_bytes = st.durable_bytes.saturating_add(batch_bytes);
                if let Some(m) = metrics {
                    st.metrics = m;
                }
                if !ok {
                    st.failed = true;
                }
                shared.drained.notify_all();
            }
            for slot in slots {
                match slot {
                    WaveSlot::Valid(s, bid) => on_complete(s, bid, ok),
                    WaveSlot::Rejected(s, bid) => on_complete(s, bid, false),
                }
            }
            if !ok {
                fail_remaining(shared, removals, &mut on_complete);
                return;
            }
            if has_valid && writer.needs_gc() {
                if writer.maybe_gc().is_err() {
                    writer.note_gc_failure();
                }
                let metrics = writer.metrics();
                shared.state.lock().expect("WAL queue lock poisoned").metrics = metrics;
            }
        }

        let mut rem_iter = removals.into_iter();
        while let Some((group, reply)) = rem_iter.next() {
            let res = writer.mark_group_removed(group);
            let ok = res.is_ok();
            {
                let mut st = shared.state.lock().expect("WAL queue lock poisoned");
                st.metrics = writer.metrics();
                if !ok {
                    st.failed = true;
                }
                shared.drained.notify_all();
            }
            let _ = reply.send(res);
            if !ok {
                fail_remaining(shared, rem_iter.collect(), &mut on_complete);
                return;
            }
        }

        if shutdown {
            let st = shared.state.lock().expect("WAL queue lock poisoned");
            if st.cmds.is_empty() {
                return;
            }
        }
    }
}

fn fail_remaining<F: FnMut(ShardId, BatchPersistId, bool)>(
    shared: &SharedQueue,
    removals: Vec<(GroupId, mpsc::SyncSender<io::Result<()>>)>,
    on_complete: &mut F,
) {
    for (_, reply) in removals {
        let _ = reply.send(Err(io::Error::other("WAL writer fenced")));
    }
    let leftover: Vec<WalCmd> = {
        let mut st = shared.state.lock().expect("WAL queue lock poisoned");
        st.failed = true;
        st.durable_bytes = u64::MAX;
        shared.drained.notify_all();
        st.cmds.drain(..).collect()
    };
    for cmd in leftover {
        match cmd {
            WalCmd::Batch { shard_id, batch, .. } => on_complete(shard_id, batch.id, false),
            WalCmd::RemoveGroup { reply, .. } => {
                let _ = reply.send(Err(io::Error::other("WAL writer fenced")));
            }
            WalCmd::Shutdown => {}
        }
    }
}
