//! Shared global [`SnapshotBudget`] coordinating concurrent neighbor snapshot transfers across shards.

use quepaxa::Slot;
use quepaxa_multi::{
    SnapshotBudget, SnapshotBudgetConfig, SnapshotPermit, SnapshotPermitId, SnapshotRequest, shard_for_group,
};
use tokio::sync::mpsc as tmpsc;

use super::ShardEv;
use crate::sync::Mutex;

/// Shared global [`SnapshotBudget`] coordinating concurrent neighbor snapshot transfers across shards.
#[derive(Debug)]
pub struct SnapshotCoordinator {
    budget: Mutex<SnapshotBudget>,
}

impl SnapshotCoordinator {
    /// Creates a [`SnapshotCoordinator`] governed by `cfg`.
    #[must_use]
    pub fn new(cfg: SnapshotBudgetConfig) -> Self {
        Self { budget: Mutex::new(SnapshotBudget::new(cfg)) }
    }

    /// Attempts to acquire a [`SnapshotPermit`] immediately or queues the request in FIFO order.
    pub fn request(&self, req: SnapshotRequest) -> Option<SnapshotPermit> {
        self.budget.lock().expect("snapshot budget lock poisoned").request(req)
    }

    /// Releases `id` and notifies all newly admitted FIFO waiters on their owning shard channels.
    ///
    /// If a destination shard channel is full, closed, or out-of-range, the undelivered permit is
    /// immediately released back into the budget so no waiter slot is ever leaked.
    pub fn release_and_notify(&self, id: SnapshotPermitId, shard_txs: &[tmpsc::Sender<ShardEv>]) {
        self.dispatch_woken(vec![id], Vec::new(), shard_txs);
    }

    /// Revalidates an active permit against the current snapshot's `(actual_through, actual_bytes)`.
    ///
    /// Returns `true` if the permit stays active (possibly updated in place), or `false` if the
    /// snapshot outgrew remaining budget and was atomically released and re-queued.
    pub fn revalidate_or_requeue(
        &self,
        id: SnapshotPermitId,
        actual_through: Slot,
        actual_bytes: u64,
        shard_txs: &[tmpsc::Sender<ShardEv>],
    ) -> bool {
        let (ok, woken) = self.budget.lock().expect("snapshot budget lock poisoned").revalidate_or_requeue(
            id,
            actual_through,
            actual_bytes,
        );
        if !woken.is_empty() {
            self.dispatch_woken(Vec::new(), woken, shard_txs);
        }
        ok
    }

    fn dispatch_woken(
        &self,
        mut to_release: Vec<SnapshotPermitId>,
        initial_woken: Vec<SnapshotPermit>,
        shard_txs: &[tmpsc::Sender<ShardEv>],
    ) {
        let num_shards = shard_txs.len();
        let send_batch = |woken: Vec<SnapshotPermit>, release_queue: &mut Vec<SnapshotPermitId>| {
            for permit in woken {
                let idx = shard_for_group(permit.group, num_shards);
                let Some(tx) = shard_txs.get(idx) else {
                    release_queue.push(permit.id);
                    continue;
                };
                if let Err(err) = tx.try_send(ShardEv::SnapshotPermitReady { permit }) {
                    let recovered = match err {
                        tmpsc::error::TrySendError::Full(ShardEv::SnapshotPermitReady { permit })
                        | tmpsc::error::TrySendError::Closed(ShardEv::SnapshotPermitReady { permit }) => {
                            permit
                        }
                        _ => continue,
                    };
                    release_queue.push(recovered.id);
                }
            }
        };
        send_batch(initial_woken, &mut to_release);
        while let Some(next_id) = to_release.pop() {
            let woken = self.budget.lock().expect("snapshot budget lock poisoned").release(next_id);
            send_batch(woken, &mut to_release);
        }
    }

    /// Returns `(active_count, inflight_bytes, queued_len)`.
    #[cfg(test)]
    #[must_use]
    pub fn stats(&self) -> (usize, u64, usize) {
        let g = self.budget.lock().expect("snapshot budget lock poisoned");
        (g.active_count(), g.inflight_bytes(), g.queued_len())
    }
}

/// RAII guard releasing a [`SnapshotPermit`] once all associated socket chunks drop (K11).
pub struct PermitReleaseGuard {
    id: SnapshotPermitId,
    coord: crate::sync::Arc<SnapshotCoordinator>,
    shard_txs: crate::sync::Arc<Vec<tmpsc::Sender<ShardEv>>>,
}

impl PermitReleaseGuard {
    #[must_use]
    pub fn new(
        id: SnapshotPermitId,
        coord: crate::sync::Arc<SnapshotCoordinator>,
        shard_txs: crate::sync::Arc<Vec<tmpsc::Sender<ShardEv>>>,
    ) -> Self {
        Self { id, coord, shard_txs }
    }
}

impl Drop for PermitReleaseGuard {
    fn drop(&mut self) {
        self.coord.release_and_notify(self.id, &self.shard_txs);
    }
}
