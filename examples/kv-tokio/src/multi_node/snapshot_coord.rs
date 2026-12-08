//! Shared global [`SnapshotBudget`] coordinating concurrent neighbor snapshot transfers across shards.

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
        let num_shards = shard_txs.len();
        let mut to_release = vec![id];
        while let Some(next_id) = to_release.pop() {
            let woken = self.budget.lock().expect("snapshot budget lock poisoned").release(next_id);
            for permit in woken {
                let idx = shard_for_group(permit.group, num_shards);
                let Some(tx) = shard_txs.get(idx) else {
                    to_release.push(permit.id);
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
                    to_release.push(recovered.id);
                }
            }
        }
    }

    /// Returns `(active_count, inflight_bytes, queued_len)`.
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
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
