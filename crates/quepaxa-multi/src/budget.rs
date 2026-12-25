//! Global snapshot concurrency and in-flight byte throttling with fair FIFO queuing (`FR-M7`).
//!
//! This module is strictly timing-free (FR1–FR4 isolation).

use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
use quepaxa::{NodeId, Slot};

use crate::types::{GroupId, SnapshotPermitId};

/// Default upper bound on queued snapshot waiters in [`SnapshotBudgetConfig`].
pub const DEFAULT_MAX_SNAPSHOT_WAITERS: usize = 1024;

/// Bounds on concurrent snapshot transfers across a shard or node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub struct SnapshotBudgetConfig {
    /// Maximum concurrent active snapshot transfers.
    pub max_concurrent: usize,
    /// Maximum aggregate in-flight snapshot bytes across active transfers.
    pub max_inflight_bytes: u64,
    /// Maximum number of queued waiter entries (`(group, peer)` deduplicated).
    pub max_waiters: usize,
}

impl Default for SnapshotBudgetConfig {
    fn default() -> Self {
        Self::new(4, 256 * 1024 * 1024)
    }
}

impl SnapshotBudgetConfig {
    /// Creates a [`SnapshotBudgetConfig`] with `max_concurrent`, `max_inflight_bytes`, and
    /// `max_waiters = 1024`.
    #[must_use]
    pub const fn new(max_concurrent: usize, max_inflight_bytes: u64) -> Self {
        Self { max_concurrent, max_inflight_bytes, max_waiters: DEFAULT_MAX_SNAPSHOT_WAITERS }
    }

    /// Overrides the maximum queued waiter limit (`max_waiters`).
    #[must_use]
    pub const fn with_max_waiters(mut self, max_waiters: usize) -> Self {
        self.max_waiters = max_waiters;
        self
    }
}

/// Request to acquire a [`SnapshotPermit`] for transferring a snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub struct SnapshotRequest {
    /// Group requesting or serving the snapshot.
    pub group: GroupId,
    /// Peer involved in the snapshot transfer.
    pub peer: NodeId,
    /// Snapshot slot watermark.
    pub through: Slot,
    /// Estimated transfer byte size charged against `max_inflight_bytes`.
    pub estimated_bytes: u64,
}

/// Granted snapshot transfer permit; must be returned to [`SnapshotBudget::release`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub struct SnapshotPermit {
    /// Unique permit token.
    pub id: SnapshotPermitId,
    /// Group holding the permit.
    pub group: GroupId,
    /// Peer involved in the transfer.
    pub peer: NodeId,
    /// Snapshot slot watermark.
    pub through: Slot,
    /// Bytes reserved against `max_inflight_bytes`.
    pub reserved_bytes: u64,
}

/// Pure `#![no_std]` fair FIFO concurrency and byte budget for neighbor snapshot transfers.
#[derive(Clone, Debug)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub struct SnapshotBudget {
    cfg: SnapshotBudgetConfig,
    next_id: u64,
    active: BTreeMap<SnapshotPermitId, SnapshotPermit>,
    waiters: VecDeque<SnapshotRequest>,
    inflight_bytes: u64,
}

impl SnapshotBudget {
    /// Creates a new [`SnapshotBudget`] with the given limits.
    #[must_use]
    pub fn new(cfg: SnapshotBudgetConfig) -> Self {
        Self { cfg, next_id: 0, active: BTreeMap::new(), waiters: VecDeque::new(), inflight_bytes: 0 }
    }

    /// Requests a snapshot permit.
    ///
    /// Grants immediately if no waiter is queued ahead and both `max_concurrent` and
    /// `max_inflight_bytes` permit; otherwise queues the request in FIFO order (deduplicating
    /// queued entries by `(group, peer)` and honoring `max_waiters`) and returns `None`.
    pub fn request(&mut self, req: SnapshotRequest) -> Option<SnapshotPermit> {
        if self.waiters.is_empty() && self.can_admit(req.estimated_bytes) {
            return Some(self.grant(req));
        }
        self.enqueue_waiter(req);
        None
    }

    fn enqueue_waiter(&mut self, req: SnapshotRequest) {
        if let Some(existing) = self.waiters.iter_mut().find(|w| w.group == req.group && w.peer == req.peer) {
            if req.through > existing.through {
                existing.through = req.through;
                existing.estimated_bytes = req.estimated_bytes;
            }
            return;
        }
        if self.waiters.len() >= self.cfg.max_waiters {
            return;
        }
        self.waiters.push_back(req);
    }

    fn requeue_waiter(&mut self, req: SnapshotRequest) {
        if let Some(existing) = self.waiters.iter_mut().find(|w| w.group == req.group && w.peer == req.peer) {
            if req.through >= existing.through {
                existing.through = req.through;
                existing.estimated_bytes = req.estimated_bytes;
            }
            return;
        }
        self.waiters.push_front(req);
    }

    /// Releases an active permit and returns all queued waiters that can now be admitted
    /// in strict FIFO order.
    pub fn release(&mut self, id: SnapshotPermitId) -> Vec<SnapshotPermit> {
        if let Some(permit) = self.active.remove(&id) {
            self.inflight_bytes = self.inflight_bytes.saturating_sub(permit.reserved_bytes);
        }
        self.drain_waiters()
    }

    /// Revalidates an active permit against the actual snapshot size about to be transmitted.
    ///
    /// If the updated size fits within `max_inflight_bytes` (or this is the sole active transfer),
    /// updates the reservation in place and returns `(true, woken_waiters)`. Otherwise releases
    /// the undercharged permit, re-enqueues a request with `(actual_through, actual_bytes)`, and
    /// returns `(false, woken_waiters)` so the caller skips sending until re-admitted.
    pub fn revalidate_or_requeue(
        &mut self,
        id: SnapshotPermitId,
        actual_through: Slot,
        actual_bytes: u64,
    ) -> (bool, Vec<SnapshotPermit>) {
        let Some(permit) = self.active.get(&id).copied() else {
            return (false, Vec::new());
        };
        let without_old = self.inflight_bytes.saturating_sub(permit.reserved_bytes);
        let fits = self.active.len() == 1
            || without_old.checked_add(actual_bytes).is_some_and(|sum| sum <= self.cfg.max_inflight_bytes);
        if fits {
            self.inflight_bytes = without_old.saturating_add(actual_bytes);
            if let Some(p) = self.active.get_mut(&id) {
                p.through = actual_through;
                p.reserved_bytes = actual_bytes;
            }
            return (true, self.drain_waiters());
        }
        let _ = self.active.remove(&id);
        self.inflight_bytes = without_old;
        self.requeue_waiter(SnapshotRequest {
            group: permit.group,
            peer: permit.peer,
            through: actual_through,
            estimated_bytes: actual_bytes,
        });
        (false, self.drain_waiters())
    }

    /// Cancels any queued (not yet active) waiter requests for `group` and returns any
    /// remaining queued waiters that can now be admitted in FIFO order.
    pub fn cancel_group_waiters(&mut self, group: GroupId) -> Vec<SnapshotPermit> {
        self.waiters.retain(|w| w.group != group);
        self.drain_waiters()
    }

    /// Number of currently active snapshot permits.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    /// Aggregate bytes currently reserved by active permits.
    #[must_use]
    pub fn inflight_bytes(&self) -> u64 {
        self.inflight_bytes
    }

    /// Number of requests waiting in the FIFO queue.
    #[must_use]
    pub fn queued_len(&self) -> usize {
        self.waiters.len()
    }

    fn can_admit(&self, bytes: u64) -> bool {
        self.active.len() < self.cfg.max_concurrent
            && (self.active.is_empty()
                || self.inflight_bytes.checked_add(bytes).is_some_and(|s| s <= self.cfg.max_inflight_bytes))
    }

    fn grant(&mut self, req: SnapshotRequest) -> SnapshotPermit {
        let id = SnapshotPermitId(self.next_id);
        self.next_id += 1;
        let permit = SnapshotPermit {
            id,
            group: req.group,
            peer: req.peer,
            through: req.through,
            reserved_bytes: req.estimated_bytes,
        };
        self.inflight_bytes = self.inflight_bytes.saturating_add(req.estimated_bytes);
        self.active.insert(id, permit);
        permit
    }

    fn drain_waiters(&mut self) -> Vec<SnapshotPermit> {
        let mut granted = Vec::new();
        while let Some(front) = self.waiters.front().copied() {
            if !self.can_admit(front.estimated_bytes) {
                break;
            }
            let _ = self.waiters.pop_front();
            granted.push(self.grant(front));
        }
        granted
    }
}
