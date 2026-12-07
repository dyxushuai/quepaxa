//! Cross-group zero-copy `PersistBatch` coalescing and completion fan-out table (`FR-M4`).
//!
//! This module is strictly timing-free (FR1–FR4 isolation).

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use quepaxa::{Frame, Outbound, PersistId};

use crate::types::{BatchPersistId, GroupId};

/// One group's durable write contribution inside a [`PersistBatch`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
pub struct GroupPersist {
    /// Target group.
    pub group: GroupId,
    /// Replica-local [`PersistId`] token for this write.
    pub persist_id: PersistId,
    /// Opaque durable records to write atomically.
    pub records: Vec<Frame>,
    /// Whether this write replaces all earlier durable records for `group`.
    pub replace: bool,
}

/// Coalesced cross-group durability batch emitted by [`crate::MultiShard::poll_actions`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
pub struct PersistBatch {
    /// Shard-unique batch identifier reported back via `handle_persisted` / `handle_storage_failed`.
    pub id: BatchPersistId,
    /// Individual per-group durable writes in causal order.
    pub groups: Vec<GroupPersist>,
}

impl PersistBatch {
    /// Total number of `Frame` records across all groups in this batch.
    #[must_use]
    pub fn total_records(&self) -> usize {
        self.groups.iter().map(|g| g.records.len()).sum()
    }

    /// Total logical bytes across all records in this batch.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.groups
            .iter()
            .flat_map(|g| g.records.iter())
            .fold(0u64, |acc, f| acc.saturating_add(f.len() as u64))
    }
}

#[derive(Clone, Debug)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(crate) struct PendingEntry {
    pub(crate) group: GroupId,
    pub(crate) persist_id: PersistId,
    pub(crate) then: Vec<Outbound>,
}

/// Tracks staged cross-group persists and in-flight `BatchPersistId -> Vec<PendingEntry>` mappings.
#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(crate) struct BatchTable {
    next_id: u64,
    pending_groups: Vec<GroupPersist>,
    pending_entries: Vec<PendingEntry>,
    in_flight: BTreeMap<BatchPersistId, Vec<PendingEntry>>,
}

impl BatchTable {
    pub(crate) fn push(
        &mut self,
        group: GroupId,
        persist_id: PersistId,
        records: Vec<Frame>,
        then: Vec<Outbound>,
        replace: bool,
    ) {
        self.pending_groups.push(GroupPersist { group, persist_id, records, replace });
        self.pending_entries.push(PendingEntry { group, persist_id, then });
    }

    pub(crate) fn remove_pending_for(&mut self, group: GroupId) {
        self.pending_groups.retain(|g| g.group != group);
        self.pending_entries.retain(|e| e.group != group);
    }

    pub(crate) fn take_batch(&mut self) -> Option<PersistBatch> {
        if self.pending_groups.is_empty() {
            return None;
        }
        let id = BatchPersistId(self.next_id);
        self.next_id += 1;
        let groups = core::mem::take(&mut self.pending_groups);
        let entries = core::mem::take(&mut self.pending_entries);
        self.in_flight.insert(id, entries);
        Some(PersistBatch { id, groups })
    }

    pub(crate) fn complete(&mut self, id: BatchPersistId) -> Option<Vec<PendingEntry>> {
        self.in_flight.remove(&id)
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.pending_groups.is_empty() && self.pending_entries.is_empty() && self.in_flight.is_empty()
    }
}
