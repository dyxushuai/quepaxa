//! Single-owner lock-free `MultiShard` coordinator (`FR-M1`..`FR-M16`).

mod batch;
mod config;
mod drain;
mod groups;
mod lifecycle;
mod ops;

pub use config::MultiShardConfig;

pub(crate) const MAX_UNKNOWN_ACTIONS: usize = 1024;
pub(crate) const MAX_NEXT_SLOT: u64 = (u64::MAX - (1 << 32)) + 1;

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;
use quepaxa::{DropReason, Entry, NodeId, PacketHeader, ProposalId, Replica, Slot, Timestamp};

use crate::lifecycle::GroupLifecycle;
use crate::metrics::{GroupStats, MultiMetrics};
use crate::outbound::{OutboundBatch, OutboundQueue};
use crate::persist::{BatchTable, PersistBatch};
use crate::routing::Router;
use crate::types::{CompactReason, GroupId, GroupPriority, GroupRole, MultiError, is_observer};
use crate::window::RttCache;

/// Action emitted by [`MultiShard::poll_actions`] for the host driver to execute.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub enum MultiAction {
    /// Coalesced durable write batch across one or more groups; report `handle_persisted(batch.id)`
    /// or `handle_storage_failed(batch.id)` after durable flush.
    Persist(PersistBatch),
    /// Coalesced outbound network batch targeting one peer and traffic class.
    SendBatch(OutboundBatch),
    /// Committed log slot for `group`, emitted in strict slot order per group.
    Commit {
        /// Group whose slot committed.
        group: GroupId,
        /// Committed slot.
        slot: Slot,
        /// Entries committed in `slot`.
        entries: Vec<Entry>,
    },
    /// A local proposal for `group` was committed.
    Committed {
        /// Group that proposed `id`.
        group: GroupId,
        /// Proposal identifier.
        id: ProposalId,
        /// Committed slot (or snapshot `through` if resolved by snapshot).
        slot: Slot,
    },
    /// A linearizable read barrier for `group` is ready at `slot`.
    ReadReady {
        /// Target group.
        group: GroupId,
        /// Read barrier identifier.
        id: ProposalId,
        /// Applied slot bound covered by this read.
        slot: Slot,
    },
    /// `group` requires a snapshot from `peer` covering at least `through`.
    SnapshotNeeded {
        /// Group needing a snapshot.
        group: GroupId,
        /// Peer holding the snapshot.
        peer: NodeId,
        /// Minimum snapshot slot.
        through: Slot,
    },
    /// Membership reconfiguration applied in log order for `group`.
    Reconfigured {
        /// Reconfigured group.
        group: GroupId,
        /// New membership epoch.
        epoch: u64,
        /// First slot of `epoch`.
        from: Slot,
        /// New member list, preferred leaders first.
        members: Vec<NodeId>,
    },
    /// Local replica in `group` retired after removal from `epoch`.
    GroupRetired {
        /// Retired group.
        group: GroupId,
        /// Epoch from which this replica retired.
        epoch: u64,
    },
    /// A local proposal on `group` was dropped.
    Dropped {
        /// Group that submitted `id`.
        group: GroupId,
        /// Dropped proposal or read identifier.
        id: ProposalId,
        /// Drop reason.
        reason: DropReason,
    },
    /// Straggler compaction recommendation to keep shared durable logs bounded.
    RecommendCompact {
        /// Straggler group.
        group: GroupId,
        /// Latest emitted slot safe to compact through (`emitted_index() - 1`).
        through: Slot,
        /// Current retained in-memory slot count.
        retained_slots: u64,
        /// Durable bytes appended for this group since last compaction.
        durable_bytes: u64,
        /// Trigger reason.
        reason: CompactReason,
    },
    /// Inbound packet addressed to a non-tombstone unknown cluster id.
    UnknownGroupMessage {
        /// Decoded fixed Wire v5 packet header.
        header: PacketHeader,
        /// Raw packet bytes.
        bytes: Bytes,
    },
    /// Online split barrier command applied on `parent` at `split_slot`.
    SplitReady {
        /// Parent group.
        parent: GroupId,
        /// Child group to create via `complete_split`.
        child: GroupId,
        /// Slot at which the split command applied.
        split_slot: Slot,
        /// Parent `CoreState` iff `parent.emitted_index() == split_slot + 1`.
        core_state: Option<Bytes>,
    },
    /// Online split barrier on `parent` was dropped (`Fenced` or `Superseded`).
    SplitAborted {
        /// Parent group.
        parent: GroupId,
        /// Child group whose split aborted.
        child: GroupId,
        /// Underlying drop reason.
        reason: DropReason,
    },
    /// Merge drain barrier settled on `source`; ready for `complete_merge_remove`.
    MergeDrainReady {
        /// Source group being merged away.
        source: GroupId,
        /// Target group absorbing the key range.
        target: GroupId,
        /// Applied slot returned by the drain read barrier.
        barrier_slot: Slot,
    },
    /// Merge drain on `source` aborted because the barrier dropped or storage failed.
    MergeAborted {
        /// Source group.
        source: GroupId,
        /// Target group.
        target: GroupId,
    },
    /// Unrecognized `#[non_exhaustive]` [`quepaxa::Action`] forwarded verbatim for `group`.
    Replica {
        /// Target group.
        group: GroupId,
        /// Forwarded replica action.
        action: quepaxa::Action,
    },
}

impl MultiAction {
    /// Whether this action is a terminal proposal or lifecycle completion report that must be
    /// delivered even after its group is removed from the shard.
    #[must_use]
    pub fn is_terminal_report(&self) -> bool {
        matches!(
            self,
            Self::Dropped { .. }
                | Self::Committed { .. }
                | Self::ReadReady { .. }
                | Self::SplitAborted { .. }
                | Self::MergeAborted { .. }
                | Self::GroupRetired { .. }
        )
    }
}

#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub(crate) struct GroupSlot {
    pub(crate) id: GroupId,
    pub(crate) wire_cluster_id: [u8; 16],
    pub(crate) replica: Replica,
    pub(crate) role: GroupRole,
    pub(crate) was_member: bool,
    pub(crate) priority: GroupPriority,
    pub(crate) max_in_flight_slots: u32,
    pub(crate) active: bool,
    pub(crate) scheduled_deadline: Option<Timestamp>,
    pub(crate) deferred_poll_at: Option<Timestamp>,
    pub(crate) staged_actions: VecDeque<MultiAction>,
    pub(crate) delivered_emitted: u64,
    pub(crate) next_persist_id: u64,
    pub(crate) in_flight_props: BTreeMap<ProposalId, usize>,
    pub(crate) outstanding_bytes: u64,
    pub(crate) pending_reads: BTreeSet<ProposalId>,
    pub(crate) max_peer_commit: u64,
    pub(crate) durable_bytes_since_compact: u64,
    pub(crate) last_compact_rec_at: Option<Timestamp>,
    pub(crate) lifecycle: GroupLifecycle,
}

impl GroupSlot {
    pub(crate) fn effective_deadline(&self) -> Option<Timestamp> {
        if self.replica.is_fenced() {
            return None;
        }
        let rep_dl = self.replica.next_deadline()?;
        Some(self.deferred_poll_at.map_or(rep_dl, |d| rep_dl.max(d)))
    }

    pub(crate) fn is_observer(&self) -> bool {
        is_observer(self.role, self.replica.is_member())
    }

    pub(crate) fn has_urgent_observer_work(&self) -> bool {
        !self.pending_reads.is_empty()
            || self.max_peer_commit > self.replica.commit_index()
            || self.replica.emitted_index() < self.replica.commit_index()
            || self.replica.has_pending_recovery()
    }
}

/// Single-owner, lock-free coordinator managing many co-located QuePaxa [`Replica`]s on one shard.
#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub struct MultiShard {
    pub(crate) cfg: MultiShardConfig,
    pub(crate) slots: BTreeMap<GroupId, GroupSlot>,
    pub(crate) router: Router,
    pub(crate) dirty: VecDeque<GroupId>,
    pub(crate) timers: BTreeSet<(Timestamp, GroupId)>,
    pub(crate) persist_table: BatchTable,
    pub(crate) outbound: OutboundQueue,
    pub(crate) unknown_actions: VecDeque<MultiAction>,
    pub(crate) detached_actions: VecDeque<MultiAction>,
    pub(crate) rtt_cache: RttCache,
    pub(crate) metrics: MultiMetrics,
    pub(crate) fenced: bool,
    pub(crate) now: Timestamp,
    pub(crate) active_groups: usize,
    pub(crate) observer_poll_cursor: GroupId,
    pub(crate) shard_outstanding_proposals: usize,
    pub(crate) shard_outstanding_bytes: u64,
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MultiShard>();
};

impl core::fmt::Debug for MultiShard {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("MultiShard")
            .field("shard_id", &self.cfg.shard_id)
            .field("groups", &self.slots.len())
            .field("active_groups", &self.active_groups)
            .field("active_timers", &self.timers.len())
            .field("fenced", &self.fenced)
            .finish_non_exhaustive()
    }
}

impl MultiShard {
    /// Creates an empty [`MultiShard`] validated against `cfg`.
    ///
    /// # Errors
    ///
    /// Returns [`MultiError::InvalidConfig`] if `cfg.validate()` fails.
    pub fn new(cfg: MultiShardConfig) -> Result<Self, MultiError> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            slots: BTreeMap::new(),
            router: Router::new(),
            dirty: VecDeque::new(),
            timers: BTreeSet::new(),
            persist_table: BatchTable::default(),
            outbound: OutboundQueue::default(),
            unknown_actions: VecDeque::new(),
            detached_actions: VecDeque::new(),
            rtt_cache: RttCache::new(),
            metrics: MultiMetrics::default(),
            fenced: false,
            now: Timestamp(0),
            active_groups: 0,
            observer_poll_cursor: GroupId(0),
            shard_outstanding_proposals: 0,
            shard_outstanding_bytes: 0,
        })
    }

    /// Returns this shard's configuration.
    #[must_use]
    pub fn config(&self) -> &MultiShardConfig {
        &self.cfg
    }

    /// Returns shard-wide observability counters and gauges.
    #[must_use]
    pub fn metrics(&self) -> &MultiMetrics {
        &self.metrics
    }

    /// Number of live groups currently hosted on this shard.
    #[must_use]
    pub fn group_count(&self) -> usize {
        self.slots.len()
    }

    /// Whether `group` is currently hosted (live) on this shard.
    #[must_use]
    pub fn contains_group(&self, group: GroupId) -> bool {
        self.slots.contains_key(&group)
    }

    /// Returns `true` iff every hosted group is idle, no timers are pending, no actions or
    /// persist/outbound batches are staged, and the shard is not fenced (`O(1)`).
    ///
    /// Guarantees `self.is_idle() ==> self.next_deadline().is_none()`.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        !self.fenced
            && self.dirty.is_empty()
            && self.timers.is_empty()
            && self.persist_table.is_empty()
            && self.outbound.is_empty()
            && self.unknown_actions.is_empty()
            && self.detached_actions.is_empty()
            && self.active_groups == 0
    }

    /// Earliest timer deadline across all active groups, or `None` when idle or fenced (`O(1)`).
    #[must_use]
    pub fn next_deadline(&self) -> Option<Timestamp> {
        if self.fenced { None } else { self.timers.first().map(|(ts, _)| *ts) }
    }

    /// Returns a point-in-time status snapshot for `group`.
    #[must_use]
    pub fn group_stats(&self, group: GroupId) -> Option<GroupStats> {
        let slot = self.slots.get(&group)?;
        Some(GroupStats {
            id: group,
            role: slot.role,
            priority: slot.priority,
            is_idle: slot.replica.is_idle() && slot.staged_actions.is_empty(),
            commit_index: slot.replica.commit_index(),
            emitted_index: slot.delivered_emitted,
            retained_slots: slot.replica.metrics().retained_slots,
            durable_bytes_since_compact: slot.durable_bytes_since_compact,
            in_flight_slots: slot.replica.in_flight_slots(),
            outstanding_proposals: slot.in_flight_props.len(),
            fenced: slot.replica.is_fenced(),
        })
    }

    /// Returns snapshots for all hosted groups in [`GroupId`] order.
    #[must_use]
    pub fn all_group_stats(&self) -> Vec<GroupStats> {
        self.slots.keys().filter_map(|&id| self.group_stats(id)).collect()
    }

    /// Returns the delivered emitted log index for `group` (tracks `Commit` delivery via
    /// [`MultiShard::poll_actions`] and adopted snapshots).
    #[must_use]
    pub fn group_emitted_index(&self, group: GroupId) -> Option<u64> {
        self.slots.get(&group).map(|s| s.delivered_emitted)
    }

    /// Returns `(through, core_state)` covering `0..=through` for `group` when `emitted_index > 0`
    /// and all emitted `Commit`s up to `replica.emitted_index()` have been polled, ready to pass to
    /// [`MultiShard::compact_group`].
    #[must_use]
    pub fn group_core_state(&self, group: GroupId) -> Option<(Slot, Bytes)> {
        let slot = self.slots.get(&group)?;
        let emitted = slot.delivered_emitted;
        if emitted == 0
            || emitted != slot.replica.emitted_index()
            || slot.staged_actions.iter().any(|a| matches!(a, MultiAction::Commit { .. }))
        {
            return None;
        }
        Some((Slot(emitted - 1), slot.replica.core_state()))
    }

    /// Returns the wire `cluster_id` used by `group` (incorporating any custom `leader_order`).
    #[must_use]
    pub fn group_wire_cluster_id(&self, group: GroupId) -> Option<[u8; 16]> {
        self.slots.get(&group).map(|s| s.wire_cluster_id)
    }

    /// Classifies a wire `cluster_id` against this shard's active routes and tombstones.
    #[must_use]
    pub fn route_cluster(&self, cluster_id: [u8; 16]) -> crate::routing::RouteTarget {
        self.router.lookup(cluster_id)
    }

    /// Returns member views for `group` in leader order (`Replica::members`).
    #[must_use]
    pub fn group_members(&self, group: GroupId) -> Option<Vec<quepaxa::MemberView>> {
        self.slots.get(&group).map(|s| s.replica.members())
    }

    /// Returns a copy of the underlying single-group [`quepaxa::Metrics`] for `group`.
    #[must_use]
    pub fn group_replica_metrics(&self, group: GroupId) -> Option<quepaxa::Metrics> {
        self.slots.get(&group).map(|s| s.replica.metrics().clone())
    }

    /// Computes a deterministic 64-bit state fingerprint across the entire shard (`quepaxa_model`).
    #[cfg(quepaxa_model)]
    #[must_use]
    pub fn fingerprint(&self) -> u64 {
        let mut h = quepaxa::inspect::FastHasher::default();
        core::hash::Hash::hash(self, &mut h);
        core::hash::Hasher::finish(&h)
    }
}
