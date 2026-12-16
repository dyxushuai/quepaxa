//! Group split/merge lifecycle state machines and deterministic `leader_order` balancing
//! (`FR-M10`, `FR-M11`, `FR-M12`).

use alloc::vec::Vec;
use bytes::Bytes;
use quepaxa::{NodeId, ProposalId, Slot};

use crate::types::GroupId;

/// Per-parent online split state machine (`FR-M11`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) enum SplitState {
    /// Split barrier command has been proposed in the parent log; waiting to commit/apply.
    Proposed {
        /// Child group being split out.
        child: GroupId,
        /// Proposal id of the parent split command.
        barrier_id: ProposalId,
    },
    /// Split command committed and applied at `split_slot`; ready for `take_split_marker`.
    Ready {
        /// Child group to initialize.
        child: GroupId,
        /// Parent log slot at which the split command applied.
        split_slot: Slot,
        /// Parent `core_state` at `split_slot` iff `emitted_index == split_slot + 1`.
        core_state: Option<Bytes>,
    },
}

/// Three-phase per-source merge drain state machine (`FR-M12`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) enum MergeState {
    /// Phase 1: new proposals rejected (`GroupMerging`); draining prior in-flight proposals.
    DrainingProposals {
        /// Target group absorbing the source range.
        target: GroupId,
    },
    /// Phase 2: all prior proposals settled; waiting for `read_barrier` (`Action::ReadReady`).
    DrainingBarrier {
        /// Target group absorbing the source range.
        target: GroupId,
        /// Read barrier id issued after proposals drained.
        barrier_id: ProposalId,
    },
    /// Phase 3: read barrier settled at `barrier_slot`; ready for `complete_merge_remove`.
    DrainReady {
        /// Target group absorbing the source range.
        target: GroupId,
        /// Applied slot returned by `Action::ReadReady`.
        barrier_slot: Slot,
    },
}

impl MergeState {
    #[must_use]
    pub(crate) const fn target(self) -> GroupId {
        match self {
            Self::DrainingProposals { target }
            | Self::DrainingBarrier { target, .. }
            | Self::DrainReady { target, .. } => target,
        }
    }
}

/// Unified per-group split/merge lifecycle state machine (`FR-M11`, `FR-M12`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) enum GroupLifecycle {
    /// No active split or merge operation on this group.
    #[default]
    Idle,
    /// Active online split barrier or ready marker on this parent group.
    Split(SplitState),
    /// Active three-phase merge drain on this source group.
    Merge(MergeState),
}

impl GroupLifecycle {
    /// Whether no split or merge operation is currently active.
    #[must_use]
    pub(crate) const fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }

    /// Whether a merge drain is currently active on this group.
    #[must_use]
    pub(crate) const fn is_merging(&self) -> bool {
        matches!(self, Self::Merge(_))
    }
}

/// Typed completion marker extracted from a parent group once its split barrier commits via
/// [`crate::MultiShard::take_split_marker`] for child group creation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[must_use]
pub struct SplitMarker {
    parent: GroupId,
    child: GroupId,
    split_slot: Slot,
    core_state: Option<Bytes>,
}

impl SplitMarker {
    pub(crate) fn new(parent: GroupId, child: GroupId, split_slot: Slot, core_state: Option<Bytes>) -> Self {
        Self { parent, child, split_slot, core_state }
    }

    /// Parent group from which this split marker was extracted.
    #[must_use]
    pub const fn parent(&self) -> GroupId {
        self.parent
    }

    /// Child group authorized by this split marker.
    #[must_use]
    pub const fn child(&self) -> GroupId {
        self.child
    }

    /// Parent log slot at which the split barrier applied.
    #[must_use]
    pub const fn split_slot(&self) -> Slot {
        self.split_slot
    }

    /// Encoded parent `CoreState` at `split_slot` iff `emitted_index == split_slot + 1`.
    #[must_use]
    pub fn core_state(&self) -> Option<&Bytes> {
        self.core_state.as_ref()
    }
}

/// Computes a deterministic balanced `leader_order` for `group` over `members` (`FR-M10`).
///
/// Sorts `members` by [`NodeId`] and rotates left by `(group.0 % (members.len() as u64)) as usize`
/// so initial preferred leaders spread evenly across nodes.
#[must_use]
pub fn balanced_leader_order(group: GroupId, members: &[NodeId]) -> Vec<NodeId> {
    if members.is_empty() {
        return Vec::new();
    }
    let mut order = members.to_vec();
    order.sort_unstable();
    let shift = (group.0 % (order.len() as u64)) as usize;
    order.rotate_left(shift);
    order
}
