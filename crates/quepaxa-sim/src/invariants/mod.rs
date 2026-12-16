//! The paper's global invariants checked across real replicas (spec §9; paper deep read
//! §10), on protocol-internal state exposed by `Replica::inspect` (feature `model`).
//!
//! - **G1 agreement**: a slot is only ever decided to one value.
//! - **G3 value lock**: once some proposer decided `v` in round `r`, every value stored at a
//!   step `≥ 4(r+1)` (and every previous-step aggregate above it) carries `v`.
//! - **G4 fast-path lock**: once a majority of the slot's members held the leader's
//!   top-priority proposal as the first value of step 4, the slot can only decide that value.
//! - **G5 unique H**: at most one distinct value ever carries the leader priority per slot.
//!
//! [`Ledger`] checks what clients see: agreement and validity of committed entries, each
//! payload committed at most once, and `Committed` only for the exact proposal in the log.
//!
//! [`Progress`] tracks which replicas form a connected majority, so that their writes can be
//! held to a commit-latency bound while faults go on elsewhere.
//!
//! Registers move on and are discarded after a durable decision, so the evidence behind
//! G1, G4 and G5 is accumulated in a [`History`] rather than re-derived from the current
//! state alone. Evidence remembers which replicas showed it: a crash discards what only the
//! crashed replica's volatile state showed (it never had an effect: replies wait for
//! durability), while durable state is observed again after recovery.

mod history;
mod ledger;
mod progress;

use std::collections::{BTreeMap, BTreeSet};

use quepaxa::Replica;

pub use history::History;
pub use ledger::Ledger;
pub use progress::Progress;

/// Who the members of every slot are: the configured ones, then each applied epoch's from
/// its first slot on. Membership changes may grow or shrink the cluster, so a majority is
/// always that of the slot's own members.
#[derive(Clone, Debug, Default, Hash, PartialEq, Eq)]
pub struct Epochs {
    /// The configured members (epoch 0).
    pub initial: Vec<usize>,
    /// Every applied epoch: first slot and members. All replicas must agree on them.
    pub applied: BTreeMap<u64, (u64, Vec<usize>)>,
}

impl Epochs {
    /// The members of `slot`.
    #[must_use]
    pub fn members(&self, slot: u64) -> &[usize] {
        // Epochs start in increasing slots.
        self.applied.values().rev().find(|(from, _)| *from <= slot).map_or(&self.initial, |(_, m)| m)
    }

    /// Whether `seen` holds a majority of `slot`'s members.
    #[must_use]
    pub fn majority(&self, slot: u64, seen: &BTreeSet<usize>) -> bool {
        let members = self.members(slot);
        2 * members.iter().filter(|m| seen.contains(m)).count() > members.len()
    }

    /// Whether `seen_mask` (`1u64 << replica`) holds a majority of `slot`'s members.
    #[must_use]
    pub fn majority_mask(&self, slot: u64, seen_mask: u64) -> bool {
        let members = self.members(slot);
        2 * members.iter().filter(|&&m| m < 64 && (seen_mask & (1u64 << m)) != 0).count() > members.len()
    }
}

/// Checks per-replica internal invariants enforced across every simulation step:
/// entry accounting (E1/E2/E4/E5/E6), Q1 fetch-slot / `pending_forwards` `MAX_SLOT`
/// consistency, and Q2 `PipelineTuner` bounds.
///
/// # Errors
///
/// Returns an error string if any internal replica invariant is violated.
pub fn check_replica(r: &Replica) -> Result<(), String> {
    r.check_entries()?;
    r.check_fetch_and_tuner()
}

#[cfg(test)]
mod tests {
    use super::*;
    use quepaxa::{Config, NodeId, Timestamp};

    #[test]
    fn check_replica_enforces_q1_and_q2_invariants() {
        let mut cfg = Config::new([7; 16], NodeId(0), vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]);
        cfg.max_in_flight_slots = 8;
        cfg.tune_in_flight_slots = true;
        let r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
        assert_eq!(check_replica(&r), Ok(()));
    }
}
