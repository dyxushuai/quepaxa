//! Invariant checks and linearizability oracle for multi-group simulation (`FR-M16`).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use quepaxa::{Entry, ProposalId, Slot};
use quepaxa_multi::{GroupId, MultiShard, shard_for_group};

use crate::kv::{Kv, State};

#[derive(Default)]
struct GroupOracle {
    /// Agreed log slots across replicas: `slot -> committed entry payloads`.
    agreed_log: BTreeMap<u64, Vec<Bytes>>,
    /// Next expected commit slot per physical node (`None` before first commit on that node).
    next_slot_per_node: BTreeMap<usize, u64>,
    /// Linearizability & applied KV state oracle for this group.
    kv: Kv,
    /// Optional pre-`Slot(0)` baseline state inherited from a parent group at split time.
    baseline_state: Option<State>,
    /// Pending client writes not yet observed committed (`payload -> ()`).
    in_flight_writes: BTreeSet<Bytes>,
}

impl GroupOracle {
    fn new(nodes: usize) -> Self {
        Self {
            agreed_log: BTreeMap::new(),
            next_slot_per_node: BTreeMap::new(),
            kv: Kv::new(nodes),
            baseline_state: None,
            in_flight_writes: BTreeSet::new(),
        }
    }
}

/// Multi-group agreement, sequential commit, and KV linearizability oracle.
pub struct MultiGroupOracle {
    nodes: usize,
    groups: BTreeMap<GroupId, GroupOracle>,
}

impl std::fmt::Debug for MultiGroupOracle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiGroupOracle")
            .field("nodes", &self.nodes)
            .field("groups", &self.groups.len())
            .finish()
    }
}

impl MultiGroupOracle {
    /// Creates an empty oracle for `nodes` physical nodes.
    #[must_use]
    pub fn new(nodes: usize) -> Self {
        Self { nodes, groups: BTreeMap::new() }
    }

    fn group_mut(&mut self, group: GroupId) -> &mut GroupOracle {
        let nodes = self.nodes;
        self.groups.entry(group).or_insert_with(|| GroupOracle::new(nodes))
    }

    /// Registers a group so its metrics and KV state are tracked from startup.
    pub fn ensure_group(&mut self, group: GroupId) {
        let _ = self.group_mut(group);
    }

    /// Records a write invocation on `group` (`k<key>:<tag>`).
    pub fn write_invoked(&mut self, group: GroupId, payload: Bytes) {
        let g = self.group_mut(group);
        g.in_flight_writes.insert(payload.clone());
        g.kv.write_invoked(payload);
    }

    /// Records a write completion acknowledgement (`MultiAction::Committed`) on `group`.
    pub fn write_completed(&mut self, group: GroupId, payload: &Bytes) {
        let g = self.group_mut(group);
        g.in_flight_writes.remove(payload);
        g.kv.write_completed(payload);
    }

    /// Records a linearizable read invocation (`MultiShard::read_barrier`) on `(group, node)`.
    pub fn read_invoked(&mut self, group: GroupId, node: usize, id: ProposalId, key: u8) {
        self.group_mut(group).kv.read_invoked(node, id, key);
    }

    /// Records `MultiAction::ReadReady` on `(group, node)` and validates against the oracle.
    pub fn read_ready(&mut self, group: GroupId, node: usize, id: ProposalId) {
        self.group_mut(group).kv.read_ready(node, id);
    }

    /// Records a dropped read (`MultiAction::Dropped` or node fence/removal).
    pub fn read_dropped(&mut self, group: GroupId, node: usize, id: ProposalId) {
        self.group_mut(group).kv.read_dropped(node, id);
    }

    /// Clears transient per-node KV and pending read state when `node` crashes/restarts.
    pub fn node_restarted(&mut self, node: usize) {
        for g in self.groups.values_mut() {
            g.next_slot_per_node.remove(&node);
            g.kv.restarted(node);
            if let Some(base) = &g.baseline_state {
                g.kv.seed_baseline(node, base.clone());
            }
        }
    }

    /// Drops pending reads for `node` on `group` (e.g. after removal or fence).
    pub fn abandon_group_node(&mut self, group: GroupId, node: usize) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.next_slot_per_node.remove(&node);
            g.kv.abandon_reads(node);
        }
    }

    /// Advances `next_slot_per_node` and adopts `snapshot_state` after `install_snapshot`.
    pub fn snapshot_installed(&mut self, group: GroupId, node: usize, through: Slot, snapshot_state: State) {
        let g = self.group_mut(group);
        g.next_slot_per_node.insert(node, through.0 + 1);
        g.kv.seed_baseline(node, snapshot_state);
    }

    /// Records `MultiAction::Commit` on `(group, node, slot)` and checks strict agreement and
    /// monotonic per-node slot ordering.
    ///
    /// # Errors
    ///
    /// Returns an error description if two nodes disagree on the entries at `slot` or if `node`
    /// commits out of order / skips a slot without a snapshot jump.
    pub fn record_commit(
        &mut self,
        group: GroupId,
        node: usize,
        slot: Slot,
        entries: &[Entry],
    ) -> Result<(), String> {
        let g = self.group_mut(group);
        if let Some(&expected) = g.next_slot_per_node.get(&node)
            && slot.0 != expected
        {
            return Err(format!(
                "group {} node {node} committed slot {} out of order (expected {expected})",
                group.0, slot.0
            ));
        }
        g.next_slot_per_node.insert(node, slot.0 + 1);

        let payloads: Vec<Bytes> = entries.iter().map(|e| e.payload.clone()).collect();
        match g.agreed_log.get(&slot.0) {
            Some(prev) if prev != &payloads => {
                return Err(format!(
                    "group {} slot {} disagreement on node {node}: got {payloads:?}, agreed {prev:?}",
                    group.0, slot.0
                ));
            }
            Some(_) => {}
            None => {
                g.agreed_log.insert(slot.0, payloads.clone());
                let kv_payloads: Vec<Bytes> =
                    payloads.iter().filter(|p| p.starts_with(b"k")).cloned().collect();
                if !kv_payloads.is_empty() {
                    // Shift real log positions by +1 so `(0, 0)` stays strictly before `Slot(0)`.
                    g.kv.first_commit(slot.0.saturating_add(1), &kv_payloads);
                }
            }
        }
        let kv_payloads: Vec<Bytes> = payloads.iter().filter(|p| p.starts_with(b"k")).cloned().collect();
        if !kv_payloads.is_empty() {
            g.kv.apply(node, &kv_payloads);
        }
        Ok(())
    }

    /// Returns the deterministic KV state of `group` on `node`.
    #[must_use]
    pub fn node_state(&self, group: GroupId, node: usize) -> Option<State> {
        self.groups.get(&group).map(|g| g.kv.state(node))
    }

    /// Computes the deterministic KV state of `group` by replaying `agreed_log` up to `through`.
    #[must_use]
    pub fn deterministic_state_through(&self, group: GroupId, through: Slot) -> State {
        let Some(g) = self.groups.get(&group) else {
            return BTreeMap::new();
        };
        let mut state = g.baseline_state.clone().unwrap_or_default();
        for (&slot, payloads) in g.agreed_log.range(..=through.0) {
            let _ = slot;
            for p in payloads {
                if p.starts_with(b"k") {
                    state.insert(crate::kv::key_of(p), p.clone());
                }
            }
        }
        state
    }

    /// Seeds `child`'s applied KV state on `node` from `parent`'s deterministic state at `split_slot`.
    ///
    /// # Errors
    ///
    /// Returns an error if `node`'s applied state on `parent` diverges from the agreed state.
    pub fn seed_split_child(
        &mut self,
        parent: GroupId,
        child: GroupId,
        node: usize,
        split_slot: Slot,
    ) -> Result<(), String> {
        let expected = self.deterministic_state_through(parent, split_slot);
        let actual = self.node_state(parent, node).ok_or_else(|| {
            format!("parent group {} missing when seeding split child {} for node {node}", parent.0, child.0)
        })?;
        if actual != expected {
            return Err(format!(
                "parent group {} node {node} state diverges from agreed state at slot {}",
                parent.0, split_slot.0
            ));
        }
        let c = self.group_mut(child);
        c.baseline_state.get_or_insert_with(|| expected.clone());
        c.kv.seed_baseline(node, expected);
        Ok(())
    }

    /// Seeds `child`'s applied KV state on every node from `parent`'s agreed state at `split_slot`.
    ///
    /// # Errors
    ///
    /// Returns an error if `parent` is missing or if `trigger_node` is at `split_slot` and its
    /// applied parent state diverges from `parent`'s agreed state.
    pub fn seed_split_child_all(
        &mut self,
        parent: GroupId,
        child: GroupId,
        trigger_node: usize,
        split_slot: Slot,
    ) -> Result<(), String> {
        let expected = self.deterministic_state_through(parent, split_slot);
        let Some(p) = self.groups.get(&parent) else {
            return Err(format!("parent group {} missing when seeding split child {}", parent.0, child.0));
        };
        if p.next_slot_per_node.get(&trigger_node).copied() == Some(split_slot.0 + 1)
            && self.node_state(parent, trigger_node).as_ref() != Some(&expected)
        {
            return Err(format!(
                "parent group {} node {trigger_node} state diverges from agreed state at slot {}",
                parent.0, split_slot.0
            ));
        }
        let nodes = self.nodes;
        let c = self.group_mut(child);
        c.baseline_state.get_or_insert_with(|| expected.clone());
        for node in 0..nodes {
            c.kv.seed_baseline(node, expected.clone());
        }
        Ok(())
    }

    /// Total committed slots recorded in `agreed_log` across all groups.
    #[must_use]
    pub fn total_committed_slots(&self) -> u64 {
        self.groups.values().map(|g| g.agreed_log.len() as u64).sum()
    }

    /// Total completed linearizable reads verified across all groups.
    #[must_use]
    pub fn total_reads(&self) -> usize {
        self.groups.values().map(|g| g.kv.reads()).sum()
    }

    /// Runs the linearizability oracle check across every tracked group.
    ///
    /// # Errors
    ///
    /// Returns the first linearizability violation with its `GroupId`.
    pub fn check_all(&self) -> Result<(), String> {
        for (&gid, g) in &self.groups {
            g.kv.check().map_err(|e| format!("group {}: {e}", gid.0))?;
        }
        Ok(())
    }
}

/// Checks structural and quiescence invariants on a single [`MultiShard`].
///
/// # Errors
///
/// Returns an error string if any shard invariant is violated.
pub fn check_shard_invariants(shard: &MultiShard) -> Result<(), String> {
    if shard.is_idle() && shard.next_deadline().is_some() {
        return Err(format!(
            "shard {:?} violates `is_idle() ==> next_deadline().is_none()` (deadline={:?})",
            shard.config().shard_id,
            shard.next_deadline()
        ));
    }
    if shard.metrics().total_groups != shard.group_count() as u64 {
        return Err(format!(
            "shard {:?} total_groups metric {} != group_count {}",
            shard.config().shard_id,
            shard.metrics().total_groups,
            shard.group_count()
        ));
    }
    let num_shards = shard.config().num_shards;
    let shard_id = shard.config().shard_id.0 as usize;
    for stats in shard.all_group_stats() {
        let routed = shard_for_group(stats.id, num_shards);
        if routed != shard_id {
            return Err(format!("group {} routed to shard {routed}, expected {shard_id}", stats.id.0));
        }
    }
    Ok(())
}
