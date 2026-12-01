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

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use quepaxa::inspect::{Inspection, Observation, ProposalView, RegisterView};
use quepaxa::{Entry, NodeId, ProposalId, Replica};

type Value = (u32, u64, u64, u64);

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

/// Evidence observed so far in one execution.
#[derive(Clone, Debug, Default)]
pub struct History {
    decided: BTreeMap<u64, Value>,
    lock_step: BTreeMap<u64, u32>,
    /// Leader-priority values per slot, as a bitmask of replicas whose registers showed them.
    leader_values: BTreeMap<u64, BTreeMap<Value, u64>>,
    /// Current step-4 leader-priority first values per slot across live replicas.
    step4_firsts: BTreeMap<u64, BTreeMap<Value, u64>>,
    /// Per-replica cache of step-4 `(slot -> value)` currently reflected in `step4_firsts`.
    node_step4: BTreeMap<usize, BTreeMap<u64, Value>>,
    /// Step-4 fast-path locks per slot, with the replica bitmask forming the majority.
    fast_locked: BTreeMap<u64, (Value, u64)>,
    /// Per-replica contiguous decided prefix already checked in `observe_replica`.
    /// Pure observation cache; excluded from `PartialEq`/`Hash` for model-checker state dedup.
    node_log_seen: BTreeMap<usize, u64>,
}

impl PartialEq for History {
    fn eq(&self, other: &Self) -> bool {
        self.decided == other.decided
            && self.lock_step == other.lock_step
            && self.leader_values == other.leader_values
            && self.step4_firsts == other.step4_firsts
            && self.node_step4 == other.node_step4
            && self.fast_locked == other.fast_locked
    }
}

impl Eq for History {}

impl std::hash::Hash for History {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.decided.hash(state);
        self.lock_step.hash(state);
        self.leader_values.hash(state);
        self.step4_firsts.hash(state);
        self.node_step4.hash(state);
        self.fast_locked.hash(state);
    }
}

fn bit(replica: usize) -> u64 {
    debug_assert!(replica < 64, "bitmask History requires replica < 64");
    1u64 << replica
}

fn mask_replicas(mask: u64) -> Vec<usize> {
    (0..64).filter(|&i| (mask & (1u64 << i)) != 0).collect()
}

fn check_g3_register(
    replica: usize,
    slot: u64,
    reg: &RegisterView,
    lock: u32,
    decided: Value,
) -> Result<(), String> {
    let current = [reg.first, reg.agg].into_iter().filter(|_| reg.step >= lock);
    let previous = [reg.prev_agg].into_iter().filter(|_| reg.step > lock);
    for p in current.chain(previous).flatten() {
        if p.value() != decided {
            return Err(format!(
                "G3 value lock: n{replica} slot {slot} step {} holds {}, decided {decided:?} locks from step {lock}",
                reg.step,
                show(&p)
            ));
        }
    }
    Ok(())
}

impl History {
    /// Every decided slot and its agreed value `(origin, incarnation, seq, digest)`.
    #[must_use]
    pub fn decided(&self) -> &BTreeMap<u64, (u32, u64, u64, u64)> {
        &self.decided
    }

    /// A replica crashed: evidence only its volatile state showed is gone.
    pub fn forget(&mut self, epochs: &Epochs, replica: usize) {
        self.node_log_seen.remove(&replica);
        let clear = !bit(replica);
        for values in self.leader_values.values_mut() {
            for seen in values.values_mut() {
                *seen &= clear;
            }
            values.retain(|_, seen| *seen != 0);
        }
        if let Some(prev) = self.node_step4.remove(&replica) {
            for (slot, val) in prev {
                if let Some(holders) = self.step4_firsts.get_mut(&slot) {
                    if let Some(seen) = holders.get_mut(&val) {
                        *seen &= clear;
                        if *seen == 0 {
                            holders.remove(&val);
                        }
                    }
                    if holders.is_empty() {
                        self.step4_firsts.remove(&slot);
                    }
                }
            }
        }
        for (_, seen) in self.fast_locked.values_mut() {
            *seen &= clear;
        }
        self.fast_locked.retain(|slot, (_, seen)| epochs.majority_mask(*slot, *seen));
    }

    fn record_decision(&mut self, slot: u64, v: &ProposalView, step: Option<u32>) -> Result<bool, String> {
        let mut lock_or_decided_changed = false;
        match self.decided.get(&slot) {
            Some(d) if *d != v.value() => {
                return Err(format!("G1 agreement: slot {slot} decided {d:?} and {:?}", v.value()));
            }
            Some(_) => {}
            None => {
                let val = v.value();
                self.decided.insert(slot, val);
                if let Some((locked, _)) = self.fast_locked.get(&slot)
                    && *locked != val
                {
                    return Err(format!(
                        "G4 fast-path lock: slot {slot} was locked to {locked:?} by a majority but decided {val:?}"
                    ));
                }
                lock_or_decided_changed = true;
            }
        }
        if let Some(step) = step {
            let lock = 4 * (step / 4 + 1);
            self.lock_step
                .entry(slot)
                .and_modify(|l| {
                    if lock < *l {
                        *l = lock;
                        lock_or_decided_changed = true;
                    }
                })
                .or_insert_with(|| {
                    lock_or_decided_changed = true;
                    lock
                });
        }
        Ok(lock_or_decided_changed)
    }

    fn record_register(
        &mut self,
        replica: usize,
        slot: u64,
        reg: &RegisterView,
        next_step4: &mut BTreeMap<u64, Value>,
    ) -> Result<(), String> {
        let b = bit(replica);
        for p in [reg.first, reg.agg, reg.prev_agg].into_iter().flatten() {
            if p.priority == u64::MAX {
                let values = self.leader_values.entry(slot).or_default();
                *values.entry(p.value()).or_insert(0) |= b;
                if values.len() > 1 {
                    let values: Vec<_> =
                        values.iter().map(|(val, mask)| (*val, mask_replicas(*mask))).collect();
                    return Err(format!(
                        "G5 unique H: slot {slot} had leader-priority values (value, seen at) {values:?}"
                    ));
                }
            }
        }
        if reg.step == 4
            && let Some(f) = reg.first.filter(|f| f.priority == u64::MAX)
        {
            next_step4.insert(slot, f.value());
        }
        if let (Some(&lock), Some(&decided)) = (self.lock_step.get(&slot), self.decided.get(&slot)) {
            check_g3_register(replica, slot, reg, lock, decided)?;
        }
        Ok(())
    }

    fn finish_step4(
        &mut self,
        epochs: &Epochs,
        replica: usize,
        next_step4: BTreeMap<u64, Value>,
    ) -> Result<(), String> {
        let b = bit(replica);
        let clear = !b;
        let prev_step4 = self.node_step4.remove(&replica).unwrap_or_default();
        for (slot, old_val) in &prev_step4 {
            if next_step4.get(slot) != Some(old_val)
                && let Some(holders) = self.step4_firsts.get_mut(slot)
            {
                if let Some(seen) = holders.get_mut(old_val) {
                    *seen &= clear;
                    if *seen == 0 {
                        holders.remove(old_val);
                    }
                }
                if holders.is_empty() {
                    self.step4_firsts.remove(slot);
                }
            }
        }
        for (&slot, &val) in &next_step4 {
            if prev_step4.get(&slot) == Some(&val) && self.fast_locked.contains_key(&slot) {
                continue;
            }
            let mask = {
                let entry = self.step4_firsts.entry(slot).or_default().entry(val).or_insert(0);
                *entry |= b;
                *entry
            };
            if !self.fast_locked.contains_key(&slot) && epochs.majority_mask(slot, mask) {
                self.fast_locked.insert(slot, (val, mask));
                if let Some(&d) = self.decided.get(&slot)
                    && d != val
                {
                    return Err(format!(
                        "G4 fast-path lock: slot {slot} was locked to {val:?} by a majority but decided {d:?}"
                    ));
                }
            }
        }
        if !next_step4.is_empty() {
            self.node_step4.insert(replica, next_step4);
        }
        Ok(())
    }

    /// Copy-on-write wrapper around [`Self::observe_replica`]: skips cloning `Arc<History>`
    /// when `target`'s state is already reflected in `self` and upholds G1/G3.
    pub fn observe_replica_cow<'a>(
        this: &mut std::sync::Arc<Self>,
        epochs: &Epochs,
        replica: usize,
        target: &Replica,
        peers: impl FnOnce() -> Vec<(usize, &'a Replica)>,
    ) -> Result<(), String> {
        let b = bit(replica);
        let prev_step4 = this.node_step4.get(&replica);
        let expected_step4 = prev_step4.map_or(0, BTreeMap::len);
        let prev_seen = this.node_log_seen.get(&replica).copied().unwrap_or(0);
        let mut matched_step4 = 0usize;
        let mut needs_mut = false;

        target.observe_state_from(prev_seen, |obs| match obs {
            Observation::Decided(slot, v) => {
                match this.decided.get(&slot) {
                    Some(d) if *d != v.value() => {
                        return Err(format!("G1 agreement: slot {slot} decided {d:?} and {:?}", v.value()));
                    }
                    Some(_) => {}
                    None => needs_mut = true,
                }
                Ok::<_, String>(())
            }
            Observation::DecidedHere(slot, v, step) => {
                match this.decided.get(&slot) {
                    Some(d) if *d != v.value() => {
                        return Err(format!("G1 agreement: slot {slot} decided {d:?} and {:?}", v.value()));
                    }
                    Some(_) => {}
                    None => needs_mut = true,
                }
                let lock = 4 * (step / 4 + 1);
                if this.lock_step.get(&slot).is_none_or(|&l| lock < l) {
                    needs_mut = true;
                }
                Ok(())
            }
            Observation::Register(slot, reg) => {
                for p in [reg.first, reg.agg, reg.prev_agg].into_iter().flatten() {
                    if p.priority == u64::MAX {
                        let seen = this
                            .leader_values
                            .get(&slot)
                            .and_then(|vals| vals.get(&p.value()))
                            .copied()
                            .unwrap_or(0);
                        if (seen & b) == 0 {
                            needs_mut = true;
                        }
                    }
                }
                if reg.step == 4
                    && let Some(f) = reg.first.filter(|f| f.priority == u64::MAX)
                {
                    if prev_step4.and_then(|m| m.get(&slot)) == Some(&f.value()) {
                        matched_step4 += 1;
                    } else {
                        needs_mut = true;
                    }
                }
                if let (Some(&lock), Some(&decided)) = (this.lock_step.get(&slot), this.decided.get(&slot)) {
                    check_g3_register(replica, slot, &reg, lock, decided)?;
                }
                Ok(())
            }
        })?;

        if !needs_mut && matched_step4 == expected_step4 {
            return Ok(());
        }
        std::sync::Arc::make_mut(this).observe_replica(epochs, replica, target, peers)
    }

    /// Incrementally folds one replica's state into the history without allocating an
    /// `Inspection` or scanning other replicas unless `decided`/`lock_step` newly updates.
    pub fn observe_replica<'a>(
        &mut self,
        epochs: &Epochs,
        replica: usize,
        target: &Replica,
        peers: impl FnOnce() -> Vec<(usize, &'a Replica)>,
    ) -> Result<(), String> {
        let prev_seen = self.node_log_seen.get(&replica).copied().unwrap_or(0);
        let mut changed_slots = Vec::new();
        let mut next_step4 = BTreeMap::new();
        target.observe_state_from(prev_seen, |obs| match obs {
            Observation::Decided(slot, v) => {
                if self.record_decision(slot, &v, None)? {
                    changed_slots.push(slot);
                }
                Ok::<_, String>(())
            }
            Observation::DecidedHere(slot, v, step) => {
                if self.record_decision(slot, &v, Some(step))? {
                    changed_slots.push(slot);
                }
                Ok::<_, String>(())
            }
            Observation::Register(slot, reg) => self.record_register(replica, slot, &reg, &mut next_step4),
        })?;
        self.finish_step4(epochs, replica, next_step4)?;
        let tip = target.commit_index();
        if tip > prev_seen {
            self.node_log_seen.insert(replica, tip);
        }
        if !changed_slots.is_empty() {
            let other_peers = peers();
            for slot in changed_slots {
                if let (Some(&lock), Some(&decided)) = (self.lock_step.get(&slot), self.decided.get(&slot)) {
                    for &(peer_id, peer) in &other_peers {
                        if peer_id != replica
                            && let Some(reg) = peer.register_view(slot)
                        {
                            check_g3_register(peer_id, slot, &reg, lock, decided)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Folds the live replicas' state into the history and checks G1, G3, G4 and G5.
    pub fn observe(&mut self, epochs: &Epochs, replicas: &[(usize, Inspection)]) -> Result<(), String> {
        for (_, ins) in replicas {
            for (s, v) in &ins.decided {
                self.record_decision(*s, v, None)?;
            }
            for (s, v, step) in &ins.decided_here {
                self.record_decision(*s, v, Some(*step))?;
            }
        }
        for (i, ins) in replicas {
            let mut next_step4 = BTreeMap::new();
            for (slot, reg) in &ins.registers {
                self.record_register(*i, *slot, reg, &mut next_step4)?;
            }
            self.finish_step4(epochs, *i, next_step4)?;
        }
        Ok(())
    }
}

/// The agreed log as clients observe it, built from every replica's commits.
#[derive(Clone, Debug, Default, Hash, PartialEq, Eq)]
pub struct Ledger {
    proposed: BTreeSet<Bytes>,
    log: BTreeMap<u64, Vec<Entry>>,
    committed_at: BTreeMap<Bytes, u64>,
}

impl Ledger {
    /// A client proposed `payload`; payloads must be unique per execution.
    pub fn proposed(&mut self, payload: Bytes) {
        self.proposed.insert(payload);
    }

    /// A replica committed `entries` in `slot`; returns whether the slot is new to the log.
    pub fn commit(&mut self, slot: u64, entries: &[Entry]) -> Result<bool, String> {
        if let Some(agreed) = self.log.get(&slot) {
            return if agreed == entries {
                Ok(false)
            } else {
                Err(format!("agreement broken at slot {slot}: {agreed:?} vs {entries:?}"))
            };
        }
        for e in entries {
            if !self.proposed.contains(&e.payload) {
                return Err(format!("validity: {:?} was never proposed", e.payload));
            }
            if let Some(at) = self.committed_at.insert(e.payload.clone(), slot) {
                return Err(format!("{:?} committed twice, in slots {at} and {slot}", e.payload));
            }
        }
        self.log.insert(slot, entries.to_vec());
        Ok(true)
    }

    /// `origin` reported its proposal `id` with `payload` as committed in `slot`. The slot
    /// is exact, except that a proposal resolved by installing a snapshot through `installed`
    /// reports `installed` and is at or before it.
    pub fn acknowledged(
        &self,
        origin: NodeId,
        id: ProposalId,
        payload: &Bytes,
        slot: u64,
        installed: Option<u64>,
    ) -> Result<(), String> {
        let exact = |e: &Entry| e.origin == origin && e.id == id && e.payload == *payload;
        let from = if installed == Some(slot) { 0 } else { slot };
        if self.log.range(from..=slot).any(|(_, es)| es.iter().any(exact)) {
            return Ok(());
        }
        let at: Vec<_> = self
            .log
            .iter()
            .filter(|(_, es)| es.iter().any(|e| e.payload == *payload))
            .map(|(s, _)| s)
            .collect();
        Err(format!(
            "{origin:?} reported Committed {id:?} at slot {slot} but it is not logged there (payload {payload:?} logged at {at:?})"
        ))
    }

    /// Whether `payload` was committed in some slot.
    #[must_use]
    pub fn is_committed(&self, payload: &Bytes) -> bool {
        self.committed_at.contains_key(payload)
    }

    /// Slots decided so far.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.log.len()
    }

    /// Entries committed so far.
    #[must_use]
    pub fn entries(&self) -> usize {
        self.committed_at.len()
    }

    /// Payloads proposed so far.
    #[must_use]
    pub fn proposals(&self) -> usize {
        self.proposed.len()
    }
}

/// The members currently forming a connected majority, each with the time from which its
/// writes are held to the progress bound.
#[derive(Clone, Debug, Default)]
pub struct Progress {
    held: BTreeMap<usize, u64>,
}

impl Progress {
    /// Records the healthy members at `now`. One that joins is held from now (it may have to
    /// catch up); one that leaves, and everyone once no majority is left, is no longer held.
    pub fn observe(&mut self, now: u64, healthy: &BTreeSet<usize>, members: usize) {
        if healthy.len() <= members / 2 {
            self.held.clear();
            return;
        }
        self.held.retain(|i, _| healthy.contains(i));
        for &i in healthy {
            self.held.entry(i).or_insert(now);
        }
    }

    /// Whether `node` is in the majority, its writes held to the bound.
    #[must_use]
    pub fn holds(&self, node: usize) -> bool {
        self.held.contains_key(&node)
    }

    /// The held members and since when.
    pub fn held(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        self.held.iter().map(|(i, t)| (*i, *t))
    }

    /// Forgets everything (faults stopped).
    pub fn clear(&mut self) {
        self.held.clear();
    }
}

fn show(p: &ProposalView) -> String {
    format!("prio {:#x} value {:?}", p.priority, p.value())
}

/// Checks per-replica internal invariants enforced across every simulation step:
/// entry accounting (E1/E2/E4/E5/E6), Q1 fetch-slot / `pending_forwards` `MAX_SLOT`
/// consistency, and Q2 `PipelineTuner` bounds.
pub fn check_replica(r: &Replica) -> Result<(), String> {
    r.check_entries()?;
    r.check_fetch_and_tuner()
}

#[cfg(test)]
mod tests {
    use super::*;
    use quepaxa::{Config, Timestamp};

    #[test]
    fn check_replica_enforces_q1_and_q2_invariants() {
        let mut cfg = Config::new([7; 16], NodeId(0), vec![NodeId(0), NodeId(1), NodeId(2)], [1; 32]);
        cfg.max_in_flight_slots = 8;
        cfg.tune_in_flight_slots = true;
        let r = Replica::new(cfg, [], Timestamp(0)).unwrap();
        assert_eq!(check_replica(&r), Ok(()));
    }
}
