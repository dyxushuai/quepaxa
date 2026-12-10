use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use quepaxa::Replica;
use quepaxa::inspect::{Inspection, Observation, ProposalView, RegisterView};

use super::Epochs;

type Value = (u32, u64, u64, u64);

/// Evidence fields compared and hashed for model-checker state deduplication.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Evidence {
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
}

/// Evidence observed so far in one execution.
#[derive(Clone, Debug, Default)]
pub struct History {
    ev: Evidence,
    /// Per-replica contiguous decided prefix already checked in `observe_replica`.
    /// Pure observation cache; excluded from `PartialEq`/`Hash` for model-checker state dedup.
    node_log_seen: BTreeMap<usize, u64>,
}

impl PartialEq for History {
    fn eq(&self, other: &Self) -> bool {
        self.ev == other.ev
    }
}

impl Eq for History {}

impl std::hash::Hash for History {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.ev.hash(state);
    }
}

struct Delta {
    replica: usize,
    new_decided: BTreeMap<u64, Value>,
    new_lock_step: BTreeMap<u64, u32>,
    new_leader_values: BTreeMap<u64, Value>,
    next_step4: BTreeMap<u64, Value>,
    step4_changed: bool,
    new_fast_locked: BTreeMap<u64, (Value, u64)>,
    new_log_seen: Option<u64>,
}

fn bit(replica: usize) -> u64 {
    debug_assert!(replica < 64, "bitmask History requires replica < 64");
    1u64 << replica
}

fn mask_replicas(mask: u64) -> Vec<usize> {
    (0..64).filter(|&i| (mask & (1u64 << i)) != 0).collect()
}

fn lock_step_for(step: u32) -> u32 {
    4 * (step / 4 + 1)
}

fn g1_error(slot: u64, prev: Value, next: Value) -> String {
    format!("G1 agreement: slot {slot} decided {prev:?} and {next:?}")
}

fn g4_error(slot: u64, locked: Value, decided: Value) -> String {
    format!("G4 fast-path lock: slot {slot} was locked to {locked:?} by a majority but decided {decided:?}")
}

fn remove_step4_holder(
    step4_firsts: &mut BTreeMap<u64, BTreeMap<Value, u64>>,
    slot: u64,
    val: Value,
    clear: u64,
) {
    if let Some(holders) = step4_firsts.get_mut(&slot) {
        if let Some(seen) = holders.get_mut(&val) {
            *seen &= clear;
            if *seen == 0 {
                holders.remove(&val);
            }
        }
        if holders.is_empty() {
            step4_firsts.remove(&slot);
        }
    }
}

fn show(p: &ProposalView) -> String {
    format!("prio {:#x} value {:?}", p.priority, p.value())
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

fn check_and_plan_decision(
    ev: &Evidence,
    new_decided: &mut BTreeMap<u64, Value>,
    new_lock_step: &mut BTreeMap<u64, u32>,
    slot: u64,
    v: &ProposalView,
    step: Option<u32>,
) -> Result<(), String> {
    let val = v.value();
    match new_decided.get(&slot).or_else(|| ev.decided.get(&slot)) {
        Some(&d) if d != val => return Err(g1_error(slot, d, val)),
        Some(_) => {}
        None => {
            if let Some(&(locked, _)) = ev.fast_locked.get(&slot)
                && locked != val
            {
                return Err(g4_error(slot, locked, val));
            }
            new_decided.insert(slot, val);
        }
    }
    if let Some(step) = step {
        let lock = lock_step_for(step);
        let current = new_lock_step.get(&slot).or_else(|| ev.lock_step.get(&slot)).copied();
        if current.is_none_or(|l| lock < l) {
            new_lock_step.insert(slot, lock);
        }
    }
    Ok(())
}

fn plan_leader_value(
    ev: &Evidence,
    new_leader_values: &mut BTreeMap<u64, Value>,
    replica: usize,
    slot: u64,
    val: Value,
) -> Result<(), String> {
    let b = bit(replica);
    let existing = ev.leader_values.get(&slot);
    let conflict = existing.is_some_and(|m| m.keys().any(|&k| k != val))
        || new_leader_values.get(&slot).is_some_and(|&v| v != val);
    if conflict {
        let mut summary: BTreeMap<Value, Vec<usize>> = existing
            .map(|m| m.iter().map(|(&k, &mask)| (k, mask_replicas(mask))).collect())
            .unwrap_or_default();
        for v in [Some(val), new_leader_values.get(&slot).copied()].into_iter().flatten() {
            let entry = summary.entry(v).or_default();
            if !entry.contains(&replica) {
                entry.push(replica);
            }
        }
        let values: Vec<_> = summary.into_iter().collect();
        return Err(format!(
            "G5 unique H: slot {slot} had leader-priority values (value, seen at) {values:?}"
        ));
    }
    let seen = existing.and_then(|m| m.get(&val)).copied().unwrap_or(0);
    if (seen & b) == 0 {
        new_leader_values.insert(slot, val);
    }
    Ok(())
}

impl History {
    /// Every decided slot and its agreed value `(origin, incarnation, seq, digest)`.
    #[must_use]
    pub fn decided(&self) -> &BTreeMap<u64, (u32, u64, u64, u64)> {
        &self.ev.decided
    }

    /// A replica crashed: evidence only its volatile state showed is gone.
    pub fn forget(&mut self, epochs: &Epochs, replica: usize) {
        self.node_log_seen.remove(&replica);
        let clear = !bit(replica);
        for values in self.ev.leader_values.values_mut() {
            for seen in values.values_mut() {
                *seen &= clear;
            }
            values.retain(|_, seen| *seen != 0);
        }
        if let Some(prev) = self.ev.node_step4.remove(&replica) {
            for (slot, val) in prev {
                remove_step4_holder(&mut self.ev.step4_firsts, slot, val, clear);
            }
        }
        for (_, seen) in self.ev.fast_locked.values_mut() {
            *seen &= clear;
        }
        self.ev.fast_locked.retain(|slot, (_, seen)| epochs.majority_mask(*slot, *seen));
    }

    fn plan_observations(
        &self,
        epochs: &Epochs,
        replica: usize,
        visit: impl FnOnce(&mut dyn FnMut(Observation) -> Result<(), String>) -> Result<(), String>,
        tip: Option<u64>,
    ) -> Result<Option<Delta>, String> {
        let b = bit(replica);
        let prev_seen = self.node_log_seen.get(&replica).copied().unwrap_or(0);
        let mut new_decided = BTreeMap::new();
        let mut new_lock_step = BTreeMap::new();
        let mut new_leader_values = BTreeMap::new();
        let mut next_step4 = BTreeMap::new();

        visit(&mut |obs| match obs {
            Observation::Decided(slot, v) => {
                check_and_plan_decision(&self.ev, &mut new_decided, &mut new_lock_step, slot, &v, None)
            }
            Observation::DecidedHere(slot, v, step) => {
                check_and_plan_decision(&self.ev, &mut new_decided, &mut new_lock_step, slot, &v, Some(step))
            }
            Observation::Register(slot, reg) => {
                for p in [reg.first, reg.agg, reg.prev_agg].into_iter().flatten() {
                    if p.priority == u64::MAX {
                        plan_leader_value(&self.ev, &mut new_leader_values, replica, slot, p.value())?;
                    }
                }
                if reg.step == 4
                    && let Some(f) = reg.first.filter(|f| f.priority == u64::MAX)
                {
                    next_step4.insert(slot, f.value());
                }
                let lock = new_lock_step.get(&slot).or_else(|| self.ev.lock_step.get(&slot)).copied();
                let decided = new_decided.get(&slot).or_else(|| self.ev.decided.get(&slot)).copied();
                if let (Some(lock), Some(decided)) = (lock, decided) {
                    check_g3_register(replica, slot, &reg, lock, decided)?;
                }
                Ok(())
            }
        })?;

        let step4_changed = match self.ev.node_step4.get(&replica) {
            None => !next_step4.is_empty(),
            Some(prev) => prev != &next_step4,
        };
        let mut new_fast_locked = BTreeMap::new();
        for (&slot, &val) in &next_step4 {
            if !self.ev.fast_locked.contains_key(&slot) {
                let cur_mask =
                    self.ev.step4_firsts.get(&slot).and_then(|m| m.get(&val)).copied().unwrap_or(0);
                let mask = cur_mask | b;
                if epochs.majority_mask(slot, mask) {
                    let decided = new_decided.get(&slot).or_else(|| self.ev.decided.get(&slot)).copied();
                    if let Some(d) = decided
                        && d != val
                    {
                        return Err(g4_error(slot, val, d));
                    }
                    new_fast_locked.insert(slot, (val, mask));
                }
            }
        }

        if new_decided.is_empty()
            && new_lock_step.is_empty()
            && new_leader_values.is_empty()
            && !step4_changed
            && new_fast_locked.is_empty()
        {
            return Ok(None);
        }

        Ok(Some(Delta {
            replica,
            new_decided,
            new_lock_step,
            new_leader_values,
            next_step4,
            step4_changed,
            new_fast_locked,
            new_log_seen: tip.filter(|&t| t > prev_seen),
        }))
    }

    fn plan(&self, epochs: &Epochs, replica: usize, target: &Replica) -> Result<Option<Delta>, String> {
        let prev_seen = self.node_log_seen.get(&replica).copied().unwrap_or(0);
        self.plan_observations(
            epochs,
            replica,
            |cb| target.observe_state_from(prev_seen, cb),
            Some(target.commit_index()),
        )
    }

    fn apply_delta<'a>(
        &mut self,
        delta: Delta,
        peers: impl FnOnce() -> Vec<(usize, &'a Replica)>,
    ) -> Result<(), String> {
        let mut changed_slots = BTreeSet::new();
        for (slot, val) in delta.new_decided {
            self.ev.decided.insert(slot, val);
            changed_slots.insert(slot);
        }
        for (slot, lock) in delta.new_lock_step {
            self.ev.lock_step.insert(slot, lock);
            changed_slots.insert(slot);
        }
        let b = bit(delta.replica);
        for (slot, val) in delta.new_leader_values {
            *self.ev.leader_values.entry(slot).or_default().entry(val).or_insert(0) |= b;
        }
        if delta.step4_changed {
            let clear = !b;
            let prev_step4 = self.ev.node_step4.remove(&delta.replica).unwrap_or_default();
            for (slot, old_val) in prev_step4 {
                if delta.next_step4.get(&slot) != Some(&old_val) {
                    remove_step4_holder(&mut self.ev.step4_firsts, slot, old_val, clear);
                }
            }
            for (&slot, &val) in &delta.next_step4 {
                *self.ev.step4_firsts.entry(slot).or_default().entry(val).or_insert(0) |= b;
            }
            if !delta.next_step4.is_empty() {
                self.ev.node_step4.insert(delta.replica, delta.next_step4);
            }
        }
        for (slot, locked) in delta.new_fast_locked {
            self.ev.fast_locked.insert(slot, locked);
        }
        if let Some(tip) = delta.new_log_seen {
            self.node_log_seen.insert(delta.replica, tip);
        }
        if !changed_slots.is_empty() {
            let other_peers = peers();
            for slot in changed_slots {
                if let (Some(&lock), Some(&decided)) =
                    (self.ev.lock_step.get(&slot), self.ev.decided.get(&slot))
                {
                    for &(peer_id, peer) in &other_peers {
                        if peer_id != delta.replica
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

    /// Copy-on-write wrapper around [`Self::observe_replica`]: skips cloning `Arc<History>`
    /// when `target`'s state is already reflected in `self` and upholds G1/G3/G4/G5.
    ///
    /// # Errors
    ///
    /// Returns an invariant violation string if G1, G3, G4, or G5 is broken.
    pub fn observe_replica_cow<'a>(
        this: &mut Arc<Self>,
        epochs: &Epochs,
        replica: usize,
        target: &Replica,
        peers: impl FnOnce() -> Vec<(usize, &'a Replica)>,
    ) -> Result<(), String> {
        let Some(delta) = this.plan(epochs, replica, target)? else {
            return Ok(());
        };
        Arc::make_mut(this).apply_delta(delta, peers)
    }

    /// Incrementally folds one replica's state into the history without allocating an
    /// `Inspection` or scanning other replicas unless `decided`/`lock_step` newly updates.
    ///
    /// # Errors
    ///
    /// Returns an invariant violation string if G1, G3, G4, or G5 is broken.
    pub fn observe_replica<'a>(
        &mut self,
        epochs: &Epochs,
        replica: usize,
        target: &Replica,
        peers: impl FnOnce() -> Vec<(usize, &'a Replica)>,
    ) -> Result<(), String> {
        if let Some(delta) = self.plan(epochs, replica, target)? {
            return self.apply_delta(delta, peers);
        }
        let tip = target.commit_index();
        let prev_seen = self.node_log_seen.get(&replica).copied().unwrap_or(0);
        if tip > prev_seen {
            self.node_log_seen.insert(replica, tip);
        }
        Ok(())
    }

    /// Folds the live replicas' state into the history and checks G1, G3, G4 and G5.
    ///
    /// # Errors
    ///
    /// Returns an invariant violation string if G1, G3, G4, or G5 is broken.
    pub fn observe(&mut self, epochs: &Epochs, replicas: &[(usize, Inspection)]) -> Result<(), String> {
        for (i, ins) in replicas {
            if let Some(delta) = self.plan_observations(
                epochs,
                *i,
                |cb| {
                    for (s, v) in &ins.decided {
                        cb(Observation::Decided(*s, *v))?;
                    }
                    for (s, v, step) in &ins.decided_here {
                        cb(Observation::DecidedHere(*s, *v, *step))?;
                    }
                    Ok(())
                },
                None,
            )? {
                self.apply_delta(delta, Vec::new)?;
            }
        }
        for (i, ins) in replicas {
            if let Some(delta) = self.plan_observations(
                epochs,
                *i,
                |cb| {
                    for (slot, reg) in &ins.registers {
                        cb(Observation::Register(*slot, *reg))?;
                    }
                    Ok(())
                },
                None,
            )? {
                self.apply_delta(delta, Vec::new)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::{Hash, Hasher};

    fn hash_of<T: Hash>(v: &T) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        v.hash(&mut h);
        h.finish()
    }

    #[test]
    fn history_eq_and_hash_ignore_log_cache_and_track_evidence() {
        let mut a = History::default();
        let mut b = History::default();
        a.node_log_seen.insert(0, 42);
        assert_eq!(a, b);
        assert_eq!(hash_of(&a), hash_of(&b));

        b.ev.decided.insert(0, (1, 2, 3, 4));
        assert_ne!(a, b);
        assert_ne!(hash_of(&a), hash_of(&b));
    }
}
