//! G6 content custody invariant over replicas' durable disks.
//!
//! - **G6a**: replaying each replica's simulated disk in order, every `Recorder` record's
//!   references (`ENTRY_REF` items of `first`, `agg`, `prev_agg`) have a matching `Data`
//!   record earlier on that disk.
//! - **G6b**: every decided slot has its referenced content in durable `Data` records, or
//!   is below that replica's durable floor (`Compacted`), at a majority of the slot's
//!   members ([`Epochs::members`]).

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use bytes::Bytes;
use quepaxa::inspect::{self, DataIdView, DiskCustody};

use crate::invariants::Epochs;

/// Per-execution G6 custody checker across all replicas' durable disks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Custody {
    disks: Vec<DiskCustody>,
    /// Per-disk contiguous decided prefix already synced into `decided_refs`.
    disk_synced: Vec<u64>,
    /// Referenced data ids of every decided slot known to have at least one reference.
    decided_refs: BTreeMap<u64, Vec<DataIdView>>,
    /// Slots newly added to `decided_refs` awaiting incremental G6b verification.
    pending_slots: Vec<u64>,
    /// Contiguous prefix of `History::decided` already scanned for reference extraction.
    decided_seen: u64,
    /// Number of decided slots already scanned from `History::decided`.
    known_decided: usize,
    /// Number of applied epochs already accounted for.
    known_epochs: usize,
    /// Set on `on_replace` (disk replacement may drop data records, requiring full G6b re-scan).
    recheck_all: bool,
    /// Whether any disk changed since the last G6b check.
    dirty: bool,
}

impl Custody {
    /// Fresh custody state for `nodes` empty disks.
    #[must_use]
    pub fn new(nodes: usize) -> Self {
        Self { disks: vec![DiskCustody::default(); nodes], disk_synced: vec![0; nodes], ..Self::default() }
    }

    /// Checks newly appended records on `node`'s disk against G6a.
    ///
    /// # Errors
    ///
    /// Returns an error if G6a content custody is violated on `node`.
    pub fn on_append(&mut self, node: usize, added: &[Bytes]) -> Result<(), String> {
        if added.is_empty() {
            return Ok(());
        }
        self.disks[node].apply(added).map_err(|e| format!("G6a content custody: n{node} {e}"))?;
        self.sync_disk_decided(node);
        self.dirty = true;
        Ok(())
    }

    /// Replays `node`'s full disk after a `replace: true` checkpoint, checking G6a.
    ///
    /// # Errors
    ///
    /// Returns an error if G6a content custody is violated on `node`.
    pub fn on_replace(&mut self, node: usize, records: &[Bytes]) -> Result<(), String> {
        self.disks[node] =
            inspect::custody(records).map_err(|e| format!("G6a content custody: n{node} {e}"))?;
        self.disk_synced[node] = 0;
        self.sync_disk_decided(node);
        self.recheck_all = true;
        self.dirty = true;
        Ok(())
    }

    fn sync_disk_decided(&mut self, node: usize) {
        let mut seen = self.disk_synced[node];
        let floor = self.disks[node].floor;
        if floor > seen {
            seen = floor;
        }
        for (&slot, refs) in self.disks[node].decided.range(seen..) {
            if !refs.is_empty() && !self.decided_refs.contains_key(&slot) {
                self.decided_refs.insert(slot, refs.clone());
                self.pending_slots.push(slot);
            }
            if slot == seen {
                seen += 1;
            }
        }
        self.disk_synced[node] = seen;
    }

    /// Whether `check_decided` has work to do.
    #[must_use]
    pub fn needs_check(&self, epochs: &Epochs, decided: &BTreeMap<u64, (u32, u64, u64, u64)>) -> bool {
        self.dirty || decided.len() != self.known_decided || epochs.applied.len() != self.known_epochs
    }

    fn verify_slot(&self, epochs: &Epochs, slot: u64, refs: &[DataIdView]) -> Result<(), String> {
        let members = epochs.members(slot);
        let mut covered_mask = 0u64;
        for &m in members {
            if self.disks.get(m).is_some_and(|d| d.floor > slot || refs.iter().all(|id| d.data.contains(id)))
                && m < 64
            {
                covered_mask |= 1u64 << m;
            }
        }
        if !epochs.majority_mask(slot, covered_mask) {
            let covered: Vec<usize> = (0..64).filter(|i| (covered_mask & (1u64 << i)) != 0).collect();
            return Err(format!(
                "G6b content custody: slot {slot} refs {refs:?} covered durably only at {covered:?} of members {members:?}"
            ));
        }
        Ok(())
    }

    /// Checks G6b for every decided slot across all replicas' durable disks.
    ///
    /// # Errors
    ///
    /// Returns an error if G6b content custody is violated at any decided slot.
    pub fn check_decided(
        &mut self,
        epochs: &Epochs,
        decided: &BTreeMap<u64, (u32, u64, u64, u64)>,
    ) -> Result<(), String> {
        if !self.dirty && decided.len() == self.known_decided && epochs.applied.len() == self.known_epochs {
            return Ok(());
        }
        if decided.len() != self.known_decided {
            let mut seen = self.decided_seen;
            for (&slot, val) in decided.range(seen..) {
                if !self.decided_refs.contains_key(&slot)
                    && let Some(refs) = self.disks.iter().find_map(|d| d.value_refs.get(val))
                    && !refs.is_empty()
                {
                    self.decided_refs.insert(slot, refs.clone());
                    self.pending_slots.push(slot);
                }
                if slot == seen {
                    seen += 1;
                }
            }
            self.decided_seen = seen;
        }
        if self.recheck_all || epochs.applied.len() != self.known_epochs {
            for (&slot, refs) in &self.decided_refs {
                self.verify_slot(epochs, slot, refs)?;
            }
            self.pending_slots.clear();
            self.recheck_all = false;
        } else if !self.pending_slots.is_empty() {
            let slots = core::mem::take(&mut self.pending_slots);
            for slot in slots {
                if let Some(refs) = self.decided_refs.get(&slot) {
                    self.verify_slot(epochs, slot, refs)?;
                }
            }
        }
        self.dirty = false;
        self.known_decided = decided.len();
        self.known_epochs = epochs.applied.len();
        Ok(())
    }
}

/// Replays every replica's disk from scratch and checks both G6a and G6b.
///
/// # Errors
///
/// Returns an error if G6a or G6b custody is violated on any disk.
pub fn check_disks(
    epochs: &Epochs,
    disks: &[&[Bytes]],
    decided: &BTreeMap<u64, (u32, u64, u64, u64)>,
) -> Result<(), String> {
    let mut c = Custody::new(disks.len());
    for (i, disk) in disks.iter().enumerate() {
        c.on_replace(i, disk)?;
    }
    c.check_decided(epochs, decided)
}
