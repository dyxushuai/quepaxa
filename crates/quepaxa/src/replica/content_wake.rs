//! Waking parked content waiters, compaction floor advances, and fencing for [`Replica`].

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;

use super::Replica;
use crate::batch::{self, DataId, Piece};
use crate::content::PinError;
use crate::types::{NodeId, Slot};

impl Replica {
    pub(in crate::replica) fn wake_pending_forwards(&mut self) {
        if self.fetching.pending_forwards.is_empty() {
            return;
        }
        let staged = core::mem::take(&mut self.fetching.pending_forwards);
        let mut keep_staged = Vec::new();
        let mut released = Vec::new();
        let cap =
            self.cfg.max_outstanding_proposals as usize * self.schedule.members(Slot(self.committed)).len();
        for pf in staged {
            let mut missing = false;
            let mut mismatch = false;
            for p in &pf.pieces {
                if let Piece::Ref(r) = *p {
                    match self.content.check(r) {
                        Ok(()) => {}
                        Err(PinError::Missing) => missing = true,
                        Err(PinError::Mismatch) => mismatch = true,
                    }
                }
            }
            let refs: Vec<DataId> = pf
                .pieces
                .iter()
                .filter_map(|p| match *p {
                    Piece::Ref(r) => Some(r.id),
                    Piece::Entry(_) => None,
                })
                .collect();
            if mismatch {
                self.metrics.messages_rejected += 1;
                released.extend(refs);
                continue;
            }
            if missing {
                keep_staged.push(pf);
                continue;
            }
            let mut live_pieces = Vec::with_capacity(pf.pieces.len());
            let mut live_refs = Vec::new();
            for p in pf.pieces {
                match p {
                    Piece::Entry(ref i) => {
                        let (o, inc, id) = i.key();
                        if !self.dedup.contains(o, inc, id) {
                            live_pieces.push(p);
                        }
                    }
                    Piece::Ref(r) => {
                        if Self::ref_all_committed(&self.content, &self.dedup, r) {
                            released.push(r.id);
                        } else {
                            live_refs.push(r.id);
                            live_pieces.push(Piece::Ref(r));
                        }
                    }
                }
            }
            if self.entries.received(live_pieces, pf.to_pending, cap, self.now) {
                for id in live_refs {
                    self.content.keep(id);
                }
                self.watch.fwd.took(pf.from, pf.seq);
                self.ack_forward(pf.from);
            } else {
                released.extend(live_refs);
            }
        }
        self.fetching.pending_forwards = keep_staged;
        for id in released {
            self.maybe_release_content(id);
        }
    }

    pub(in crate::replica) fn wake_missing_log(&mut self, id: DataId) {
        if self.fetching.missing_log.is_empty() {
            return;
        }
        let slots: Vec<Slot> = self
            .fetching
            .missing_log
            .keys()
            .copied()
            .filter(|s| {
                self.log.get(s).is_some_and(|d| batch::refs(&d.proposal.value).iter().any(|r| r.id == id))
            })
            .collect();
        if slots.is_empty() {
            return;
        }
        for slot in slots {
            let Some(value) = self.log.get(&slot).map(|d| d.proposal.value.clone()) else {
                self.fetching.missing_log.remove(&slot);
                continue;
            };
            match self.pin_and_write_refs(&value, slot) {
                Ok(missing) if !missing.is_empty() => {}
                Ok(_) => {
                    self.fetching.missing_log.remove(&slot);
                }
                Err(()) => {
                    self.fetching.missing_log.remove(&slot);
                    self.fetching.mismatched_log.insert(slot);
                }
            }
        }
        let before = self.held;
        self.advance_held();
        // If unblocking missing data advanced the held prefix, advertise the new tip so a peer
        // that earlier saw a stale commit_index learns the newly held slots in a quiet cluster.
        if self.held > before
            && let Some(d) = self.log.get(&Slot(self.held - 1))
        {
            let (priority, key) = (d.proposal.priority, d.proposal.key);
            self.broadcast_decided(Slot(self.held - 1), priority, key);
        }
        self.emit_commits();
    }

    pub(in crate::replica) fn wake_parked(&mut self, id: DataId) {
        if self.fetching.parked.is_empty() {
            return;
        }
        let ready: Vec<(Slot, NodeId)> = self
            .fetching
            .parked
            .iter()
            .filter(|(_, p)| {
                let refs = batch::refs(&p.proposal.value);
                refs.iter().any(|r| r.id == id)
                    && self.check_refs(&p.proposal.value).map_or(true, |m| m.is_empty())
            })
            .map(|(k, _)| *k)
            .collect();
        for key in ready {
            if let Some(p) = self.fetching.parked.remove(&key) {
                let (slot, from) = key;
                let refs = batch::refs(&p.proposal.value);
                self.on_request(from, slot, p.step, p.proposal);
                for r in refs {
                    self.maybe_release_content(r.id);
                }
            }
        }
    }

    pub(in crate::replica) fn wake_proposers(&mut self, id: DataId) {
        let ready: Vec<Slot> = self
            .proposers
            .iter()
            .filter(|(_, a)| {
                a.waiting_content && {
                    let val = &a.prop.working().value;
                    batch::refs(val).iter().any(|r| r.id == id)
                        && self.check_refs(val).map_or(true, |m| m.is_empty())
                }
            })
            .map(|(s, _)| *s)
            .collect();
        for slot in ready {
            let refs =
                self.proposers.get(&slot).map(|a| batch::refs(&a.prop.working().value)).unwrap_or_default();
            self.send_requests(slot, false);
            for r in refs {
                self.maybe_release_content(r.id);
            }
        }
    }

    pub(in crate::replica) fn active_waiter_slot(&self, target: DataId) -> Option<Slot> {
        let mut min_slot: Option<Slot> = None;
        let mut bump = |s: Slot| {
            min_slot = Some(min_slot.map_or(s, |cur| cur.min(s)));
        };
        for &slot in self.fetching.missing_log.keys() {
            if let Some(d) = self.log.get(&slot)
                && batch::refs(&d.proposal.value).iter().any(|r| r.id == target)
            {
                bump(slot);
            }
        }
        for (&(slot, _), p) in &self.fetching.parked {
            if batch::refs(&p.proposal.value).iter().any(|r| r.id == target) {
                bump(slot);
            }
        }
        let tip = Slot(self.committed.max(self.floor));
        for pf in &self.fetching.pending_forwards {
            if pf.pieces.iter().any(|p| matches!(p, Piece::Ref(r) if r.id == target)) {
                bump(tip);
            }
        }
        for (&slot, a) in &self.proposers {
            if a.waiting_content && batch::refs(&a.prop.working().value).iter().any(|r| r.id == target) {
                bump(slot);
            }
        }
        min_slot
    }

    pub(in crate::replica) fn needed_data_slots(&self) -> BTreeMap<DataId, Slot> {
        let mut needed: BTreeMap<DataId, Slot> = BTreeMap::new();
        let mut bump = |id: DataId, slot: Slot| {
            needed.entry(id).and_modify(|s| *s = (*s).min(slot)).or_insert(slot);
        };
        for &slot in self.fetching.missing_log.keys() {
            if let Some(d) = self.log.get(&slot) {
                for r in batch::refs(&d.proposal.value) {
                    bump(r.id, slot);
                }
            }
        }
        for (&(slot, _), p) in &self.fetching.parked {
            for r in batch::refs(&p.proposal.value) {
                bump(r.id, slot);
            }
        }
        let tip = Slot(self.committed.max(self.floor));
        for pf in &self.fetching.pending_forwards {
            for p in &pf.pieces {
                if let Piece::Ref(r) = *p {
                    bump(r.id, tip);
                }
            }
        }
        for (&slot, a) in &self.proposers {
            if a.waiting_content {
                for r in batch::refs(&a.prop.working().value) {
                    bump(r.id, slot);
                }
            }
        }
        needed
    }

    pub(in crate::replica) fn release_committed_own_data(&mut self) {
        if self.fetching.own_data.is_empty() {
            return;
        }
        let done: Vec<DataId> = self
            .fetching
            .own_data
            .iter()
            .filter(|(_, keys)| keys.iter().all(|&(o, inc, id)| self.dedup.contains(o, inc, id)))
            .map(|(id, _)| *id)
            .collect();
        for id in done {
            self.fetching.own_data.remove(&id);
            self.maybe_release_content(id);
        }
    }

    pub(super) fn still_kept(&self, id: DataId) -> bool {
        self.fetching.own_data.contains_key(&id)
            || self.entries.contains_ref(id)
            || self
                .fetching
                .pending_forwards
                .iter()
                .any(|pf| pf.pieces.iter().any(|p| matches!(p, Piece::Ref(r) if r.id == id)))
            || self
                .fetching
                .parked
                .values()
                .any(|p| batch::refs(&p.proposal.value).iter().any(|r| r.id == id))
            || self
                .proposers
                .values()
                .any(|a| a.waiting_content && batch::refs(&a.prop.working().value).iter().any(|r| r.id == id))
    }

    pub(in crate::replica) fn maybe_release_content(&mut self, id: DataId) {
        if !self.still_kept(id) {
            self.content.release(id);
        }
    }

    pub(in crate::replica) fn release_value_refs(&mut self, value: &Bytes) {
        for r in batch::refs(value) {
            self.maybe_release_content(r.id);
        }
    }

    #[cfg(test)]
    pub(in crate::replica) fn fetch_slot(&self, id: DataId) -> Option<Slot> {
        self.fetching.fetches.get(&id).map(|f| f.slot)
    }

    /// Cleans up content tracking when compaction raises the floor.
    pub(in crate::replica) fn raise_floor_content(&mut self, next: u64) {
        let floor = Slot(next);
        let mut released = Vec::new();
        self.fetching.parked.retain(|(s, _), p| {
            if *s >= floor {
                true
            } else {
                released.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                false
            }
        });
        self.fetching.missing_log = self.fetching.missing_log.split_off(&floor);
        self.fetching.mismatched_log = self.fetching.mismatched_log.split_off(&floor);
        if !self.fetching.fetches.is_empty() {
            let needed = self.needed_data_slots();
            self.fetching.fetches.retain(|id, f| {
                if let Some(&slot) = needed.get(id)
                    && slot >= floor
                {
                    f.slot = slot;
                    true
                } else {
                    false
                }
            });
        }
        for id in released {
            self.maybe_release_content(id);
        }
        self.content.raise_floor(next);
        self.content.prune_evicted(|origin| self.schedule.knows(origin));
        self.release_committed_own_data();
    }

    /// Drops transient fetch and parking state on storage fencing.
    pub(in crate::replica) fn fence_content(&mut self) {
        self.fetching.parked.clear();
        self.fetching.pending_forwards.clear();
        self.fetching.fetches.clear();
        self.fetching.missing_log.clear();
        self.fetching.mismatched_log.clear();
        self.fetching.own_data.clear();
    }
}
