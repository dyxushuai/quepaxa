//! Batch content custody, rule-R/P parking, waiter leases, and fetch scheduling (#172).
//!
//! Internally structured in lower-triangular order matching `docs/design/axiomatic-design.md`:
//! this module owns the timing-free safety and memory state (`Store`, retention leases,
//! parked rule-R requests, decided slots waiting on content, and fetch tracking), while the
//! child `fetch` module adds timed fetch scheduling (`FetchPhase`, staged forward expiry)
//! and the thin `Replica` glue.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;

mod fetch;
mod replica;
#[cfg(test)]
mod tests;

use self::fetch::{InFlightFetch, PendingForward};
use crate::batch::{self, DataId, Item, Piece, Ref};
use crate::content::{PinError, Store};
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::proposal::{Proposal, ValueKey};
use crate::types::{MAX_SLOT, NodeId, ProposalId, Slot};

/// Whether a woken forward enters `entries.pending` or `entries.relayed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum ForwardTarget {
    Pending,
    Relayed,
}

/// Outcome of preparing a batch chunk for proposal.
pub(super) enum Disseminated {
    Inline(Vec<Piece>),
    Remote { piece: Piece, id: DataId, bytes: Bytes, crc: u32 },
}

/// Result of pinning and collecting unwritten `Record::Data` payloads for a slot.
pub(super) struct PinOutcome {
    pub(super) missing: Vec<Ref>,
    pub(super) unwritten: Vec<(DataId, Bytes, u32)>,
}

/// Result of serving an inbound `Body::Fetch`.
pub(super) enum FetchServe {
    Rejected,
    Reply { data: Vec<(DataId, Bytes)>, compacted: Option<Slot> },
}

#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
struct Parked {
    req_incarnation: u64,
    step: u32,
    proposal: Proposal,
}

#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
struct MissingSlot {
    hint: Option<NodeId>,
    refs: Vec<Ref>,
}

/// Owns batch storage, waiter retention leases, rule-R/P parking, staged forwards, and
/// fetch scheduling for one [`Replica`](super::Replica).
#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub(super) struct Custody {
    store: Store,
    next_data: u64,
    /// Data batches originated by this replica, kept until every entry in them commits.
    own_data: BTreeMap<DataId, Vec<(NodeId, u64, ProposalId)>>,
    /// Rule-R parked record requests, at most one per `(slot, requester)` in the window.
    parked: BTreeMap<(Slot, NodeId), Parked>,
    /// Received forwards waiting briefly for out-of-order `Data` before entering `entries`.
    pending_forwards: Vec<PendingForward>,
    /// Outstanding fetches, at most one per `DataId`.
    fetches: BTreeMap<DataId, InFlightFetch>,
    /// Decided slots in `log` still missing at least one referenced batch.
    missing_log: BTreeMap<Slot, MissingSlot>,
    /// Active proposers blocked in `ProposerPhase::WaitingContent` and their working refs.
    waiting_proposers: BTreeMap<Slot, Vec<Ref>>,
}

impl Custody {
    pub(super) fn new(store: Store) -> Self {
        Self {
            store,
            next_data: 0,
            own_data: BTreeMap::new(),
            parked: BTreeMap::new(),
            pending_forwards: Vec::new(),
            fetches: BTreeMap::new(),
            missing_log: BTreeMap::new(),
            waiting_proposers: BTreeMap::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn get(&self, id: &DataId) -> Option<&Bytes> {
        self.store.get(id)
    }

    pub(super) fn get_checked(&self, r: Ref) -> Option<&Bytes> {
        self.store.get_checked(r)
    }

    pub(super) fn check_ref(&self, r: Ref) -> Result<(), PinError> {
        self.store.check(r)
    }

    pub(super) fn check_refs(&self, refs: &[Ref]) -> Result<Vec<Ref>, ()> {
        let mut missing = Vec::new();
        for &r in refs {
            match self.store.check(r) {
                Ok(()) => {}
                Err(PinError::Missing) => missing.push(r),
                Err(PinError::Mismatch) => return Err(()),
            }
        }
        Ok(missing)
    }

    pub(super) fn check_value_refs(&self, value: &Bytes) -> Result<Vec<Ref>, ()> {
        let refs = batch::refs(value);
        if refs.is_empty() { Ok(Vec::new()) } else { self.check_refs(&refs) }
    }

    pub(super) fn ref_all_committed(&self, dedup: &Dedup, r: Ref) -> bool {
        let Some(bytes) = self.store.get_checked(r) else {
            return false;
        };
        batch::all_content_keys(bytes, |o, inc, id| dedup.contains(o, inc, id))
    }

    #[inline]
    pub(super) fn has_unready_log(&self) -> bool {
        !self.missing_log.is_empty()
    }

    #[inline]
    pub(super) fn has_pending_work(&self) -> bool {
        self.has_unready_log()
            || !self.fetches.is_empty()
            || !self.pending_forwards.is_empty()
            || !self.parked.is_empty()
    }

    #[cfg(test)]
    pub(super) fn is_missing_slot(&self, slot: Slot) -> bool {
        self.missing_log.contains_key(&slot)
    }

    pub(super) fn decided_hint(&self, slot: Slot) -> Option<NodeId> {
        self.missing_log.get(&slot).and_then(|m| m.hint)
    }

    pub(super) fn slot_ready(&self, value: &Bytes) -> bool {
        batch::refs(value).into_iter().all(|r| self.store.check(r).is_ok() && self.store.is_written(&r.id))
    }

    pub(super) fn parked_value(&self, slot: Slot, key: ValueKey) -> Option<&Bytes> {
        self.parked
            .range((slot, NodeId(0))..=(slot, NodeId(u32::MAX)))
            .find(|(_, p)| p.proposal.key == key)
            .map(|(_, p)| &p.proposal.value)
    }

    pub(super) fn referenced(&self) -> impl Iterator<Item = (DataId, &Bytes)> {
        self.store.referenced()
    }

    pub(super) fn mark_checkpointed(&mut self) {
        self.store.mark_checkpointed();
    }

    #[cfg(test)]
    pub(super) fn held_ids(&self) -> impl Iterator<Item = DataId> + '_ {
        self.store.held_ids()
    }

    #[cfg(test)]
    pub(super) fn fetch_slot(&self, id: DataId) -> Option<Slot> {
        self.fetches.get(&id).map(|f| f.slot)
    }

    #[cfg(test)]
    pub(super) fn was_evicted(&self, id: DataId) -> bool {
        self.store.was_evicted(id)
    }

    #[cfg(test)]
    pub(super) fn insert_test_batch(&mut self, id: DataId, bytes: Bytes) -> bool {
        self.store.insert(id, bytes)
    }

    #[cfg(test)]
    pub(super) fn keep_test_batch(&mut self, id: DataId) -> bool {
        self.store.keep(id)
    }

    pub(super) fn disseminate(
        &mut self,
        me: NodeId,
        incarnation: u64,
        items: Vec<Item>,
        inline_limit: usize,
    ) -> Disseminated {
        let bytes = batch::encode(&items);
        if bytes.len() <= inline_limit {
            return Disseminated::Inline(items.into_iter().map(Piece::Entry).collect());
        }
        let seq = self.next_data;
        self.next_data += 1;
        let id = DataId { origin: me, incarnation, seq };
        let len = bytes.len() as u32;
        let crc = crc32c(&bytes);
        self.store.insert_kept_with_crc(id, bytes.clone(), crc);
        self.own_data.insert(id, items.iter().map(Item::key).collect());
        Disseminated::Remote { piece: Piece::Ref(Ref { id, len, crc }), id, bytes, crc }
    }

    pub(super) fn stage_entry_batch(&mut self, id: DataId, bytes: Bytes, crc: u32) {
        self.store.insert_kept_with_crc(id, bytes, crc);
    }

    pub(super) fn keep_entry_ref(&mut self, id: DataId) {
        self.store.keep(id);
    }

    pub(super) fn pin_and_take_unwritten(&mut self, refs: &[Ref], slot: Slot) -> Result<PinOutcome, ()> {
        if refs.is_empty() {
            return Ok(PinOutcome { missing: Vec::new(), unwritten: Vec::new() });
        }
        let missing = self.check_refs(refs)?;
        let mut unwritten = Vec::new();
        for &r in refs {
            if self.store.pin(r, slot).is_ok()
                && let Some(bytes) = self.store.take_unwritten(&r.id)
            {
                unwritten.push((r.id, bytes, r.crc));
            }
        }
        Ok(PinOutcome { missing, unwritten })
    }

    pub(super) fn pin_for_proposer(
        &mut self,
        slot: Slot,
        refs: &[Ref],
        entries_has: impl Fn(DataId) -> bool,
    ) -> Result<Vec<Ref>, ()> {
        if refs.is_empty() {
            self.drop_proposer(slot, entries_has);
            return Ok(Vec::new());
        }
        let Ok(missing) = self.check_refs(refs) else {
            self.drop_proposer(slot, entries_has);
            return Err(());
        };
        let old = self.waiting_proposers.remove(&slot).unwrap_or_default();
        if missing.is_empty() {
            for &r in refs {
                let _ = self.store.pin(r, slot);
            }
            for r in old.iter().chain(refs.iter()) {
                self.reconcile_kept(r.id, &entries_has);
            }
        } else {
            for &r in refs {
                self.store.keep(r.id);
            }
            for r in old {
                self.reconcile_kept(r.id, &entries_has);
            }
            self.waiting_proposers.insert(slot, refs.to_vec());
        }
        Ok(missing)
    }

    #[inline]
    pub(super) fn drop_proposer(&mut self, slot: Slot, entries_has: impl Fn(DataId) -> bool) {
        if let Some(old) = self.waiting_proposers.remove(&slot) {
            for r in old {
                self.reconcile_kept(r.id, &entries_has);
            }
        }
    }

    pub(super) fn note_missing_slot(&mut self, slot: Slot, hint: Option<NodeId>, refs: Vec<Ref>) {
        let entry = self.missing_log.entry(slot).or_insert(MissingSlot { hint, refs });
        if entry.hint.is_none() {
            entry.hint = hint;
        }
    }

    /// Evicts any local batch in `refs` whose length or CRC-32C disagrees with its reference,
    /// clears any stale fetch for it, and returns all currently missing refs.
    pub(super) fn evict_mismatched_refs(&mut self, refs: &[Ref]) -> Vec<Ref> {
        let mut missing = Vec::new();
        for &r in refs {
            match self.store.check(r) {
                Ok(()) => {}
                Err(PinError::Mismatch) => {
                    self.store.evict_mismatched(r.id);
                    self.fetches.remove(&r.id);
                    missing.push(r);
                }
                Err(PinError::Missing) => missing.push(r),
            }
        }
        missing
    }

    #[inline]
    pub(super) fn clear_parked_slot(&mut self, slot: Slot, entries_has: impl Fn(DataId) -> bool) {
        if self.parked.is_empty() {
            return;
        }
        let mut released = Vec::new();
        self.parked.retain(|(s, _), p| {
            if *s == slot {
                released.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                false
            } else {
                true
            }
        });
        for id in released {
            self.reconcile_kept(id, &entries_has);
        }
    }

    pub(super) fn prune_parked_below(&mut self, committed: u64, entries_has: impl Fn(DataId) -> bool) {
        if self.parked.is_empty() {
            return;
        }
        let mut released = Vec::new();
        self.parked.retain(|(s, _), p| {
            if s.0 >= committed {
                true
            } else {
                released.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                false
            }
        });
        for id in released {
            self.reconcile_kept(id, &entries_has);
        }
    }

    pub(super) fn release_entry_refs(
        &mut self,
        ids: impl IntoIterator<Item = DataId>,
        entries_has: impl Fn(DataId) -> bool,
    ) {
        for id in ids {
            self.reconcile_kept(id, &entries_has);
        }
    }

    #[inline]
    pub(super) fn release_committed_own(&mut self, dedup: &Dedup, entries_has: impl Fn(DataId) -> bool) {
        if self.own_data.is_empty() {
            return;
        }
        let mut released = Vec::new();
        self.own_data.retain(|&id, keys| {
            keys.retain(|&(o, inc, pid)| !dedup.contains(o, inc, pid));
            if keys.is_empty() {
                released.push(id);
                false
            } else {
                true
            }
        });
        for id in released {
            self.reconcile_kept(id, &entries_has);
        }
    }

    pub(super) fn raise_floor(
        &mut self,
        next: u64,
        keep_origin: impl FnMut(NodeId) -> bool,
        dedup: &Dedup,
        entries_has: impl Fn(DataId) -> bool,
    ) {
        let floor = Slot(next);
        let mut released = Vec::new();
        self.parked.retain(|(s, _), p| {
            if *s >= floor {
                true
            } else {
                released.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                false
            }
        });
        let kept_proposers = self.waiting_proposers.split_off(&floor);
        let dropped_proposers = core::mem::replace(&mut self.waiting_proposers, kept_proposers);
        for refs in dropped_proposers.into_values() {
            released.extend(refs.into_iter().map(|r| r.id));
        }
        self.missing_log = self.missing_log.split_off(&floor);
        if !self.fetches.is_empty() {
            let needed = self.needed_data_slots();
            self.fetches.retain(|id, f| {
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
            self.reconcile_kept(id, &entries_has);
        }
        self.store.raise_floor(next);
        self.store.prune_evicted(keep_origin);
        self.release_committed_own(dedup, &entries_has);
    }

    pub(super) fn fence(&mut self) {
        self.parked.clear();
        self.pending_forwards.clear();
        self.fetches.clear();
        self.missing_log.clear();
        self.waiting_proposers.clear();
        self.own_data.clear();
    }

    pub(super) fn serve_fetch(&self, slot: Slot, ids: Vec<DataId>, floor: u64) -> FetchServe {
        if slot.0 > MAX_SLOT || ids.is_empty() {
            return FetchServe::Rejected;
        }
        let mut data = Vec::new();
        let mut missing = false;
        for id in ids {
            if let Some(bytes) = self.store.get(&id).cloned() {
                data.push((id, bytes));
            } else {
                missing = true;
            }
        }
        let compacted = (missing && slot.0 < floor).then(|| Slot(floor - 1));
        FetchServe::Reply { data, compacted }
    }

    fn kept_internally(&self, id: DataId) -> bool {
        self.own_data.contains_key(&id)
            || self
                .pending_forwards
                .iter()
                .any(|pf| pf.pieces.iter().any(|p| matches!(p, Piece::Ref(r) if r.id == id)))
            || self.parked.values().any(|p| batch::refs(&p.proposal.value).iter().any(|r| r.id == id))
            || self.waiting_proposers.values().any(|refs| refs.iter().any(|r| r.id == id))
    }

    fn reconcile_kept(&mut self, id: DataId, entries_has: impl Fn(DataId) -> bool) {
        if !entries_has(id) && !self.kept_internally(id) {
            self.store.release(id);
        }
    }

    fn waiter_refs(&self) -> impl Iterator<Item = (DataId, Slot)> + '_ {
        let log_refs =
            self.missing_log.iter().flat_map(|(&slot, ms)| ms.refs.iter().map(move |r| (r.id, slot)));
        let parked_refs = self.parked.iter().flat_map(|(&(slot, _), p)| {
            batch::refs(&p.proposal.value).into_iter().map(move |r| (r.id, slot))
        });
        let fwd_refs = self.pending_forwards.iter().flat_map(|pf| {
            pf.pieces.iter().filter_map(|p| match *p {
                Piece::Ref(r) => Some((r.id, Slot(MAX_SLOT))),
                Piece::Entry(_) => None,
            })
        });
        let prop_refs =
            self.waiting_proposers.iter().flat_map(|(&slot, refs)| refs.iter().map(move |r| (r.id, slot)));
        log_refs.chain(parked_refs).chain(fwd_refs).chain(prop_refs)
    }

    pub(super) fn active_waiter_slot(&self, target: DataId) -> Option<Slot> {
        self.waiter_refs().filter(|&(id, _)| id == target).map(|(_, slot)| slot).min()
    }

    pub(super) fn needed_data_slots(&self) -> BTreeMap<DataId, Slot> {
        let mut needed: BTreeMap<DataId, Slot> = BTreeMap::new();
        for (id, slot) in self.waiter_refs() {
            needed.entry(id).and_modify(|s| *s = (*s).min(slot)).or_insert(slot);
        }
        needed
    }
}
