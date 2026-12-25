//! Timed fetch scheduling, staged forward expiration, and data wakeup dispatch for [`Custody`].

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;

use super::{Custody, ForwardTarget, Parked};
use crate::batch::{self, DataId, Piece, Ref};
use crate::content::PinError;
use crate::crc::crc32c;
use crate::dedup::Dedup;
use crate::proposal::Proposal;
use crate::types::{NodeId, Slot, Timestamp};

#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub(super) struct PendingForward {
    pub(super) from: NodeId,
    pub(super) seq: u64,
    #[cfg_attr(
        not(quepaxa_model),
        expect(dead_code, reason = "retained for stage_forward callers; deliver_data re-evaluates target")
    )]
    pub(super) target: ForwardTarget,
    pub(super) pieces: Vec<Piece>,
    pub(super) expires_at: Timestamp,
}

fn pieces_bytes(pieces: &[Piece]) -> usize {
    pieces.iter().map(batch::piece_weight).fold(0usize, usize::saturating_add)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum FetchPhase {
    Grace { send_at: Timestamp },
    Sent { attempt: u32, retry_at: Timestamp },
}

#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub(super) struct InFlightFetch {
    pub(super) slot: Slot,
    pub(super) len: u32,
    pub(super) crc: u32,
    pub(super) first: NodeId,
    pub(super) phase: FetchPhase,
}

#[derive(Clone, Copy)]
pub(in crate::replica) struct FetchTiming {
    pub(in crate::replica) now: Timestamp,
    pub(in crate::replica) interval: u64,
    pub(in crate::replica) hedge_max: u64,
}

pub(in crate::replica) struct ReadyForward {
    pub(in crate::replica) from: NodeId,
    pub(in crate::replica) seq: u64,
    pub(in crate::replica) live_pieces: Vec<Piece>,
    pub(in crate::replica) live_refs: Vec<DataId>,
}

pub(in crate::replica) struct DataWakeups {
    pub(in crate::replica) rejected: u64,
    pub(in crate::replica) ready_forwards: Vec<ReadyForward>,
    pub(in crate::replica) unwritten_data: Vec<(DataId, Bytes, u32)>,
    pub(in crate::replica) log_woken: bool,
    pub(in crate::replica) ready_parked: Vec<(Slot, NodeId, u64, u32, Proposal)>,
    pub(in crate::replica) ready_proposers: Vec<Slot>,
    pub(in crate::replica) release_candidates: Vec<DataId>,
}

pub(in crate::replica) struct RetryOutcome {
    pub(in crate::replica) initial: Vec<(Slot, NodeId, Vec<DataId>)>,
    pub(in crate::replica) retries: Vec<(Slot, NodeId, Vec<DataId>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ForwardStage {
    New,
    Refreshed,
    Dropped,
}

impl Custody {
    pub(super) fn fetch_refs_after(
        &mut self,
        slot: Slot,
        first: NodeId,
        missing: &[Ref],
        grace: u64,
        timing: FetchTiming,
        ring_for: impl Fn(Slot, NodeId, NodeId) -> Vec<NodeId>,
    ) -> Vec<(Slot, NodeId, Vec<DataId>)> {
        let mut by_target: BTreeMap<(Slot, NodeId), Vec<DataId>> = BTreeMap::new();
        for &r in missing {
            let delay = if self.store.was_evicted(r.id) { 0 } else { grace };
            if self.fetches.contains_key(&r.id) {
                let active = self.active_waiter_slot(r.id).map_or(slot, |s| s.min(slot));
                let upgrade = self.fetches.get_mut(&r.id).and_then(|f| {
                    f.slot = active;
                    (delay == 0 && matches!(f.phase, FetchPhase::Grace { .. })).then_some((f.slot, f.first))
                });
                if let Some((s, f)) = upgrade {
                    let ring = ring_for(s, r.id.origin, f);
                    if let Some(&target) = ring.first()
                        && let Some(in_flight) = self.fetches.get_mut(&r.id)
                    {
                        in_flight.phase =
                            FetchPhase::Sent { attempt: 0, retry_at: timing.now.after(timing.interval) };
                        by_target.entry((s, target)).or_default().push(r.id);
                    }
                }
                continue;
            }
            let ring = ring_for(slot, r.id.origin, first);
            let Some(&target) = ring.first() else { continue };
            let phase = if delay == 0 {
                by_target.entry((slot, target)).or_default().push(r.id);
                FetchPhase::Sent { attempt: 0, retry_at: timing.now.after(timing.interval) }
            } else {
                FetchPhase::Grace { send_at: timing.now.after(delay) }
            };
            self.fetches.insert(r.id, InFlightFetch { slot, len: r.len, crc: r.crc, first, phase });
        }
        by_target.into_iter().map(|((s, target), ids)| (s, target, ids)).collect()
    }

    #[cfg(test)]
    pub(super) fn park_request(
        &mut self,
        slot: Slot,
        from: NodeId,
        req_incarnation: u64,
        step: u32,
        proposal: Proposal,
        entries_has: impl Fn(DataId) -> bool,
    ) -> bool {
        self.park_request_capped(slot, from, req_incarnation, step, proposal, usize::MAX, entries_has)
    }

    #[expect(clippy::too_many_arguments, reason = "bounded rule-R request parking helper")]
    pub(super) fn park_request_capped(
        &mut self,
        slot: Slot,
        from: NodeId,
        req_incarnation: u64,
        step: u32,
        proposal: Proposal,
        max_parked: usize,
        entries_has: impl Fn(DataId) -> bool,
    ) -> bool {
        if !self.parked.contains_key(&(slot, from)) && self.parked.len() >= max_parked {
            return false;
        }
        if self
            .parked
            .get(&(slot, from))
            .is_some_and(|old| (req_incarnation, step) < (old.req_incarnation, old.step))
        {
            return false;
        }
        for r in batch::refs(&proposal.value) {
            self.store.keep(r.id);
        }
        if let Some(old) = self.parked.insert((slot, from), Parked { req_incarnation, step, proposal }) {
            for r in batch::refs(&old.proposal.value) {
                self.reconcile_kept(r.id, &entries_has);
            }
        }
        true
    }

    #[cfg(test)]
    pub(super) fn stage_forward(
        &mut self,
        from: NodeId,
        seq: u64,
        target: ForwardTarget,
        pieces: Vec<Piece>,
        cap: usize,
        timing: FetchTiming,
    ) -> ForwardStage {
        self.stage_forward_capped(from, seq, target, pieces, cap, usize::MAX, timing)
    }

    #[expect(clippy::too_many_arguments, reason = "bounded staged-forward helper")]
    pub(super) fn stage_forward_capped(
        &mut self,
        from: NodeId,
        seq: u64,
        target: ForwardTarget,
        pieces: Vec<Piece>,
        cap: usize,
        bcap: usize,
        timing: FetchTiming,
    ) -> ForwardStage {
        let ttl =
            timing.interval.saturating_mul(4).min(timing.hedge_max.max(timing.interval.saturating_mul(2)));
        let expires_at = timing.now.after(ttl);
        if let Some(existing) = self.pending_forwards.iter_mut().find(|pf| pf.from == from && pf.seq == seq) {
            existing.expires_at = expires_at;
            return ForwardStage::Refreshed;
        }
        let pf_bytes = pieces_bytes(&pieces);
        if self.pending_forwards.len() >= cap || self.pending_forwards_bytes.saturating_add(pf_bytes) > bcap {
            return ForwardStage::Dropped;
        }
        for p in &pieces {
            if let Piece::Ref(r) = *p {
                self.store.keep(r.id);
            }
        }
        self.pending_forwards_bytes = self.pending_forwards_bytes.saturating_add(pf_bytes);
        self.pending_forwards.push(PendingForward { from, seq, target, pieces, expires_at });
        ForwardStage::New
    }

    pub(super) fn on_data(
        &mut self,
        id: DataId,
        bytes: Bytes,
        precomputed_crc: Option<u32>,
        dedup: &Dedup,
    ) -> Result<DataWakeups, ()> {
        if id.seq == u64::MAX || bytes.is_empty() {
            return Err(());
        }
        let crc = precomputed_crc.unwrap_or_else(|| crc32c(&bytes));
        debug_assert_eq!(crc, crc32c(&bytes));
        if let Some(f) = self.fetches.get(&id)
            && (bytes.len() != f.len as usize || crc != f.crc)
        {
            return Err(());
        }
        self.store.insert_kept_with_crc(id, bytes, crc);
        self.fetches.remove(&id);

        let mut release_candidates = alloc::vec![id];
        let (rejected, ready_forwards) = self.take_ready_forwards(dedup, &mut release_candidates);

        let mut unwritten_data = Vec::new();
        let mut log_woken = false;
        if !self.missing_log.is_empty() {
            let slots: Vec<Slot> = self
                .missing_log
                .iter()
                .filter(|(_, ms)| ms.refs.iter().any(|r| r.id == id))
                .map(|(s, _)| *s)
                .collect();
            if !slots.is_empty() {
                log_woken = true;
                for slot in slots {
                    let Some(refs) = self.missing_log.get(&slot).map(|ms| ms.refs.clone()) else {
                        continue;
                    };
                    match self.pin_and_take_unwritten(&refs, slot) {
                        Ok(out) => {
                            unwritten_data.extend(out.unwritten);
                            if out.missing.is_empty() {
                                self.missing_log.remove(&slot);
                            }
                        }
                        Err(()) => {
                            self.evict_mismatched_refs(&refs);
                        }
                    }
                }
            }
        }

        let mut ready_parked = Vec::new();
        if !self.parked.is_empty() {
            let ready: Vec<(Slot, NodeId)> = self
                .parked
                .iter()
                .filter(|(_, p)| {
                    batch::refs(&p.proposal.value).iter().any(|r| r.id == id)
                        && self.check_value_refs(&p.proposal.value).map_or(true, |m| m.is_empty())
                })
                .map(|(k, _)| *k)
                .collect();
            for key in ready {
                if let Some(p) = self.parked.remove(&key) {
                    release_candidates.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                    ready_parked.push((key.0, key.1, p.req_incarnation, p.step, p.proposal));
                }
            }
        }

        let ready_proposers: Vec<Slot> = self
            .waiting_proposers
            .iter()
            .filter(|(_, refs)| {
                refs.iter().any(|r| r.id == id) && self.check_refs(refs).map_or(true, |m| m.is_empty())
            })
            .map(|(s, _)| *s)
            .collect();

        Ok(DataWakeups {
            rejected,
            ready_forwards,
            unwritten_data,
            log_woken,
            ready_parked,
            ready_proposers,
            release_candidates,
        })
    }

    fn take_ready_forwards(&mut self, dedup: &Dedup, released: &mut Vec<DataId>) -> (u64, Vec<ReadyForward>) {
        if self.pending_forwards.is_empty() {
            return (0, Vec::new());
        }
        let staged = core::mem::take(&mut self.pending_forwards);
        self.pending_forwards_bytes = 0;
        let mut keep_staged = Vec::new();
        let mut ready = Vec::new();
        let mut rejected = 0u64;
        for pf in staged {
            let mut missing = false;
            let mut mismatch = false;
            for p in &pf.pieces {
                if let Piece::Ref(r) = *p {
                    match self.check_ref(r) {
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
                rejected += 1;
                released.extend(refs);
                continue;
            }
            if missing {
                self.pending_forwards_bytes =
                    self.pending_forwards_bytes.saturating_add(pieces_bytes(&pf.pieces));
                keep_staged.push(pf);
                continue;
            }
            let mut live_pieces = Vec::with_capacity(pf.pieces.len());
            let mut live_refs = Vec::new();
            for p in pf.pieces {
                match p {
                    Piece::Entry(ref i) => {
                        let (o, inc, pid) = i.key();
                        if !dedup.contains(o, inc, pid) {
                            live_pieces.push(p);
                        }
                    }
                    Piece::Ref(r) => {
                        if self.ref_all_committed(dedup, r) {
                            released.push(r.id);
                        } else {
                            live_refs.push(r.id);
                            live_pieces.push(Piece::Ref(r));
                        }
                    }
                }
            }
            released.extend(live_refs.iter().copied());
            ready.push(ReadyForward { from: pf.from, seq: pf.seq, live_pieces, live_refs });
        }
        self.pending_forwards = keep_staged;
        (rejected, ready)
    }

    pub(super) fn reconcile_refs(
        &mut self,
        ids: impl IntoIterator<Item = DataId>,
        entries_has: impl Fn(DataId) -> bool,
    ) {
        for id in ids {
            self.reconcile_kept(id, &entries_has);
        }
    }

    pub(super) fn retry_fetches(
        &mut self,
        floor: u64,
        timing: FetchTiming,
        ring_for: impl Fn(Slot, NodeId, NodeId) -> Vec<NodeId>,
        entries_has: impl Fn(DataId) -> bool,
    ) -> RetryOutcome {
        let now = timing.now;
        let mut dropped_refs = Vec::new();
        let mut bytes_removed = 0usize;
        self.pending_forwards.retain(|pf| {
            if pf.expires_at > now {
                true
            } else {
                bytes_removed = bytes_removed.saturating_add(pieces_bytes(&pf.pieces));
                for p in &pf.pieces {
                    if let Piece::Ref(r) = *p {
                        dropped_refs.push(r.id);
                    }
                }
                false
            }
        });
        self.pending_forwards_bytes = self.pending_forwards_bytes.saturating_sub(bytes_removed);
        self.reconcile_refs(dropped_refs, entries_has);
        if self.fetches.is_empty() {
            return RetryOutcome { initial: Vec::new(), retries: Vec::new() };
        }
        let needed = self.needed_data_slots();
        self.fetches.retain(|id, f| {
            if let Some(&slot) = needed.get(id)
                && slot.0 >= floor
                && self.store.get(id).is_none()
            {
                f.slot = slot;
                true
            } else {
                false
            }
        });
        let due: Vec<(DataId, Slot, NodeId, FetchPhase)> = self
            .fetches
            .iter()
            .filter(|(_, f)| match f.phase {
                FetchPhase::Grace { send_at } => send_at <= now,
                FetchPhase::Sent { retry_at, .. } => retry_at <= now,
            })
            .map(|(id, f)| (*id, f.slot, f.first, f.phase))
            .collect();
        let mut initial_by_target: BTreeMap<(Slot, NodeId), Vec<DataId>> = BTreeMap::new();
        let mut retry_by_target: BTreeMap<(Slot, NodeId), Vec<DataId>> = BTreeMap::new();
        for (id, slot, first, phase) in due {
            let ring = ring_for(slot, id.origin, first);
            if ring.is_empty() {
                self.fetches.remove(&id);
                continue;
            }
            let (is_retry, attempt, backoff) = match phase {
                FetchPhase::Grace { .. } => (false, 0, timing.interval),
                FetchPhase::Sent { attempt: prev, .. } => {
                    let next = prev.wrapping_add(1);
                    let wait = timing
                        .interval
                        .saturating_mul(1u64 << next.min(3))
                        .min(timing.hedge_max.max(timing.interval));
                    (true, next, wait)
                }
            };
            let target = ring[attempt as usize % ring.len()];
            if let Some(f) = self.fetches.get_mut(&id) {
                f.phase = FetchPhase::Sent { attempt, retry_at: now.after(backoff) };
            }
            let bucket = if is_retry { &mut retry_by_target } else { &mut initial_by_target };
            bucket.entry((slot, target)).or_default().push(id);
        }
        RetryOutcome {
            initial: initial_by_target.into_iter().map(|((s, target), ids)| (s, target, ids)).collect(),
            retries: retry_by_target.into_iter().map(|((s, target), ids)| (s, target, ids)).collect(),
        }
    }

    pub(super) fn earliest_deadline(&self) -> Option<Timestamp> {
        if self.fetches.is_empty() && self.pending_forwards.is_empty() {
            return None;
        }
        let fetches = self.fetches.values().map(|f| match f.phase {
            FetchPhase::Grace { send_at } => send_at,
            FetchPhase::Sent { retry_at, .. } => retry_at,
        });
        let staged = self.pending_forwards.iter().map(|pf| pf.expires_at);
        fetches.chain(staged).min()
    }
}
