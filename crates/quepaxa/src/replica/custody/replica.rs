//! Thin [`Replica`] glue delegating batch custody and fetch scheduling to [`Custody`].

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use bytes::Bytes;

use super::fetch::{FetchTiming, ForwardStage};
use super::{Custody, Disseminated, FetchServe, ForwardTarget};
use crate::batch::{self, DataId, Item, Piece, Ref};
use crate::codec::Body;
use crate::content::PinError;
use crate::crc::crc32c;
use crate::durable::Record;
use crate::proposal::Proposal;
use crate::replica::Replica;
use crate::schedule::Schedule;
use crate::types::{MAX_SLOT, NodeId, Slot, Timestamp};

impl Custody {
    pub(in crate::replica) fn evict_mismatched_if_unpinned(&mut self, id: DataId) -> bool {
        if self.store.evict_mismatched(id) {
            self.fetches.remove(&id);
            true
        } else {
            false
        }
    }

    pub(in crate::replica) fn try_evict_mismatched_refs(&mut self, refs: &[Ref]) -> Result<Vec<Ref>, ()> {
        let mut missing = Vec::new();
        let mut to_evict = Vec::new();
        for &r in refs {
            match self.store.check(r) {
                Ok(()) => {}
                Err(PinError::Mismatch) => {
                    if self.store.is_pinned(&r.id) {
                        return Err(());
                    }
                    to_evict.push(r.id);
                    missing.push(r);
                }
                Err(PinError::Missing) => missing.push(r),
            }
        }
        for id in to_evict {
            self.store.evict_mismatched(id);
            self.fetches.remove(&id);
        }
        Ok(missing)
    }

    /// Evicts any unpinned local batch in `refs` whose length or CRC-32C disagrees with its
    /// reference, clears any stale fetch for it, and returns all missing/evicted refs.
    pub(in crate::replica) fn evict_mismatched_refs(&mut self, refs: &[Ref]) -> Vec<Ref> {
        let mut missing = Vec::new();
        for &r in refs {
            match self.store.check(r) {
                Ok(()) => {}
                Err(PinError::Mismatch) => {
                    if self.evict_mismatched_if_unpinned(r.id) {
                        missing.push(r);
                    }
                }
                Err(PinError::Missing) => missing.push(r),
            }
        }
        missing
    }

    #[cfg(test)]
    pub(super) fn serve_fetch(&self, slot: Slot, ids: Vec<DataId>, floor: u64) -> FetchServe {
        self.serve_fetch_capped(slot, ids, floor, usize::MAX)
    }

    pub(super) fn serve_fetch_capped(
        &self,
        slot: Slot,
        ids: Vec<DataId>,
        floor: u64,
        max_response_bytes: usize,
    ) -> FetchServe {
        if slot.0 > MAX_SLOT || ids.is_empty() {
            return FetchServe::Rejected;
        }
        let mut seen = BTreeSet::new();
        let mut data = Vec::new();
        let mut total_bytes = 0usize;
        let mut missing = false;
        for id in ids {
            if !seen.insert(id) {
                continue;
            }
            if let Some(bytes) = self.store.get(&id) {
                if total_bytes.saturating_add(bytes.len()) > max_response_bytes {
                    break;
                }
                total_bytes = total_bytes.saturating_add(bytes.len());
                data.push((id, bytes.clone()));
            } else {
                missing = true;
            }
        }
        let compacted = (missing && slot.0 < floor).then(|| Slot(floor - 1));
        FetchServe::Reply { data, compacted }
    }

    #[cfg(any(test, quepaxa_model))]
    pub(in crate::replica) fn check_fetch_slots(&self) -> Result<(), alloc::string::String> {
        for (&id, f) in &self.fetches {
            if f.slot.0 > MAX_SLOT {
                return Err(alloc::format!("Q1: fetch {id:?} has out-of-range slot {}", f.slot.0));
            }
        }
        if !self.pending_forwards.is_empty() {
            let needed = self.needed_data_slots();
            for pf in &self.pending_forwards {
                for p in &pf.pieces {
                    if let Piece::Ref(r) = *p {
                        let expected = self.active_waiter_slot(r.id);
                        if needed.get(&r.id).copied() != expected {
                            return Err(alloc::format!(
                                "Q1: needed_data_slots {:?} disagrees with active_waiter_slot {:?} for {:?}",
                                needed.get(&r.id),
                                expected,
                                r.id
                            ));
                        }
                        if expected.is_none() {
                            return Err(alloc::format!(
                                "Q1: pending_forwards ref {:?} missing from active_waiter_slot",
                                r.id
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn fetch_ring_from(
    schedule: &Schedule,
    me: NodeId,
    committed: u64,
    slot: Slot,
    origin: NodeId,
    first: NodeId,
) -> Vec<NodeId> {
    let mut ring = Vec::new();
    let mut push = |n: NodeId| {
        if n != me && !ring.contains(&n) {
            ring.push(n);
        }
    };
    push(first);
    push(origin);
    for &m in schedule.members(slot) {
        push(m);
    }
    for &m in schedule.members(Slot(committed)) {
        push(m);
    }
    for &m in schedule.everyone() {
        push(m);
    }
    ring
}

impl Replica {
    fn fetch_timing(&self) -> FetchTiming {
        FetchTiming {
            now: self.now,
            interval: self.cfg.retransmit_interval_ns(),
            hedge_max: self.cfg.hedge_max_ns(),
        }
    }

    pub(in crate::replica) fn fetch_grace(&self, from: NodeId) -> u64 {
        let reply = self.watch.reply_delay(from);
        let ack = self.watch.ack_delay(from);
        let commit_latency = self.pacing.commit_latency();
        if reply.is_some() || ack.is_some() || commit_latency.is_some() {
            let floor = self.cfg.retransmit_interval_ns();
            let lat = commit_latency.unwrap_or(0).max(reply.unwrap_or(0)).max(ack.unwrap_or(0));
            floor.max(lat.saturating_mul(2)).min(self.cfg.hedge_max_ns().max(floor))
        } else {
            0
        }
    }

    #[cfg(test)]
    pub(in crate::replica) fn fetch_ring(&self, slot: Slot, origin: NodeId, first: NodeId) -> Vec<NodeId> {
        fetch_ring_from(self.log_state.schedule(), self.me, self.log_state.committed(), slot, origin, first)
    }

    fn send_fetch_batches(&mut self, sends: Vec<(Slot, NodeId, Vec<DataId>)>, is_retry: bool) {
        let max_ids = ((self.cfg.as_config().max_message_bytes as usize)
            .saturating_sub(crate::codec::HEADER_LEN + 18)
            / 20)
            .max(1);
        for (slot, target, ids) in sends {
            for chunk in ids.chunks(max_ids) {
                if is_retry {
                    self.metrics.fetch_retries += chunk.len() as u64;
                } else {
                    self.metrics.fetches += chunk.len() as u64;
                }
                self.send(target, Body::Fetch { slot, ids: chunk.to_vec() });
            }
        }
    }

    pub(in crate::replica) fn disseminate_chunk(&mut self, items: Vec<Item>) -> Vec<Piece> {
        match self.custody.disseminate(
            self.me,
            self.incarnation,
            items,
            self.cfg.as_config().inline_batch_bytes as usize,
        ) {
            Disseminated::Inline(pieces) => pieces,
            Disseminated::Remote { piece, id, bytes, crc } => {
                let peers: Vec<NodeId> =
                    self.log_state.schedule().everyone().iter().copied().filter(|&p| p != self.me).collect();
                self.metrics.data_sent += peers.len() as u64;
                self.broadcast_data(peers, id, bytes, crc);
                alloc::vec![piece]
            }
        }
    }

    pub(in crate::replica) fn pin_and_write_ref_list(
        &mut self,
        refs: &[Ref],
        slot: Slot,
    ) -> Result<Vec<Ref>, ()> {
        let outcome = self.custody.pin_and_take_unwritten(refs, slot)?;
        for (id, bytes, crc) in outcome.unwritten {
            self.gate.write(Record::encode_data_with_crc(id, bytes, crc));
        }
        Ok(outcome.missing)
    }

    pub(in crate::replica) fn park_request(
        &mut self,
        slot: Slot,
        from: NodeId,
        req_incarnation: u64,
        step: u32,
        proposal: Proposal,
        missing: &[Ref],
    ) {
        let committed = self.log_state.committed();
        if slot.0 < committed || slot.0 >= committed + 4 * self.window() {
            return;
        }
        let max_parked = (4 * self.window() as usize)
            .saturating_mul(self.log_state.schedule().members(slot).len().max(1))
            .max(64);
        let kept = {
            let entries = &self.entries;
            self.custody.park_request_capped(slot, from, req_incarnation, step, proposal, max_parked, |id| {
                entries.contains_ref(id)
            })
        };
        if kept {
            self.metrics.parked_requests += 1;
            let grace = self.fetch_grace(from);
            self.fetch_refs_after(slot, from, missing, grace);
        }
    }

    pub(in crate::replica) fn fetch_refs(&mut self, slot: Slot, first: NodeId, missing: &[Ref]) {
        self.fetch_refs_after(slot, first, missing, 0);
    }

    pub(in crate::replica) fn fetch_refs_after(
        &mut self,
        slot: Slot,
        first: NodeId,
        missing: &[Ref],
        grace: u64,
    ) {
        let timing = self.fetch_timing();
        let (custody, schedule, me, committed) =
            (&mut self.custody, self.log_state.schedule(), self.me, self.log_state.committed());
        let sends = custody.fetch_refs_after(slot, first, missing, grace, timing, |s, o, f| {
            fetch_ring_from(schedule, me, committed, s, o, f)
        });
        self.send_fetch_batches(sends, false);
    }

    pub(in crate::replica) fn stage_forward(
        &mut self,
        from: NodeId,
        seq: u64,
        target: ForwardTarget,
        pieces: Vec<Piece>,
        missing: &[Ref],
    ) {
        let cap = self.forward_cap();
        let bcap = self.forward_bytes_cap();
        let timing = self.fetch_timing();
        let stage = self.custody.stage_forward_capped(from, seq, target, pieces, cap, bcap, timing);
        let grace = self.fetch_grace(from);
        match stage {
            ForwardStage::New => {
                if grace > 0 {
                    self.ack_forward(from);
                }
                self.fetch_refs_after(Slot(MAX_SLOT), from, missing, grace);
            }
            ForwardStage::Refreshed => {
                self.fetch_refs_after(Slot(MAX_SLOT), from, missing, grace);
            }
            ForwardStage::Dropped => {}
        }
    }

    pub(in crate::replica) fn on_data(
        &mut self,
        from: NodeId,
        id: DataId,
        bytes: Bytes,
        precomputed_crc: Option<u32>,
    ) {
        let _ = self.deliver_data(from, id, bytes, precomputed_crc);
    }

    #[inline]
    fn accepts_data(&self, id: DataId) -> bool {
        self.is_known_sender(id.origin) || self.custody.has_fetch(id)
    }

    fn deliver_data(
        &mut self,
        _from: NodeId,
        id: DataId,
        bytes: Bytes,
        precomputed_crc: Option<u32>,
    ) -> bool {
        if !self.accepts_data(id) {
            self.metrics.messages_rejected += 1;
            return false;
        }
        let Ok(wakeups) = self.custody.on_data(id, bytes, precomputed_crc, self.log_state.dedup()) else {
            self.metrics.messages_rejected += 1;
            return false;
        };
        self.metrics.messages_rejected += wakeups.rejected;
        for rf in wakeups.ready_forwards {
            let cap = self.forward_cap();
            let bcap = self.forward_bytes_cap();
            let to_pending = self.forward_to_pending(rf.from);
            if self.entries.received_capped(rf.live_pieces, to_pending, cap, bcap, self.now) {
                for live_id in rf.live_refs {
                    self.custody.keep_entry_ref(live_id);
                }
                self.took_forward(rf.from, rf.seq);
            }
        }
        for (data_id, data_bytes, data_crc) in wakeups.unwritten_data {
            self.gate.write(Record::encode_data_with_crc(data_id, data_bytes, data_crc));
        }
        if wakeups.log_woken {
            let before = self.log_state.held();
            self.advance_held();
            if self.log_state.held() > before
                && let Some((priority, key)) = self.log_state.decided_summary(Slot(self.log_state.held() - 1))
            {
                self.broadcast_decided(Slot(self.log_state.held() - 1), priority, key);
            }
            self.emit_commits();
        }
        for (slot, from, req_incarnation, step, proposal) in wakeups.ready_parked {
            self.on_request(from, req_incarnation, slot, step, proposal);
        }
        for slot in wakeups.ready_proposers {
            self.send_requests(slot, false);
        }
        let (custody, entries) = (&mut self.custody, &self.entries);
        custody.reconcile_refs(wakeups.release_candidates, |rid| entries.contains_ref(rid));
        true
    }

    pub(in crate::replica) fn on_fetch(&mut self, from: NodeId, slot: Slot, ids: Vec<DataId>) {
        let max_response_bytes = (self.cfg.as_config().max_message_bytes as usize).saturating_mul(4);
        match self.custody.serve_fetch_capped(slot, ids, self.log_state.floor(), max_response_bytes) {
            FetchServe::Rejected => self.metrics.messages_rejected += 1,
            FetchServe::Reply { data, compacted } => {
                for (id, bytes) in data {
                    self.metrics.fetches_served += 1;
                    self.send(from, Body::Data { id, bytes });
                }
                if let Some(through) = compacted {
                    self.send(from, Body::Compacted { through });
                }
            }
        }
    }

    pub(in crate::replica) fn on_entries(
        &mut self,
        from: NodeId,
        first: Slot,
        proposals: Vec<Proposal>,
        content: Vec<(DataId, Bytes)>,
    ) {
        let empty = proposals.is_empty();
        let map: BTreeMap<DataId, Bytes> = content.into_iter().collect();
        let mut staged = BTreeSet::new();
        for (i, p) in proposals.into_iter().enumerate() {
            let Some(slot) = first.0.checked_add(i as u64) else { break };
            if self.log_state.can_learn(Slot(slot)) {
                for r in batch::refs(&p.value) {
                    if self.accepts_data(r.id)
                        && let Some(bytes) = map.get(&r.id)
                        && bytes.len() == r.len as usize
                        && crc32c(bytes) == r.crc
                    {
                        self.custody.stage_entry_batch(r.id, bytes.clone(), r.crc);
                        staged.insert(r.id);
                    }
                }
            }
            self.learn(Slot(slot), p, false, Some(from), false);
        }
        let mut rejected = Vec::new();
        for (id, bytes) in map {
            if !self.deliver_data(from, id, bytes, None) && staged.contains(&id) {
                rejected.push(id);
            }
        }
        if !rejected.is_empty() {
            let (custody, entries) = (&mut self.custody, &self.entries);
            custody.reconcile_refs(rejected, |rid| entries.contains_ref(rid));
        }
        self.check_probe_answers();
        let outside = self.outside();
        let committed = self.log_state.committed();
        if let Some(peer) = self.catch_up.page(from, empty, committed, outside, self.now) {
            self.request_catch_up(peer);
        } else if !empty && self.catch_up.behind_by(committed, self.catch_up_lag()) && self.catch_up_due() {
            self.request_catch_up(from);
        }
    }

    pub(in crate::replica) fn retry_fetches(&mut self) {
        let timing = self.fetch_timing();
        let outcome = {
            let (custody, schedule, me, committed, entries) = (
                &mut self.custody,
                self.log_state.schedule(),
                self.me,
                self.log_state.committed(),
                &self.entries,
            );
            custody.retry_fetches(
                self.log_state.floor(),
                timing,
                |s, o, f| fetch_ring_from(schedule, me, committed, s, o, f),
                |id| entries.contains_ref(id),
            )
        };
        self.send_fetch_batches(outcome.initial, false);
        self.send_fetch_batches(outcome.retries, true);
    }

    pub(in crate::replica) fn earliest_fetch(&self) -> Option<Timestamp> {
        self.custody.earliest_deadline()
    }

    #[inline]
    pub(in crate::replica) fn advance_held(&mut self) {
        let custody = &self.custody;
        self.log_state.advance_held(custody.has_unready_log(), |value| custody.slot_ready(value));
    }

    pub(in crate::replica) fn raise_floor_content(&mut self, next: u64) {
        let (custody, schedule, dedup, entries) =
            (&mut self.custody, self.log_state.schedule(), self.log_state.dedup(), &self.entries);
        custody.raise_floor(next, |origin| schedule.knows(origin), dedup, |id| entries.contains_ref(id));
    }

    #[cfg(any(test, quepaxa_model))]
    pub(in crate::replica) fn check_fetch_slots(&self) -> Result<(), alloc::string::String> {
        self.custody.check_fetch_slots()
    }
}
