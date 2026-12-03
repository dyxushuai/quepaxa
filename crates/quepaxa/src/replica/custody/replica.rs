//! Thin [`Replica`] glue delegating batch custody and fetch scheduling to [`Custody`].

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;

use super::fetch::{FetchTiming, ForwardStage};
use super::{Disseminated, FetchServe, ForwardTarget};
use crate::batch::{self, DataId, Item, Piece, Ref};
use crate::codec::Body;
use crate::crc::crc32c;
use crate::durable::Record;
use crate::proposal::Proposal;
use crate::replica::Replica;
use crate::schedule::Schedule;
use crate::types::{MAX_SLOT, NodeId, Slot, Timestamp};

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
        FetchTiming { now: self.now, interval: self.cfg.retransmit_interval, hedge_max: self.cfg.hedge_max }
    }

    pub(in crate::replica) fn fetch_grace(&self, from: NodeId) -> u64 {
        if self.watch.reply.contains_key(&from)
            || self.watch.fwd.ack_delay(from).is_some()
            || self.commit_latency.is_some()
        {
            let floor = self.cfg.retransmit_interval;
            let lat = self
                .commit_latency
                .unwrap_or(0)
                .max(self.watch.reply.get(&from).copied().unwrap_or(0))
                .max(self.watch.fwd.ack_delay(from).unwrap_or(0));
            floor.max(lat.saturating_mul(2)).min(self.cfg.hedge_max.max(floor))
        } else {
            0
        }
    }

    #[cfg(test)]
    pub(in crate::replica) fn fetch_ring(&self, slot: Slot, origin: NodeId, first: NodeId) -> Vec<NodeId> {
        fetch_ring_from(&self.schedule, self.me, self.committed, slot, origin, first)
    }

    fn send_fetch_batches(&mut self, sends: Vec<(Slot, NodeId, Vec<DataId>)>, is_retry: bool) {
        for (slot, target, ids) in sends {
            if is_retry {
                self.metrics.fetch_retries += ids.len() as u64;
            } else {
                self.metrics.fetches += ids.len() as u64;
            }
            self.send(target, Body::Fetch { slot, ids });
        }
    }

    pub(in crate::replica) fn disseminate_chunk(&mut self, items: Vec<Item>) -> Vec<Piece> {
        match self.custody.disseminate(self.me, self.incarnation, items, self.cfg.inline_batch_bytes as usize)
        {
            Disseminated::Inline(pieces) => pieces,
            Disseminated::Remote { piece, id, bytes } => {
                let n_peers = self.schedule.everyone().len();
                for i in 0..n_peers {
                    let peer = self.schedule.everyone()[i];
                    if peer != self.me {
                        self.metrics.data_sent += 1;
                        self.send(peer, Body::Data { id, bytes: bytes.clone() });
                    }
                }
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
        for (id, bytes) in outcome.unwritten {
            self.gate.write(Record::Data { id, bytes }.encode());
        }
        Ok(outcome.missing)
    }

    pub(in crate::replica) fn park_request(
        &mut self,
        slot: Slot,
        from: NodeId,
        step: u32,
        proposal: Proposal,
        missing: &[Ref],
    ) {
        let kept = {
            let entries = &self.entries;
            self.custody.park_request(slot, from, step, proposal, |id| entries.contains_ref(id))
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
        let (custody, schedule, me, committed) = (&mut self.custody, &self.schedule, self.me, self.committed);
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
        let timing = self.fetch_timing();
        let stage = self.custody.stage_forward(from, seq, target, pieces, cap, timing);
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

    pub(in crate::replica) fn on_data(&mut self, _from: NodeId, id: DataId, bytes: Bytes) {
        let Ok(wakeups) = self.custody.on_data(id, bytes, &self.dedup) else {
            self.metrics.messages_rejected += 1;
            return;
        };
        self.metrics.messages_rejected += wakeups.rejected;
        for rf in wakeups.ready_forwards {
            let cap = self.forward_cap();
            let to_pending = matches!(rf.target, ForwardTarget::Pending);
            if self.entries.received(rf.live_pieces, to_pending, cap, self.now) {
                for live_id in rf.live_refs {
                    self.custody.keep_entry_ref(live_id);
                }
                self.watch.fwd.took(rf.from, rf.seq);
                self.ack_forward(rf.from);
            }
        }
        for (data_id, data_bytes) in wakeups.unwritten_data {
            self.gate.write(Record::Data { id: data_id, bytes: data_bytes }.encode());
        }
        if wakeups.log_woken {
            let before = self.held;
            self.advance_held();
            if self.held > before
                && let Some(d) = self.log.get(&Slot(self.held - 1))
            {
                let (priority, key) = (d.proposal.priority, d.proposal.key);
                self.broadcast_decided(Slot(self.held - 1), priority, key);
            }
            self.emit_commits();
        }
        for (slot, from, step, proposal) in wakeups.ready_parked {
            self.on_request(from, slot, step, proposal);
        }
        for slot in wakeups.ready_proposers {
            self.send_requests(slot, false);
        }
        let (custody, entries) = (&mut self.custody, &self.entries);
        custody.reconcile_refs(wakeups.release_candidates, |rid| entries.contains_ref(rid));
    }

    pub(in crate::replica) fn on_fetch(&mut self, from: NodeId, slot: Slot, ids: Vec<DataId>) {
        match self.custody.serve_fetch(slot, ids, self.floor) {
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
        for (i, p) in proposals.into_iter().enumerate() {
            let Some(slot) = first.0.checked_add(i as u64) else { break };
            for r in batch::refs(&p.value) {
                if let Some(bytes) = map.get(&r.id)
                    && bytes.len() == r.len as usize
                    && crc32c(bytes) == r.crc
                {
                    self.custody.stage_entry_batch(r.id, bytes.clone(), r.crc);
                }
            }
            self.learn(Slot(slot), p, false, Some(from), false);
        }
        for (id, bytes) in map {
            self.on_data(from, id, bytes);
        }
        self.check_probe_answers();
        let outside = self.outside();
        if let Some(peer) = self.catch_up.page(from, empty, self.committed, outside, self.now) {
            self.request_catch_up(peer);
        } else if !empty
            && self.catch_up.behind_by(self.committed, self.catch_up_lag())
            && self.catch_up_due()
        {
            self.request_catch_up(from);
        }
    }

    pub(in crate::replica) fn retry_fetches(&mut self) {
        let timing = self.fetch_timing();
        let outcome = {
            let (custody, schedule, me, committed, entries) =
                (&mut self.custody, &self.schedule, self.me, self.committed, &self.entries);
            custody.retry_fetches(
                self.floor,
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

    pub(in crate::replica) fn advance_held(&mut self) {
        if !self.custody.has_unready_log() {
            self.held = self.committed;
            return;
        }
        while let Some(d) = self.log.get(&Slot(self.held)) {
            if !self.custody.slot_ready(&d.proposal.value) {
                break;
            }
            self.held += 1;
        }
    }

    pub(in crate::replica) fn raise_floor_content(&mut self, next: u64) {
        let (custody, schedule, dedup, entries) =
            (&mut self.custody, &self.schedule, &self.dedup, &self.entries);
        custody.raise_floor(next, |origin| schedule.knows(origin), dedup, |id| entries.contains_ref(id));
    }

    #[cfg(any(test, feature = "model"))]
    pub(in crate::replica) fn check_fetch_slots(&self) -> Result<(), alloc::string::String> {
        self.custody.check_fetch_slots()
    }
}
