//! Data-batch fetch scheduling, retry backoff, forward staging, and inbound transfer.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;

use super::{InFlightFetch, PendingForward};
use crate::batch::{self, DataId, Piece, Ref};
use crate::codec::Body;
use crate::crc::crc32c;
use crate::proposal::Proposal;
use crate::replica::Replica;
use crate::types::{MAX_SLOT, NodeId, Slot, Timestamp};

impl Replica {
    /// Candidate holders for a fetch: `first` (requester/sender), then `origin`, then the
    /// slot's members in order, then current-epoch and known members if old-epoch members
    /// retired, deduplicated and excluding `self.me`.
    pub(in crate::replica) fn fetch_ring(&self, slot: Slot, origin: NodeId, first: NodeId) -> Vec<NodeId> {
        let mut ring = Vec::new();
        let mut push = |n: NodeId| {
            if n != self.me && !ring.contains(&n) {
                ring.push(n);
            }
        };
        push(first);
        push(origin);
        for &m in self.schedule.members(slot) {
            push(m);
        }
        for &m in self.schedule.members(Slot(self.committed)) {
            push(m);
        }
        for &m in self.schedule.everyone() {
            push(m);
        }
        ring
    }

    /// Starts a `Fetch` for each reference in `missing` that does not already have one in
    /// flight, asking `first` first.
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
        let mut by_target: BTreeMap<(Slot, NodeId), Vec<DataId>> = BTreeMap::new();
        let interval = self.cfg.retransmit_interval;
        for &r in missing {
            let delay = if self.content.was_evicted(r.id) { 0 } else { grace };
            if self.fetching.fetches.contains_key(&r.id) {
                let active = self.active_waiter_slot(r.id).map_or(slot, |s| s.min(slot));
                let upgrade = self.fetching.fetches.get_mut(&r.id).and_then(|in_flight| {
                    in_flight.slot = active;
                    (delay == 0 && !in_flight.sent).then_some((in_flight.slot, in_flight.first))
                });
                if let Some((s, f)) = upgrade {
                    let ring = self.fetch_ring(s, r.id.origin, f);
                    if let Some(&target) = ring.first()
                        && let Some(in_flight) = self.fetching.fetches.get_mut(&r.id)
                    {
                        in_flight.sent = true;
                        in_flight.due = self.now.after(interval);
                        by_target.entry((s, target)).or_default().push(r.id);
                    }
                }
                continue;
            }
            let ring = self.fetch_ring(slot, r.id.origin, first);
            let Some(&target) = ring.first() else { continue };
            if delay == 0 {
                self.fetching.fetches.insert(
                    r.id,
                    InFlightFetch {
                        slot,
                        len: r.len,
                        crc: r.crc,
                        first,
                        attempt: 0,
                        sent: true,
                        due: self.now.after(interval),
                    },
                );
                by_target.entry((slot, target)).or_default().push(r.id);
            } else {
                self.fetching.fetches.insert(
                    r.id,
                    InFlightFetch {
                        slot,
                        len: r.len,
                        crc: r.crc,
                        first,
                        attempt: 0,
                        sent: false,
                        due: self.now.after(delay),
                    },
                );
            }
        }
        for ((fetch_slot, target), ids) in by_target {
            self.metrics.fetches += ids.len() as u64;
            self.send(target, Body::Fetch { slot: fetch_slot, ids });
        }
    }

    /// Stages a forward carrying references whose content has not yet arrived, and fetches
    /// those missing references from `from`. If the content does not arrive within two
    /// retransmit intervals (e.g. the origin crashed before anyone received `Data`), the
    /// staged forward expires without ever entering `entries` or wedging a slot.
    pub(in crate::replica) fn stage_forward(
        &mut self,
        from: NodeId,
        seq: u64,
        to_pending: bool,
        pieces: Vec<Piece>,
        missing: &[Ref],
    ) {
        let ttl = self
            .cfg
            .retransmit_interval
            .saturating_mul(4)
            .min(self.cfg.hedge_max.max(self.cfg.retransmit_interval.saturating_mul(2)));
        let expires_at = self.now.after(ttl);
        let grace = self.fetch_grace(from);
        if let Some(existing) =
            self.fetching.pending_forwards.iter_mut().find(|pf| pf.from == from && pf.seq == seq)
        {
            existing.expires_at = expires_at;
            self.fetch_refs_after(Slot(MAX_SLOT), from, missing, grace);
            return;
        }
        let cap = (self.cfg.max_in_flight_slots as usize)
            .saturating_mul(self.schedule.members(Slot(self.committed)).len().max(1))
            .saturating_mul(4)
            .max(1024);
        if self.fetching.pending_forwards.len() >= cap {
            return;
        }
        for p in &pieces {
            if let Piece::Ref(r) = *p {
                self.content.keep(r.id);
            }
        }
        self.fetching.pending_forwards.push(PendingForward { from, seq, to_pending, pieces, expires_at });
        if grace > 0 {
            // `from` sent `Data` alongside `Forward`; prove liveness without acknowledging `seq`
            // while waiting briefly for the in-flight `Data` instead of fetching immediately.
            self.ack_forward(from);
            self.fetch_refs_after(Slot(MAX_SLOT), from, missing, grace);
        } else {
            // Use MAX_SLOT so a holder never mistakes a fresh forward's fetch for a compacted slot.
            self.fetch_refs(Slot(MAX_SLOT), from, missing);
        }
    }

    /// Handles an inbound `Body::Data { id, bytes }`.
    pub(in crate::replica) fn on_data(&mut self, _from: NodeId, id: DataId, bytes: Bytes) {
        if id.seq == u64::MAX {
            self.metrics.messages_rejected += 1;
            return;
        }
        let crc = crc32c(&bytes);
        if let Some(f) = self.fetching.fetches.get(&id)
            && (bytes.len() != f.len as usize || crc != f.crc)
        {
            self.metrics.messages_rejected += 1;
            return;
        }
        self.content.insert_untrimmed_with_crc(id, bytes, crc);
        self.fetching.fetches.remove(&id);
        self.wake_pending_forwards();
        self.wake_missing_log(id);
        self.wake_parked(id);
        self.wake_proposers(id);
        if self.still_kept(id) {
            self.content.keep(id);
        } else {
            self.content.release(id);
        }
        self.content.trim_origin(id.origin);
    }

    /// Handles an inbound `Body::Fetch { slot, ids }`.
    pub(in crate::replica) fn on_fetch(&mut self, from: NodeId, slot: Slot, ids: Vec<DataId>) {
        if slot.0 > MAX_SLOT || ids.is_empty() {
            self.metrics.messages_rejected += 1;
            return;
        }
        let mut missing = false;
        for id in ids {
            if let Some(bytes) = self.content.get(&id).cloned() {
                self.metrics.fetches_served += 1;
                self.send(from, Body::Data { id, bytes });
            } else {
                missing = true;
            }
        }
        if missing && slot.0 < self.floor {
            self.send(from, Body::Compacted { through: Slot(self.floor - 1) });
        }
    }

    /// Handles an inbound `Body::Entries { first, proposals, content }`: stages content per
    /// slot so multi-slot pages never evict earlier batches before `learn` pins them.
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
                    self.content.insert_untrimmed_with_crc(r.id, bytes.clone(), r.crc);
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

    /// Retries due fetches, rotating through `[first, origin, ...slot_members]`, and drops
    /// expired staged forwards and fetches nothing still waits for.
    pub(in crate::replica) fn retry_fetches(&mut self) {
        let now = self.now;
        let mut dropped_refs = Vec::new();
        self.fetching.pending_forwards.retain(|pf| {
            if pf.expires_at > now {
                true
            } else {
                for p in &pf.pieces {
                    if let Piece::Ref(r) = *p {
                        dropped_refs.push(r.id);
                    }
                }
                false
            }
        });
        for id in dropped_refs {
            self.maybe_release_content(id);
        }
        if self.fetching.fetches.is_empty() {
            return;
        }
        let needed = self.needed_data_slots();
        let floor = self.floor;
        self.fetching.fetches.retain(|id, f| {
            if let Some(&slot) = needed.get(id)
                && slot.0 >= floor
                && self.content.get(id).is_none()
            {
                f.slot = slot;
                true
            } else {
                false
            }
        });
        let interval = self.cfg.retransmit_interval;
        let due: Vec<(DataId, Slot, NodeId, bool, u32)> = self
            .fetching
            .fetches
            .iter()
            .filter(|(_, f)| f.due <= now)
            .map(|(id, f)| (*id, f.slot, f.first, f.sent, f.attempt))
            .collect();
        let mut initial_by_target: BTreeMap<(Slot, NodeId), Vec<DataId>> = BTreeMap::new();
        let mut retry_by_target: BTreeMap<(Slot, NodeId), Vec<DataId>> = BTreeMap::new();
        for (id, slot, first, sent, prev_attempt) in due {
            let ring = self.fetch_ring(slot, id.origin, first);
            if ring.is_empty() {
                self.fetching.fetches.remove(&id);
                continue;
            }
            let attempt = if sent { prev_attempt.wrapping_add(1) } else { 0 };
            let target = ring[attempt as usize % ring.len()];
            // Back off fetch retries so a slow or cold-start bulk stream is not flooded with
            // duplicate `Data` copies faster than it can drain them.
            let backoff = if sent {
                interval.saturating_mul(1u64 << attempt.min(3)).min(self.cfg.hedge_max.max(interval))
            } else {
                interval
            };
            if let Some(f) = self.fetching.fetches.get_mut(&id) {
                f.attempt = attempt;
                f.sent = true;
                f.due = now.after(backoff);
            }
            if sent {
                retry_by_target.entry((slot, target)).or_default().push(id);
            } else {
                initial_by_target.entry((slot, target)).or_default().push(id);
            }
        }
        for ((slot, target), ids) in initial_by_target {
            self.metrics.fetches += ids.len() as u64;
            self.send(target, Body::Fetch { slot, ids });
        }
        for ((slot, target), ids) in retry_by_target {
            self.metrics.fetch_retries += ids.len() as u64;
            self.send(target, Body::Fetch { slot, ids });
        }
    }

    pub(in crate::replica) fn earliest_fetch(&self) -> Option<Timestamp> {
        if self.fetching.fetches.is_empty() && self.fetching.pending_forwards.is_empty() {
            return None;
        }
        let fetches = self.fetching.fetches.values().map(|f| f.due);
        let staged = self.fetching.pending_forwards.iter().map(|pf| pf.expires_at);
        fetches.chain(staged).min()
    }
}
