//! Batch content custody, rules R and P, and fetch (#172, `docs/design/batch-ids.md`).
//!
//! Large chunks of forwarded application entries travel directly from their origin to every
//! replica as `Body::Data`, while `Forward` and slot values carry compact `Ref` items.
//! Rule R holds back record requests that would change a register until their content is
//! present and writes `Record::Data` ahead of `Record::Recorder`. Rule P holds back a
//! proposer's record requests until it holds every reference in its working value. Missing
//! content is fetched from the requester/sender first, then rotated across the origin and
//! the slot's members once per `retransmit_interval`.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use bytes::Bytes;

#[path = "content_wake.rs"]
mod wake;

use super::Replica;
use crate::batch::{self, DataId, Item, Piece, Ref};
use crate::codec::Body;
use crate::content::PinError;
use crate::crc::crc32c;
use crate::durable::Record;
use crate::proposal::Proposal;
use crate::types::{MAX_SLOT, NodeId, ProposalId, Slot, Timestamp};

/// A record request held back by rule R until its referenced data batches arrive.
#[cfg_attr(feature = "model", derive(Clone, Hash))]
struct Parked {
    step: u32,
    proposal: Proposal,
}

/// A `Forward` carrying references whose content has not arrived yet: staged here briefly
/// instead of entering `entries` so a crashed origin's lost `Data` can never trap a local
/// batch or wedge a slot.
#[cfg_attr(feature = "model", derive(Clone, Hash))]
struct PendingForward {
    from: NodeId,
    seq: u64,
    to_pending: bool,
    pieces: Vec<Piece>,
    expires_at: Timestamp,
}

/// An outstanding `Fetch` for one data batch: at most one per `DataId`.
#[cfg_attr(feature = "model", derive(Clone, Hash))]
struct InFlightFetch {
    /// Lowest slot currently needing this batch (for `Compacted` detection).
    slot: Slot,
    len: u32,
    crc: u32,
    /// First peer to ask (requester for rule R, sender for `Decided` or adoption).
    first: NodeId,
    /// Rotation index across `[first, origin, ...slot_members]`.
    attempt: u32,
    /// Whether the first `Fetch` has been sent (`false` during the rule-R arrival grace).
    sent: bool,
    /// When to send the first fetch (if `!sent`) or retry it (if `sent`).
    due: Timestamp,
}

/// Content dissemination, rule-R parking, and fetch tracking for one [`Replica`].
#[derive(Default)]
#[cfg_attr(feature = "model", derive(Clone, Hash))]
pub(super) struct Fetching {
    next_data: u64,
    /// Data batches originated by this replica, kept until every entry in them commits.
    own_data: BTreeMap<DataId, Vec<(NodeId, u64, ProposalId)>>,
    /// Rule-R parked record requests, at most one per `(slot, requester)` in the window.
    parked: BTreeMap<(Slot, NodeId), Parked>,
    /// Received forwards waiting briefly for out-of-order `Data` before entering `entries`.
    pending_forwards: Vec<PendingForward>,
    /// Outstanding fetches, at most one per `DataId`.
    fetches: BTreeMap<DataId, InFlightFetch>,
    /// Decided slots in `log` still missing at least one referenced batch, with who reported them.
    missing_log: BTreeMap<Slot, Option<NodeId>>,
    /// Decided slots in `log` whose referenced batch mismatched held bytes (corrupt cluster).
    mismatched_log: BTreeSet<Slot>,
}

impl Replica {
    /// Returns `true` when `content` holds `r`'s verified bytes and every entry inside them
    /// has already committed in `dedup`.
    pub(super) fn ref_all_committed(
        content: &crate::content::Store,
        dedup: &crate::dedup::Dedup,
        r: Ref,
    ) -> bool {
        let Some(bytes) = content.get_checked(r) else {
            return false;
        };
        let Ok(items) = batch::decode_content(bytes) else {
            return false;
        };
        items.iter().all(|i| {
            let (o, inc, id) = i.key();
            dedup.contains(o, inc, id)
        })
    }

    /// Encodes a chunk of application entries; if larger than `inline_batch_bytes`, sends it
    /// as `Body::Data` to every member in `schedule.everyone()` and returns a single `Ref`.
    pub(super) fn disseminate_chunk(&mut self, items: Vec<Item>) -> Vec<Piece> {
        let bytes = batch::encode(&items);
        if bytes.len() <= self.cfg.inline_batch_bytes as usize {
            return items.into_iter().map(Piece::Entry).collect();
        }
        let seq = self.fetching.next_data;
        self.fetching.next_data += 1;
        let id = DataId { origin: self.me, incarnation: self.incarnation, seq };
        let len = bytes.len() as u32;
        let crc = crc32c(&bytes);
        self.content.insert_with_crc(id, bytes.clone(), crc);
        self.content.keep(id);
        self.fetching.own_data.insert(id, items.iter().map(Item::key).collect());
        let peers: Vec<NodeId> = self.schedule.everyone().into_iter().filter(|&m| m != self.me).collect();
        for peer in peers {
            self.metrics.data_sent += 1;
            self.send(peer, Body::Data { id, bytes: bytes.clone() });
        }
        alloc::vec![Piece::Ref(Ref { id, len, crc })]
    }

    /// Checks `refs` against the content store without mutating it.
    /// Returns `Err(())` if any reference mismatches held bytes, else the missing references.
    pub(super) fn check_ref_list(&self, refs: &[Ref]) -> Result<Vec<Ref>, ()> {
        let mut missing = Vec::new();
        for &r in refs {
            match self.content.check(r) {
                Ok(()) => {}
                Err(PinError::Missing) => missing.push(r),
                Err(PinError::Mismatch) => return Err(()),
            }
        }
        Ok(missing)
    }

    /// Checks all references in `value` against the content store without mutating it.
    /// Returns `Err(())` if any reference mismatches held bytes, else the missing references.
    pub(super) fn check_refs(&self, value: &Bytes) -> Result<Vec<Ref>, ()> {
        let refs = batch::refs(value);
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        self.check_ref_list(&refs)
    }

    /// Pins every held reference in `refs` for `slot` and lazily writes its `Record::Data`
    /// through the gate if not yet written in this incarnation's durable view. Returns
    /// `Err(())` on mismatch, else any references not yet held.
    pub(super) fn pin_and_write_ref_list(&mut self, refs: &[Ref], slot: Slot) -> Result<Vec<Ref>, ()> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let missing = self.check_ref_list(refs)?;
        for &r in refs {
            if self.content.pin(r, slot).is_ok()
                && let Some(bytes) = self.content.take_unwritten(&r.id)
            {
                self.gate.write(Record::Data { id: r.id, bytes }.encode());
            }
        }
        Ok(missing)
    }

    /// Pins every held reference of `value` for `slot` and lazily writes its `Record::Data`
    /// through the gate if not yet written in this incarnation's durable view. Returns
    /// `Err(())` on mismatch, else any references not yet held.
    pub(super) fn pin_and_write_refs(&mut self, value: &Bytes, slot: Slot) -> Result<Vec<Ref>, ()> {
        let refs = batch::refs(value);
        self.pin_and_write_ref_list(&refs, slot)
    }

    /// Pins every held reference in `refs` for `slot` (proposer rule P: keeps content in
    /// memory without forcing a disk write until a recorder or decision needs it).
    pub(super) fn pin_ref_list_for_proposer(&mut self, refs: &[Ref], slot: Slot) -> Result<Vec<Ref>, ()> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let missing = self.check_ref_list(refs)?;
        if missing.is_empty() {
            for &r in refs {
                let _ = self.content.pin(r, slot);
            }
        } else {
            for &r in refs {
                self.content.keep(r.id);
            }
        }
        Ok(missing)
    }

    /// Parks a record request missing content (rule R) and starts fetching its references.
    pub(super) fn park_request(
        &mut self,
        slot: Slot,
        from: NodeId,
        step: u32,
        proposal: Proposal,
        missing: &[Ref],
    ) {
        if self.fetching.parked.get(&(slot, from)).is_some_and(|old| step < old.step) {
            return;
        }
        for r in batch::refs(&proposal.value) {
            self.content.keep(r.id);
        }
        if let Some(old) = self.fetching.parked.insert((slot, from), Parked { step, proposal }) {
            for r in batch::refs(&old.proposal.value) {
                self.maybe_release_content(r.id);
            }
        }
        self.metrics.parked_requests += 1;
        // Origin disseminated `Data` to every member in parallel with forwarding `Ref` to the
        // leader; wait briefly before fetching, so in-flight `Data` (on a direct link or a
        // separate data stream) does not trigger redundant egress.
        let grace = self.fetch_grace(from);
        self.fetch_refs_after(slot, from, missing, grace);
    }

    /// How long to wait for in-flight `Data` before sending the first `Fetch`: once cluster
    /// timing is known, wait at least `retransmit_interval` (and twice observed commit/link
    /// latency, capped by `hedge_max`) so a cold-start or loaded bulk stream can deliver the
    /// original `Data` without duplicate `Fetch` replies multiplying its queue.
    pub(super) fn fetch_grace(&self, from: NodeId) -> u64 {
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

    /// Drops any parked requests for `slot` (once decided).
    pub(super) fn clear_parked_slot(&mut self, slot: Slot) {
        if self.fetching.parked.is_empty() {
            return;
        }
        let mut released = Vec::new();
        self.fetching.parked.retain(|(s, _), p| {
            if *s == slot {
                released.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                false
            } else {
                true
            }
        });
        for id in released {
            self.maybe_release_content(id);
        }
    }

    /// The value of a parked request for `slot` under `key`, if any, so `on_decided` can
    /// resolve a decision immediately without a `CatchUp` round trip.
    pub(super) fn parked_value(&self, slot: Slot, key: crate::proposal::ValueKey) -> Option<&Bytes> {
        self.fetching
            .parked
            .range((slot, NodeId(0))..=(slot, NodeId(u32::MAX)))
            .find(|(_, p)| p.proposal.key == key)
            .map(|(_, p)| &p.proposal.value)
    }

    /// Whether decided `slot` is known to be missing referenced content.
    pub(super) fn is_missing_slot(&self, slot: Slot) -> bool {
        !self.fetching.missing_log.is_empty() && self.fetching.missing_log.contains_key(&slot)
    }

    /// Notes that decided `slot` has a reference mismatching held bytes.
    pub(super) fn note_mismatched_slot(&mut self, slot: Slot) {
        self.fetching.mismatched_log.insert(slot);
    }

    /// Notes that decided `slot` still lacks some referenced content.
    pub(super) fn note_missing_slot(&mut self, slot: Slot, hint: Option<NodeId>) {
        self.fetching.missing_log.entry(slot).or_insert(hint);
    }

    /// Returns the peer that reported decided `slot`, if recorded.
    pub(super) fn decided_hint(&self, slot: Slot) -> Option<NodeId> {
        self.fetching.missing_log.get(&slot).copied().flatten()
    }

    /// Candidate holders for a fetch: `first` (requester/sender), then `origin`, then the
    /// slot's members in order, then current-epoch and known members if old-epoch members
    /// retired, deduplicated and excluding `self.me`.
    pub(super) fn fetch_ring(&self, slot: Slot, origin: NodeId, first: NodeId) -> Vec<NodeId> {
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
        for m in self.schedule.everyone() {
            push(m);
        }
        ring
    }

    /// Starts a `Fetch` for each reference in `missing` that does not already have one in
    /// flight, asking `first` first.
    pub(super) fn fetch_refs(&mut self, slot: Slot, first: NodeId, missing: &[Ref]) {
        self.fetch_refs_after(slot, first, missing, 0);
    }

    pub(super) fn fetch_refs_after(&mut self, slot: Slot, first: NodeId, missing: &[Ref], grace: u64) {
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
    pub(super) fn stage_forward(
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
    pub(super) fn on_data(&mut self, _from: NodeId, id: DataId, bytes: Bytes) {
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
    pub(super) fn on_fetch(&mut self, from: NodeId, slot: Slot, ids: Vec<DataId>) {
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
    pub(super) fn on_entries(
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

    /// Extends the held prefix: contiguous decided slots from `floor` whose referenced
    /// content is all present and written to the durable log.
    pub(super) fn advance_held(&mut self) {
        // Every decided slot without missing or mismatched content has all its references
        // pinned and written, so `held` tracks `committed` in O(1) without probing `log`.
        if self.fetching.missing_log.is_empty() && self.fetching.mismatched_log.is_empty() {
            self.held = self.committed;
            return;
        }
        while let Some(d) = self.log.get(&Slot(self.held)) {
            let ready = batch::refs(&d.proposal.value)
                .into_iter()
                .all(|r| self.content.check(r).is_ok() && self.content.is_written(&r.id));
            if !ready {
                break;
            }
            self.held += 1;
        }
    }

    /// Retries due fetches, rotating through `[first, origin, ...slot_members]`, and drops
    /// expired staged forwards and fetches nothing still waits for.
    pub(super) fn retry_fetches(&mut self) {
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

    pub(super) fn earliest_fetch(&self) -> Option<Timestamp> {
        if self.fetching.fetches.is_empty() && self.fetching.pending_forwards.is_empty() {
            return None;
        }
        let fetches = self.fetching.fetches.values().map(|f| f.due);
        let staged = self.fetching.pending_forwards.iter().map(|pf| pf.expires_at);
        fetches.chain(staged).min()
    }
}
