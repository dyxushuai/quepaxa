//! Recorder side and the decided log: answering record requests, learning decisions,
//! serving catch-up, and emitting commits in order.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use bytes::Bytes;

use super::entries::Own;
use super::log_state::{CatchUpSlots, RequestTarget};
use super::rules::{self, RuleRState};
use super::{Effect, Replica};
use crate::api::{Action, DropReason};
use crate::batch::{self, Kind};
use crate::codec::{Body, DecodeError, reply_proposal};
use crate::durable::Record;
use crate::proposal::{Proposal, ValueKey};
use crate::types::{NodeId, ProposalId, Slot, Timestamp};

impl Replica {
    pub(super) fn on_request(
        &mut self,
        from: NodeId,
        req_incarnation: u64,
        slot: Slot,
        step: u32,
        proposal: Proposal,
    ) {
        let Ok(target) = self.log_state.classify_request(slot, step, self.window()) else {
            self.metrics.messages_rejected += 1;
            return;
        };
        match target {
            RequestTarget::Compacted { through } => {
                self.send(from, Body::Compacted { through });
                return;
            }
            RequestTarget::AlreadyDecided { priority, key } => {
                self.send(from, Body::Decided { slot, priority, key });
                return;
            }
            RequestTarget::OutOfWindow => return,
            RequestTarget::Active => {
                let refs = batch::refs(&proposal.value);
                if !refs.is_empty() && self.log_state.register_would_change(slot, step, &proposal) {
                    // Rule R (#172): apply a changing record only while holding every referenced
                    // data batch, writing its `Data` record ahead of `Recorder`.
                    match rules::check_rule_r(&self.custody, &refs) {
                        RuleRState::Reject => {
                            self.metrics.messages_rejected += 1;
                            return;
                        }
                        RuleRState::Park(missing) => {
                            self.park_request(slot, from, req_incarnation, step, proposal, &missing);
                            return;
                        }
                        RuleRState::Ready => {}
                    }
                    let _ = self.pin_and_write_ref_list(&refs, slot);
                }
            }
        }
        let key = proposal.key;
        let recorded = self.log_state.record(slot, step, proposal);
        if let Some(rec) = recorded.record {
            self.gate.write(rec);
        }
        // Progress on this slot postpones hedging it.
        if recorded.step_changed || !self.seen.contains_key(&slot) {
            self.seen.insert(slot, self.now);
        }
        let s = recorded.summary;
        let body = Body::RecordReply {
            slot,
            req_incarnation,
            req_step: step,
            step: s.step,
            first: s.first.as_ref().map(|p| reply_proposal(p, key)),
            prev_agg: s.prev_agg.as_ref().map(|p| reply_proposal(p, key)),
        };
        if from == self.me {
            self.after_durable(Effect::LocalReply(body));
        } else {
            self.send_gated(from, body);
        }
    }

    /// Serves contiguous decided slots from `start` up to the held prefix, with the content
    /// of their references, within half a message budget. The reply leaves once everything
    /// written so far is durable, and is sent even when empty, so its envelope's
    /// `commit_index` (the held prefix) is durable progress (a removed replica retires on it).
    pub(super) fn on_catch_up(&mut self, to: NodeId, start: Slot) {
        let iter = match self.log_state.catch_up_proposals(start) {
            CatchUpSlots::Compacted { through } => {
                self.send(to, Body::Compacted { through });
                return;
            }
            CatchUpSlots::Ready(iter) => iter,
        };
        let budget = self.cfg.as_config().max_message_bytes as usize / 2;
        let mut size = 0;
        let mut proposals = Vec::new();
        let mut content = Vec::new();
        let mut included = BTreeSet::new();
        for prop in iter {
            let mut slot_size = prop.value.len() + 64;
            let mut extra = Vec::new();
            let mut ok = true;
            for r in batch::refs(&prop.value) {
                if included.contains(&r.id) || extra.iter().any(|(id, _)| *id == r.id) {
                    continue;
                }
                let Some(bytes) = self.custody.get_checked(r) else {
                    ok = false;
                    break;
                };
                slot_size += bytes.len() + 25;
                extra.push((r.id, bytes.clone()));
            }
            if !ok {
                break;
            }
            if !proposals.is_empty() && size + slot_size > budget {
                break;
            }
            size += slot_size;
            proposals.push(prop.clone());
            for (id, bytes) in extra {
                included.insert(id);
                content.push((id, bytes));
            }
        }
        self.send_gated(to, Body::Entries { first: start, proposals, content });
    }

    /// A peer announced `slot` decided with the value under `key`.
    pub(super) fn on_decided(&mut self, from: NodeId, slot: Slot, priority: u64, key: ValueKey) {
        if self.log_state.has_decided_or_emitted(slot) {
            return;
        }
        // A majority made a value durable without this replica (`aside_at`).
        self.watch.disk_decided_elsewhere(self.now);
        // The target announced a slot it decided itself: it is busy, not stuck (`late_at`).
        // Not its answer to a request of ours (it may only have cached someone else's
        // decision).
        if from == self.target() && !self.proposers.contains_key(&slot) {
            self.watch.target_progressed(self.now);
        }
        if let Some(value) = self.resolve_decided(slot, key) {
            self.learn(slot, Proposal { priority, key, value }, false, Some(from), true);
            return;
        }
        let committed = self.log_state.committed();
        if !self.log_state.is_valid_slot(slot)
            || slot.0 < committed
            || slot.0 > committed + 4 * self.window()
            || self.unresolved.contains_key(&slot)
        {
            return;
        }
        // Tracked even far ahead: bulk catch-up stops a slot short of the peers' commit
        // index, and nothing else would ask for it. But only a near slot is asked for at
        // once; far ones usually arrive in the bulk pages first, else on the timer.
        self.unresolved.insert(slot, (from, self.now));
        if slot.0 < self.log_state.committed() + 4 * self.window() {
            self.send(from, Body::CatchUp { from: slot });
        }
    }

    /// The value a decision names: a key identifies exactly one value, so any copy this
    /// replica holds under it is the decided one.
    fn resolve_decided(&self, slot: Slot, key: ValueKey) -> Option<Bytes> {
        self.log_state
            .register_value(slot, key)
            .or_else(|| self.proposers.get(&slot).and_then(|a| a.prop.value_of(key)))
            .or_else(|| self.entries.batch_value(key))
            .or_else(|| self.custody.parked_value(slot, key))
            .cloned()
    }

    /// Asks again for decided slots still unresolved after a retransmit interval: at most
    /// one `CatchUp` per peer, from the lowest such slot, each slot's peer rotating through
    /// its members (the decider may be gone).
    pub(super) fn retry_unresolved(&mut self) {
        let log_state = &self.log_state;
        self.unresolved.retain(|s, _| !log_state.has_decided_or_emitted(*s));
        let now = self.now;
        let interval = self.cfg.retransmit_interval_ns();
        let due: Vec<(Slot, NodeId)> = self
            .unresolved
            .iter()
            .filter(|(_, (_, t))| t.after(interval) <= now)
            .map(|(s, (peer, _))| (*s, *peer))
            .collect();
        let mut asks: BTreeMap<NodeId, Slot> = BTreeMap::new();
        for (slot, peer) in due {
            let members = self.log_state.schedule().members(slot);
            let after = members.iter().position(|m| *m == peer).map_or(0, |i| i + 1);
            let next = members.iter().cycle().skip(after).take(members.len()).find(|m| **m != self.me);
            let next = next.copied().unwrap_or(peer);
            self.unresolved.insert(slot, (next, now));
            asks.entry(next).or_insert(slot);
        }
        for (peer, slot) in asks {
            self.metrics.catch_up_retries += 1;
            self.send(peer, Body::CatchUp { from: slot });
        }
    }

    pub(super) fn earliest_unresolved(&self) -> Option<Timestamp> {
        let interval = self.cfg.retransmit_interval_ns();
        self.unresolved.values().map(|(_, t)| t.after(interval)).min()
    }

    pub(super) fn learn(
        &mut self,
        slot: Slot,
        proposal: Proposal,
        broadcast: bool,
        hint: Option<NodeId>,
        defer_fetch: bool,
    ) {
        self.unresolved.remove(&slot);
        {
            let (custody, entries) = (&mut self.custody, &self.entries);
            custody.clear_parked_slot(slot, |id| entries.contains_ref(id));
        }
        if !self.log_state.can_learn(slot) {
            return;
        }
        self.metrics.slots_decided += 1;
        let refs = batch::refs(&proposal.value);
        let missing = if refs.is_empty() {
            Vec::new()
        } else if let Ok(missing) = self.pin_and_write_ref_list(&refs, slot) {
            missing
        } else {
            self.custody.evict_mismatched_refs(&refs);
            self.pin_and_write_ref_list(&refs, slot).unwrap_or_default()
        };
        self.gate.write(Record::encode_decided(slot, &proposal));
        if let Some(a) = self.proposers.remove(&slot) {
            let (custody, entries) = (&mut self.custody, &self.entries);
            custody.drop_proposer(slot, |id| entries.contains_ref(id));
            if self.entries.batch_key(a.batch).is_some_and(|k| k != proposal.key) {
                self.lost_slot(a.batch, proposal.key.origin, a.started);
            }
        }
        let origin = proposal.key.origin;
        let (priority, key) = (proposal.priority, proposal.key);
        self.log_state.learn_slot(slot, proposal);
        if !missing.is_empty() {
            let target = hint.unwrap_or(origin);
            self.custody.note_missing_slot(slot, hint, refs);
            let grace = if defer_fetch { self.fetch_grace(target) } else { 0 };
            self.fetch_refs_after(slot, target, &missing, grace);
        }
        self.advance_committed();
        self.advance_held();
        if broadcast {
            self.broadcast_decided(slot, priority, key);
        }
        // A decision is already durable at a majority of recorders, so it is applied before
        // its local record is: a replica that crashes first learns it again from peers.
        self.emit_commits();
        if !self.phase.fenced() {
            self.after_durable(Effect::DecidedDurable(slot));
        }
    }

    /// Announces `slot` decided to every known replica in the current or pending epoch.
    pub(super) fn broadcast_decided(&mut self, slot: Slot, priority: u64, key: ValueKey) {
        let body = Body::Decided { slot, priority, key };
        let mut shared: Option<crate::frame::Frame> = None;
        let mut pending: Option<NodeId> = None;
        for i in 0..self.log_state.schedule().everyone().len() {
            let peer = self.log_state.schedule().everyone()[i];
            if peer != self.me
                && let Some(prev) = pending.replace(peer)
            {
                let frame = shared.get_or_insert_with(|| self.encode_broadcast(&body)).clone();
                self.gate.send(crate::api::Outbound { to: prev, frame }, &mut self.actions);
            }
        }
        if let Some(last) = pending {
            let frame = shared.unwrap_or_else(|| self.encode_broadcast(&body));
            self.gate.send(crate::api::Outbound { to: last, frame }, &mut self.actions);
        }
    }

    /// Extends the contiguous decided prefix, feeding each newly decided slot to the leader
    /// schedule in order.
    pub(super) fn advance_committed(&mut self) {
        let direct = self.proposes_directly();
        let (me, now) = (self.me, self.now);
        let advanced = self.log_state.advance_committed(me, |slot| {
            if let Some(t) = self.window.tuner_mut() {
                t.note_decided(slot, now);
            }
        });
        let committed = self.log_state.committed();
        let outside = self.outside();
        if advanced {
            self.pacing.note_committed(now);
            self.catch_up.advanced(committed, outside);
            while self.unresolved.first_key_value().is_some_and(|(s, _)| s.0 < committed) {
                self.unresolved.pop_first();
            }
            let entries = &self.entries;
            self.custody.prune_parked_below(committed, |id| entries.contains_ref(id));
            self.prune_peer_incarnations();
        }
        if !outside {
            self.follow.stop();
        } else if let Some(interval) = self.cfg.follow_interval_ns() {
            self.follow.arm_if_idle(now, interval);
        }
        if !self.is_member() && (self.entries.has_relayed() || self.entries.waiting().is_some()) {
            self.entries.leave_epoch(self.log_state.dedup());
        }
        if direct && !self.proposes_directly() {
            self.hand_on_unstarted();
        }
        while self.seen.first_key_value().is_some_and(|(s, _)| s.0 < committed) {
            self.seen.pop_first();
        }
        if !outside {
            // Something past our prefix is decided (or a peer is ahead): keep the next slot
            // driven so a quiet cluster cannot strand us behind.
            let ahead =
                self.catch_up.ahead_of(committed) || self.log_state.has_decided_at_or_above(committed);
            if ahead {
                self.seen.entry(Slot(committed)).or_insert(now);
            }
        }
        // A decided membership change not yet in force needs the slots before it decided even
        // if nobody writes: its own epoch's members take them over like stalled slots (leader
        // first), a window at a time.
        let from = self.log_state.schedule().epoch().1;
        for slot in committed..from.min(committed + self.window()) {
            if self.log_state.schedule().members(Slot(slot)).contains(&me) {
                self.seen.entry(Slot(slot)).or_insert(now);
            }
        }
    }

    pub(super) fn emit_commits(&mut self) {
        loop {
            if let Some((slot, key, value)) = self.log_state.peek_emittable() {
                let refs = batch::refs(value);
                if !refs.is_empty() {
                    let missing = match self.custody.check_refs(&refs) {
                        Ok(missing) => missing,
                        Err(()) => self.custody.evict_mismatched_refs(&refs),
                    };
                    if !missing.is_empty() {
                        let target = self.custody.decided_hint(slot).unwrap_or(key.origin);
                        self.custody.note_missing_slot(slot, Some(target), refs);
                        let grace = self.fetch_grace(target);
                        self.fetch_refs_after(slot, target, &missing, grace);
                        break;
                    }
                }
            }
            let custody = &self.custody;
            let (slot, key, emitted) = match self
                .log_state
                .emit_next(self.me, self.incarnation, |value| Self::expand_batch(custody, value))
            {
                None => break,
                Some(Err(_)) => {
                    self.metrics.corrupt_batches += 1;
                    self.fence_inner();
                    break;
                }
                Some(Ok(ok)) => ok,
            };
            let reconfigured = !emitted.reconfigured.is_empty();
            for (epoch, from, members) in emitted.reconfigured {
                self.actions.push(Action::Reconfigured { epoch, from, members });
            }
            if reconfigured {
                self.retain_watch_peers();
            }
            self.entries.dedup_grew();
            {
                let (custody, dedup, entries) = (&mut self.custody, self.log_state.dedup(), &self.entries);
                custody.release_committed_own(dedup, |id| entries.contains_ref(id));
            }
            if let Some(p) = &mut self.placement {
                p.record_writes(self.now, &emitted.items);
            }
            let mut first_mine: Option<ProposalId> = None;
            let mut extra_mine: Vec<ProposalId> = Vec::new();
            let mut entries = Vec::with_capacity(emitted.items.len());
            for item in emitted.items {
                if item.entry.origin == self.me && item.entry.incarnation == self.incarnation {
                    if first_mine.is_none() {
                        first_mine = Some(item.entry.id);
                    } else {
                        extra_mine.push(item.entry.id);
                    }
                }
                if item.kind == Kind::App {
                    entries.push(item.entry);
                }
            }
            self.actions.push(Action::Commit { slot, entries });
            for id in first_mine.into_iter().chain(extra_mine) {
                let own = self.entries.resolved(id).map(|l| l.own);
                self.watch.forget_entry(id);
                if self.retirement.committed(id) {
                    continue;
                }
                // Placement's own move: applied or ignored, the application never sees it.
                if self.placement.as_mut().is_some_and(|p| p.on_resolved(id)) {
                    continue;
                }
                if emitted.superseded.contains(&id) {
                    if own.is_some() {
                        self.actions.push(Action::Dropped { id, reason: DropReason::Superseded });
                    }
                    continue;
                }
                if let Some(Own { since, kind, hedged, .. }) = own {
                    if kind == Kind::App
                        && let Some(p) = &mut self.placement
                    {
                        p.record_commit_latency(self.now.0.saturating_sub(since.0));
                    }
                    // A hedged entry waited out the hedge delay itself, and an entry emitted while
                    // this replica's own disk is stalled (`Stuck` / `SharedStall`) waited out that
                    // stall: learning from either would stretch `δ` and `4δ` (`aside_at`) faster
                    // than time passes.
                    let disk_stalled = self.watch.is_disk_stalled(self.now, self.hedge_delay());
                    if !hedged && !disk_stalled {
                        self.pacing.observe_commit_latency(self.now.0.saturating_sub(since.0));
                    }
                    self.actions.push(Action::Committed { id, slot });
                }
            }
            if key.origin == self.me && key.incarnation == self.incarnation {
                let (refs, batch_info) = self.entries.applied(key.seq);
                {
                    let (custody, entries) = (&mut self.custody, &self.entries);
                    custody.release_entry_refs(refs.into_iter().map(|r| r.id), |id| entries.contains_ref(id));
                }
                if let Some((weight, enqueued_at, hedge)) = batch_info
                    && !hedge
                    && weight > 0
                    && self.leads_now()
                    && self.proposes_directly()
                {
                    let residence = self.now.0.saturating_sub(enqueued_at.0);
                    let slot_rtt = self.pacing.request_rtt().unwrap_or(0);
                    if let Some(w) = self
                        .window
                        .tuner_mut()
                        .and_then(|t| t.on_slot_committed(weight, residence, slot_rtt, self.now))
                    {
                        self.apply_tuned_w(w);
                    }
                }
            }
            if self.placement.is_some() {
                self.note_placement_applied(slot);
            }
        }
    }

    /// Reports a leadership change taking effect from `applied + 1` to placement.
    pub(super) fn note_placement_applied(&mut self, applied: Slot) {
        let Some(p) = &mut self.placement else {
            return;
        };
        let Some((old, new, decided)) = self.log_state.applied_order_change(applied) else {
            return;
        };
        p.on_order_applied(self.now, self.cfg.placement_hold_ns(), old, new, decided);
    }

    fn expand_batch(custody: &super::custody::Custody, value: &Bytes) -> Result<Vec<batch::Item>, ()> {
        batch::decode_expanded(value, |r| {
            let bytes = custody.get_checked(r).ok_or(DecodeError::BadTag)?;
            batch::decode_content(bytes)
        })
        .map_err(|_| ())
    }

    pub(super) fn retain_watch_peers(&mut self) {
        let log_state = &self.log_state;
        let latest = log_state.schedule().members(Slot(log_state.schedule().epoch().1));
        self.watch.retain_peers(|id| {
            log_state.committed_members().contains(&id)
                || log_state.applied_members().contains(&id)
                || latest.contains(&id)
        });
    }
}
