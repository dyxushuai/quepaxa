//! Proposer side: batching, forwarding to the leader, hedging, and driving slots.
//!
//! A replica that does not lead forwards its entries to the leader. If they are not
//! committed within the hedge delay δ (sooner if the leader is silent), it suspects the
//! leader and hands them to the next member instead, or proposes them itself when that is
//! this replica (`watch.rs`); commit-time dedup makes the occasional double inclusion
//! harmless. A slot someone else started is driven
//! by this replica after `(position + 1) · δ` without progress, so a crashed proposer
//! never leaves a gap. δ adapts to four times the smoothed commit latency of entries that
//! were not hedged, within `[hedge_min, hedge_max]`. None of these timers affects safety.

#[path = "proposing_timers.rs"]
mod timers;

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use super::custody::ForwardTarget;
use super::rules::{self, FilteredForward, RulePState};
use super::{Active, ProposerPhase, Replica};
use crate::batch::{self, Kind, Piece};
use crate::codec::{Body, WireProposal};
use crate::durable::Record;
use crate::proposal::{LEADER_PRIORITY, Proposal};
use crate::proposer::{Progress, Reply, SlotProposer};
use crate::types::{MAX_STEP, NodeId, Slot, Timestamp};

pub(super) struct RecordReplyMsg {
    pub slot: Slot,
    pub req_incarnation: u64,
    pub req_step: u32,
    pub step: u32,
    pub first: Option<WireProposal>,
    pub prev_agg: Option<WireProposal>,
}

impl Replica {
    pub(super) fn on_reply(&mut self, from: NodeId, msg: RecordReplyMsg) {
        let RecordReplyMsg { slot, req_incarnation, req_step, step, first, prev_agg } = msg;
        if req_incarnation != self.incarnation {
            return;
        }
        // A recorder never reports a step below the request's; huge steps are malformed.
        if step < req_step || step > MAX_STEP {
            self.metrics.messages_rejected += 1;
            return;
        }
        let Some(active) = self.proposers.get_mut(&slot) else { return };
        if req_step != active.prop.step() {
            return;
        }
        let (sent_at, resent) = (active.sent_at(), active.prop.was_resent());
        let Some(request) = active.prop.request_for(from) else { return };
        let req_key = request.key;
        let resolve = |w: Option<WireProposal>| w.map(|w| w.resolve(request).ok_or(())).transpose();
        let (Ok(first), Ok(prev_agg)) = (resolve(first), resolve(prev_agg)) else {
            self.metrics.messages_rejected += 1;
            return;
        };
        for p in first.iter().chain(prev_agg.iter()) {
            // Only record foreign candidate holders: the proposer already holds its own
            // working request's content (rule P), so the uncontended path never allocates.
            if p.key != req_key {
                active.holders.insert(p.key, from);
            }
        }
        match active.prop.on_reply(from, Reply { req_step, step, first, prev_agg }, &mut self.rng) {
            Progress::Waiting => {}
            Progress::Advanced => {
                let adopted = active.prop.working().key;
                active.holder = active.holders.get(&adopted).copied();
                active.holders.clear();
                self.send_requests(slot, false);
            }
            Progress::Decided(p) => {
                if req_step == 4 && p.priority == LEADER_PRIORITY {
                    self.metrics.fast_path_decisions += 1;
                }
                // The first step is the slot's first: never resent, the decision answers the
                // one copy of each request, so the sample is a true round trip; if resent,
                // the time since the last copy is a lower bound that only raises the estimate.
                if req_step == 4
                    && let Some(sent_at) = sent_at
                {
                    self.note_request_rtt(self.now.0.saturating_sub(sent_at.0), resent);
                }
                self.log_state.record_decided_step(slot, &p, req_step);
                self.learn(slot, p, true, Some(from), true);
            }
        }
    }

    /// Sends the current step's unanswered requests; `resend` skips the local recorder,
    /// whose delivery is reliable. Resends back off (`resend_wait`); a new step starts from
    /// the floor again. Rule P (#172): holds back record requests until this replica holds
    /// every data batch referenced by the proposer's working value.
    pub(super) fn send_requests(&mut self, slot: Slot, resend: bool) {
        let Some((refs, holder)) = self.proposers.get(&slot).map(|a| {
            let w = a.prop.working();
            (batch::refs(&w.value), a.holder.unwrap_or(w.key.origin))
        }) else {
            return;
        };
        match rules::check_rule_p(&mut self.custody, slot, &refs, |id| self.entries.contains_ref(id)) {
            RulePState::LostSlot => {
                if let Some(a) = self.proposers.remove(&slot) {
                    self.lost_slot(a.batch, self.me, a.started);
                }
                return;
            }
            RulePState::WaitingContent(missing) => {
                if let Some(a) = self.proposers.get_mut(&slot) {
                    a.phase = ProposerPhase::WaitingContent;
                }
                self.fetch_refs(slot, holder, &missing);
                return;
            }
            RulePState::Ready => {}
        }
        let (me, now, h_ready) = (self.me, self.now, self.reservation.covers(slot));
        let resent = resend.then(|| self.proposers.get_mut(&slot).map(|a| a.prop.resent())).flatten();
        let wait = self.resend_wait(resent);
        let Some(a) = self.proposers.get_mut(&slot) else { return };
        a.phase = ProposerPhase::Requesting { sent_at: now, resend_at: now.after(wait) };
        let step = a.prop.step();
        let first = a.prop.requests().find(|(j, _)| !(resend && *j == me));
        let same = first.is_some_and(|(_, p0)| {
            a.prop.requests().filter(|(j, _)| !(resend && *j == me)).all(|(j, p)| {
                (!step.is_multiple_of(4) || j == me || (step == 4 && p.priority == LEADER_PRIORITY))
                    && p.priority == p0.priority
                    && p.key == p0.key
            })
        });
        if same && let Some((_, first_p)) = first {
            let proposal = first_p.clone();
            let mut stack_peers = [NodeId(0); 8];
            let mut stack_len = 0usize;
            let mut heap_peers = Vec::new();
            for (j, _) in a.prop.requests().filter(|(j, _)| !(resend && *j == me)) {
                if stack_len < stack_peers.len() && heap_peers.is_empty() {
                    stack_peers[stack_len] = j;
                    stack_len += 1;
                } else {
                    if heap_peers.is_empty() {
                        heap_peers.extend_from_slice(&stack_peers[..stack_len]);
                    }
                    heap_peers.push(j);
                }
            }
            let peers: &[NodeId] =
                if heap_peers.is_empty() { &stack_peers[..stack_len] } else { &heap_peers };
            let gate = step == 4 && proposal.priority == LEADER_PRIORITY && !h_ready;
            let body = Body::RecordRequest { slot, step, proposal };
            if !gate {
                return self.broadcast(peers.iter().copied(), body);
            }
            let has_me = peers.contains(&me);
            self.hold_broadcast(peers.iter().copied().filter(|&j| j != me), &body);
            if has_me {
                self.send(me, body);
            }
            return;
        }
        let reqs: Vec<(NodeId, Proposal)> =
            a.prop.requests().filter(|(j, _)| !(resend && *j == me)).map(|(j, p)| (j, p.clone())).collect();
        for (j, proposal) in reqs {
            // The leader's own top-priority proposal (only ever sent at the first step) may
            // leave only once its reservation is durable; later phases may forward it freely.
            let gate = step == 4 && proposal.priority == LEADER_PRIORITY && !h_ready && j != me;
            let body = Body::RecordRequest { slot, step, proposal };
            if gate {
                self.gate.hold(self.encode(j, body));
            } else {
                self.send(j, body);
            }
        }
    }

    pub(super) fn leads_now(&self) -> bool {
        self.log_state.leads_now(self.me)
    }

    /// A batch of entries (or references) a follower handed to this replica: as the leader,
    /// or as the deputy of a leader that follower suspects (`watch.rs`), which proposes them
    /// itself.
    ///
    /// Every forward taken is acknowledged by its number (`forwards.rs`). Inline entries
    /// already committed are dropped: a forward sent again may carry some.
    pub(in crate::replica) fn forward_to_pending(&self, from: NodeId) -> bool {
        // Stepped aside, this replica hands them on (`watch.rs`); so it does for a follower
        // that has not yet seen this replica stop leading, whose entries belong to the new
        // leader, not to a deputy.
        let lagging = self
            .watch
            .peer_committed(from)
            .is_some_and(|c| self.log_state.schedule().routing_order(Slot(c))[0] == self.me);
        self.proposes_directly() || self.watch.is_aside() || lagging || !self.is_member()
    }

    pub(super) fn on_forward(&mut self, from: NodeId, seq: u64, bytes: &bytes::Bytes) {
        let Ok(raw_pieces) = batch::decode_pieces(bytes) else {
            self.metrics.messages_rejected += 1;
            return;
        };
        let Ok(FilteredForward { pieces, missing, refs }) =
            rules::filter_forward_pieces(raw_pieces, self.log_state.dedup(), &mut self.custody)
        else {
            self.metrics.messages_rejected += 1;
            return;
        };
        let to_pending = self.forward_to_pending(from);
        if !missing.is_empty() {
            // Do not let a forward referencing missing data enter `entries` (if its origin
            // crashed before anyone received `Data`, it could otherwise poison a local batch
            // and wedge a slot). Stage it briefly while fetching from `from`.
            let target = if to_pending { ForwardTarget::Pending } else { ForwardTarget::Relayed };
            self.stage_forward(from, seq, target, pieces, &missing);
            return;
        }
        let cap = self.forward_cap();
        let bcap = self.forward_bytes_cap();
        if self.entries.received_capped(pieces, to_pending, cap, bcap, self.now) {
            for id in refs {
                self.custody.keep_entry_ref(id);
            }
            self.took_forward(from, seq);
        }
    }

    pub(super) fn forward_cap(&self) -> usize {
        (self.cfg.as_config().max_outstanding_proposals as usize)
            .saturating_mul(self.log_state.committed_members().len())
    }

    pub(super) fn forward_bytes_cap(&self) -> usize {
        self.cfg.as_config().outstanding_bytes_cap()
    }

    /// Starts as many slots as the window allows, after handing entries to the target if
    /// this replica does not propose them itself.
    pub(super) fn drive(&mut self) {
        if self.phase.fenced() {
            return;
        }
        self.check_aside();
        // Fixed for this call: starting slots changes neither suspicions nor the disk.
        let direct = self.proposes_directly();
        self.forward_pending(direct);
        // Batches whose entries all committed elsewhere are dead weight.
        let pruned_refs = {
            let (custody, dedup) = (&self.custody, self.log_state.dedup());
            self.entries.prune(dedup, |r| custody.ref_all_committed(dedup, r))
        };
        {
            let (custody, entries) = (&mut self.custody, &self.entries);
            custody.release_entry_refs(pruned_refs, |id| entries.contains_ref(id));
        }
        // Hedging around a target that still talks: one slot at a time, or the hedges contend
        // with its slots and stretch a slowdown they were meant to cover. Entries other
        // followers handed here (as their deputy) are not hedges.
        let as_leader = self.leads_now() && direct;
        let deputy = self.entries.deputy();
        let mut cap = if direct || deputy { self.driving_window(as_leader) } else { 1 };
        let batch = if !direct && !deputy && self.leader_talking() {
            crate::schedule::BatchKind::Hedged
        } else {
            crate::schedule::BatchKind::Normal
        };
        while (self.proposers.len() as u64) < cap {
            // Nothing to propose: skip the search for a slot, which probes the log per slot
            // and ran on every input.
            if !self.entries.proposable(direct) {
                break;
            }
            if as_leader && self.slot_pace_at().is_some() {
                break;
            }
            // A batch is cut only for a slot it can take: one cut and left waiting would be
            // proposed later in someone else's slots.
            let Some(slot) = self.free_slot() else { break };
            let max = self.cfg.as_config().max_batch_bytes as usize;
            let (seq, saturated) = match self.entries.waiting() {
                Some(seq) => (seq, false),
                None => {
                    let (cut, saturated, skipped_refs) = {
                        let (custody, dedup) = (&self.custody, self.log_state.dedup());
                        self.entries
                            .cut(direct, batch, max, self.now, dedup, |r| custody.ref_all_committed(dedup, r))
                    };
                    {
                        let (custody, entries) = (&mut self.custody, &self.entries);
                        custody.release_entry_refs(skipped_refs, |id| entries.contains_ref(id));
                    }
                    let Some(seq) = cut else { break };
                    (seq, saturated)
                }
            };
            self.next_alloc = slot.0 + 1;
            self.start(slot, seq);
            if saturated
                && direct
                && batch == crate::schedule::BatchKind::Normal
                && (self.proposers.len() as u64) >= cap
                && let Some(w) = self.window.tuner_mut().and_then(|t| t.on_saturated(self.now))
            {
                self.apply_tuned_w(w);
                cap = self.driving_window(as_leader);
            }
        }
    }

    /// Hands what is pending to the target, unless this replica proposes it `direct`ly.
    /// Application chunks larger than `inline_batch_bytes` go to every member as `Data`, and
    /// travel in `Forward` as compact `Ref` items; control entries stay inline.
    fn forward_pending(&mut self, direct: bool) {
        let cfg = self.cfg.as_config();
        let max = cfg.max_batch_bytes as usize;
        if !direct && self.forward_flush_at().is_some() && !self.entries.pending_urgent(max) {
            return;
        }
        let pieces = self.entries.route(direct, self.now, self.log_state.dedup());
        if pieces.is_empty() {
            return;
        }
        let routed_refs: Vec<_> =
            pieces.iter().filter_map(|p| if let Piece::Ref(r) = *p { Some(r.id) } else { None }).collect();
        let leader = self.target();
        self.watch.note_forwarded(leader, self.now);
        let (me, inc, inline_bytes) = (self.me, self.incarnation, cfg.inline_batch_bytes);
        let own_ids = |ps: &[Piece]| -> Vec<_> {
            ps.iter()
                .filter_map(|p| match p {
                    Piece::Entry(i) if i.entry.origin == me && i.entry.incarnation == inc => Some(i.entry.id),
                    _ => None,
                })
                .collect()
        };
        let mut chunk = batch::PieceBuilder::new(max);
        let flush_inline = |this: &mut Self, chunk: &mut batch::PieceBuilder| {
            if !chunk.is_empty() {
                let ps = chunk.take();
                let ids = own_ids(&ps);
                this.send_forward(leader, &ps, ids, Vec::new());
            }
        };
        if inline_bytes as usize >= max || !self.is_member() {
            for p in pieces {
                if !chunk.fits(&p) {
                    flush_inline(self, &mut chunk);
                }
                chunk.push(p);
            }
        } else {
            let mut apps = batch::Builder::new(max);
            let flush_apps = |this: &mut Self, apps: &mut batch::Builder, chunk: &mut batch::PieceBuilder| {
                if apps.is_empty() {
                    return;
                }
                let items = apps.take();
                let ids: Vec<_> = items
                    .iter()
                    .filter(|i| i.entry.origin == me && i.entry.incarnation == inc)
                    .map(|i| i.entry.id)
                    .collect();
                let disseminated = this.disseminate_chunk(items);
                if let [Piece::Ref(r)] = disseminated.as_slice() {
                    flush_inline(this, chunk);
                    this.send_forward(leader, &disseminated, ids, alloc::vec![*r]);
                } else {
                    for p in disseminated {
                        if !chunk.fits(&p) {
                            flush_inline(this, chunk);
                        }
                        chunk.push(p);
                    }
                }
            };
            for p in pieces {
                match p {
                    Piece::Entry(e) if e.kind == Kind::App => {
                        if !apps.fits(&e) {
                            flush_apps(self, &mut apps, &mut chunk);
                        }
                        apps.push(e);
                    }
                    other => {
                        flush_apps(self, &mut apps, &mut chunk);
                        if !chunk.fits(&other) {
                            flush_inline(self, &mut chunk);
                        }
                        chunk.push(other);
                    }
                }
            }
            flush_apps(self, &mut apps, &mut chunk);
        }
        flush_inline(self, &mut chunk);
        let (custody, entries) = (&mut self.custody, &self.entries);
        custody.release_entry_refs(routed_refs, |id| entries.contains_ref(id));
    }

    /// No longer the leader (an order change took effect): the entries of batches not yet in
    /// a slot go to the new leader, instead of being proposed later in its slots.
    pub(super) fn hand_on_unstarted(&mut self) {
        self.entries.lost_lead(self.log_state.dedup());
        self.pacing.clear_slot_started();
        self.window.reset_on_lost_lead(self.now);
    }

    /// A local batch lost its slot. The leader, or a follower that suspects it (`watch.rs`),
    /// proposes it again in another slot; any other follower hands its own entries back to the
    /// leader, since a follower's proposal loses to a live leader's in slot after slot, and
    /// hedges them again only if the leader stays silent. Entries another follower handed
    /// here are proposed again here: that follower judged the leader, this one may not have.
    /// Not when the slot went to the target's own value and the target has decided a slot
    /// itself since the batch was proposed (`watch.progressed`): it is alive, and handed them
    /// here only by stepping aside for a moment; proposed here they would lose to it slot
    /// after slot as well.
    pub(super) fn lost_slot(&mut self, seq: u64, winner: NodeId, started: Timestamp) {
        if self.proposes_directly() {
            self.entries.lost_slot_kept(seq);
            if let Some(w) = self.window.tuner_mut().and_then(|t| t.on_distress(self.now)) {
                self.apply_tuned_w(w);
            }
            return;
        }
        let deciding = (winner == self.target() && self.watch.progressed_after(started)) || !self.is_member();
        let refs = self.entries.lost_slot(seq, deciding, self.log_state.dedup());
        let (custody, entries) = (&mut self.custody, &self.entries);
        custody.release_entry_refs(refs.into_iter().map(|r| r.id), |id| entries.contains_ref(id));
    }

    /// The next slot in the window this replica may start. The leader proposing its own and
    /// forwarded entries stops at the first slot another member leads (an order change
    /// taking effect): proposed there, they would decide in the new leader's slots, and
    /// miss-based rotation would count them against it. Past that slot it is no longer the
    /// leader and hands the entries on.
    fn free_slot(&self) -> Option<Slot> {
        let as_leader = self.leads_now() && self.proposes_directly();
        let committed = self.log_state.committed();
        let end = (committed + self.driving_window(as_leader)).min(crate::types::MAX_NEXT_SLOT);
        // Skip slots already decided by a peer: proposing there loses the slot, re-queues the
        // batch, and blasts RecordRequests across the whole handover window during catch-up.
        let mut s = self.next_alloc.max(committed).max(self.catch_up.ahead());
        while s < end {
            let slot = Slot(s);
            if as_leader && self.log_state.schedule().leader(slot) != self.me {
                return None;
            }
            if !self.log_state.schedule().members(slot).contains(&self.me) {
                s += 1;
                continue;
            }
            if !self.log_state.is_slot_occupied(slot) && !self.proposers.contains_key(&slot) {
                return Some(slot);
            }
            s += 1;
        }
        None
    }

    fn start(&mut self, slot: Slot, seq: u64) {
        let Some((key, value)) = self.entries.start(seq, slot) else { return };
        let proposal = Proposal { priority: 0, key, value };
        let (leader, role) = rules::proposer_role(
            self.log_state.schedule().leader(slot) == self.me,
            self.reservation.may_lead(slot),
            self.log_state.is_slot_occupied(slot),
        );
        if leader && let Some(through) = self.reservation.extend(slot, 4 * self.window()) {
            self.gate.write(Record::Reservation { through: Slot(through) }.encode());
            self.after_durable(super::Effect::ReservationDurable(through));
        }
        // The slot's epoch is fixed: it was decided at least `LAG` slots before any slot we drive.
        let recorders = self.log_state.schedule().members(slot).to_vec();
        let prop = SlotProposer::new(recorders, role, proposal, &mut self.rng);
        self.proposers.insert(
            slot,
            Active {
                prop,
                batch: seq,
                phase: ProposerPhase::WaitingContent,
                started: self.now,
                holder: None,
                holders: BTreeMap::new(),
            },
        );
        if self.leads_now() && self.proposes_directly() {
            self.pacing.note_slot_started(self.now);
        }
        self.send_requests(slot, false);
    }
}
