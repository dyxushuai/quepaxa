//! Replica hooks over [`Watch`]: target selection, suspicion, hedging, forwarding, and
//! step-aside coordination.

use alloc::vec::Vec;

use super::StepAside;
use super::disk::Health;
use super::forwards::Forwards;
use crate::batch::{self, Piece, Ref};
use crate::codec::Body;
use crate::replica::Replica;
use crate::types::{NodeId, ProposalId, Slot, Timestamp};

impl Replica {
    /// Who this replica hands its entries to: the first member of the leader order it does
    /// not suspect (itself when it comes first, or the next unsuspected member if stepped aside).
    pub(in crate::replica) fn target(&self) -> NodeId {
        let first = self.first_unsuspected();
        if first == self.me && self.stepped_aside() { self.next_after_me() } else { first }
    }

    fn first_unsuspected(&self) -> NodeId {
        let order = self.log_state.committed_routing_order();
        self.watch.first_unsuspected(order, self.me)
    }

    fn next_after_me(&self) -> NodeId {
        let order = self.log_state.committed_routing_order();
        self.watch.next_after_me(order, self.me)
    }

    /// When this replica, if others hand it their entries, steps aside: once a write has
    /// waited on its disk for 4δ (at most `hedge_max`, and at least four usual write times),
    /// if another replica has decided a slot since it was issued.
    pub(in crate::replica) fn aside_at(&self) -> Option<Timestamp> {
        if self.first_unsuspected() != self.me || self.next_after_me() == self.me {
            return None;
        }
        self.watch.disk.alone_at(self.busy_delay())
    }

    /// 4δ, at most `hedge_max`, at least δ.
    fn busy_delay(&self) -> u64 {
        let d = self.hedge_delay();
        d.saturating_mul(4).min(self.cfg.hedge_max_ns()).max(d)
    }

    pub(in crate::replica) fn stepped_aside(&self) -> bool {
        self.aside_at().is_some_and(|t| t <= self.now)
    }

    fn current_step_aside(&self) -> StepAside {
        if self.stepped_aside() { StepAside::Aside } else { StepAside::Active }
    }

    /// On stepping aside, hands the entries of every local batch not yet decided to the
    /// next member (a batch already in a slot stays there too: whichever copy is decided
    /// first commits, the other is filtered as a duplicate).
    pub(in crate::replica) fn check_aside(&mut self) {
        let aside = self.current_step_aside();
        if !self.watch.set_aside(aside) || !aside.is_aside() {
            return;
        }
        self.metrics.stepped_aside += 1;
        self.entries.step_aside(self.log_state.dedup());
    }

    /// Whether this replica proposes its own entries itself.
    pub(in crate::replica) fn proposes_directly(&self) -> bool {
        self.target() == self.me
    }

    /// Whether the current leader has answered recently enough that a non-direct, non-deputy
    /// proposal is a hedge around a live leader rather than a takeover of a silent one (#258).
    pub(in crate::replica) fn leader_talking(&self) -> bool {
        let leader = self.log_state.committed_routing_order()[0];
        self.watch.is_leader_talking(leader, self.me, self.now, self.hedge_delay(), self.busy_delay())
    }

    /// An entry handed over stayed uncommitted: suspect the target and hand everything still
    /// waiting to the next member (or propose it here, if the target is now this replica).
    pub(in crate::replica) fn suspect_target(&mut self) {
        let target = self.target();
        self.watch.suspect_target(target, self.me, self.now);
        if target != self.me {
            self.metrics.suspicions += 1;
        }
        self.metrics.hedged += self.entries.suspect();
    }

    /// A message arrived from `from`: a suspected member that speaks is alive, and its
    /// delayed reply still updates R.
    pub(in crate::replica) fn heard_from(&mut self, from: NodeId) {
        self.watch.heard_from(from, self.now, self.cfg.hedge_max_ns());
    }

    /// How long a follower coalesces subsequent forwards to `target` after sending one.
    pub(in crate::replica) fn forward_coalesce(&self, target: NodeId) -> u64 {
        let cap = self.ack_every() / 2;
        let ack_net = self.watch.ack_delay(target).map(|d| d.saturating_sub(self.ack_every()));
        let rtt = ack_net.max(self.watch.reply_delay(target));
        if let Some(r) = rtt {
            return (r / 8).min(cap);
        }
        let cfg = self.cfg.as_config();
        if self.watch.unacked_forward_count(target) >= 2
            && cfg.inline_batch_bytes < cfg.max_batch_bytes
            && self.entries.pending_exceeds(cfg.inline_batch_bytes as usize)
        {
            return cap;
        }
        0
    }

    /// When held follower entries should flush to the target, if coalescing holds them.
    pub(in crate::replica) fn forward_flush_at(&self) -> Option<Timestamp> {
        if self.proposes_directly() || !self.entries.has_pending() {
            return None;
        }
        let target = self.target();
        let wait = self.forward_coalesce(target);
        if wait == 0 {
            return None;
        }
        let at = self.watch.last_forward_to(target)?;
        Some(at.after(wait)).filter(|&due| self.now < due)
    }

    /// How long a forward may wait for its acknowledgement after an earlier one was sent.
    pub(in crate::replica) fn ack_every(&self) -> u64 {
        self.cfg.retransmit_interval_ns() / 8
    }

    fn send_forward_acks(&mut self, to: NodeId, seqs: Vec<u64>) {
        let cap = crate::codec::max_forward_ack_seqs(self.cfg.as_config().max_message_bytes).max(1);
        if seqs.len() <= cap {
            self.send(to, Body::ForwardAck { seqs });
            return;
        }
        for chunk in seqs.chunks(cap) {
            self.send(to, Body::ForwardAck { seqs: chunk.to_vec() });
        }
    }

    /// Acknowledges any taken forwards from `from` (or schedules coalescing) without waiting
    /// on the disk.
    pub(in crate::replica) fn ack_forward(&mut self, from: NodeId) {
        self.ack_forward_seq(from, None);
    }

    /// Marks forward `seq` from `from` taken and acknowledges it according to cooldown.
    pub(in crate::replica) fn took_forward(&mut self, from: NodeId, seq: u64) {
        self.ack_forward_seq(from, Some(seq));
    }

    fn ack_forward_seq(&mut self, from: NodeId, take_seq: Option<u64>) {
        let aside = self.current_step_aside();
        let max_seqs = crate::codec::max_forward_ack_seqs(self.cfg.as_config().max_message_bytes).max(1);
        let log_state = &self.log_state;
        if let Some(seqs) =
            self.watch.ack_forward_capped(from, take_seq, self.now, self.ack_every(), aside, max_seqs, |id| {
                log_state.schedule().knows(id) || log_state.applied_knows(id)
            })
        {
            self.send_forward_acks(from, seqs);
        }
    }

    /// Flushes any coalesced forward acknowledgements whose cooldown has elapsed.
    pub(in crate::replica) fn flush_due_forward_acks(&mut self) {
        let aside = self.current_step_aside();
        for (node, seqs) in self.watch.flush_due_acks(self.now, aside) {
            self.send_forward_acks(node, seqs);
        }
    }

    /// How long to wait for `to` to acknowledge a forward before sending it again, after
    /// `resent` earlier resends (`None`: a first send).
    pub(in crate::replica) fn forward_wait(&self, to: NodeId, resent: Option<u32>) -> u64 {
        let (retransmit, cap) = (self.cfg.retransmit_interval_ns(), self.cfg.hedge_max_ns());
        let floor = self
            .watch
            .ack_delay(to)
            .map_or(cap, |d| d.saturating_mul(2).max(d.saturating_add(self.ack_every())).max(retransmit));
        let wait = resent.map_or(floor, |k| floor.saturating_mul(1 << (k.min(31) + 1)));
        wait.min(cap.max(floor))
    }

    /// Sends `pieces` to `to` as one forward, tracking `own_ids` (and any originated `refs`)
    /// until acknowledged.
    pub(in crate::replica) fn send_forward(
        &mut self,
        to: NodeId,
        pieces: &[Piece],
        own_ids: Vec<ProposalId>,
        refs: Vec<Ref>,
    ) {
        let (now, due) = (self.now, self.now.after(self.forward_wait(to, None)));
        let seq = self.watch.forward_sent(to, own_ids, refs, now, due);
        self.send(to, Body::Forward { seq, batch: batch::encode_pieces(pieces) });
        self.metrics.forwarded += 1;
    }

    /// Sends again every forward left unacknowledged past its time, with the entries still
    /// waiting on it; one whose entries all moved on, or whose target is no longer this
    /// replica's, is dropped.
    pub(in crate::replica) fn resend_forwards(&mut self) {
        let now = self.now;
        let due = self.watch.due_resends(now);
        let target = (!self.proposes_directly()).then(|| self.target());
        for seq in due {
            let Some((to, resends, items)) =
                self.watch.collect_resend_items(seq, |id| self.entries.forwarded_item(id))
            else {
                continue;
            };
            if items.is_empty() || target != Some(to) {
                self.watch.drop_unacked(seq);
                continue;
            }
            let wait = self.forward_wait(to, Some(resends));
            let refs = self.watch.mark_resent(seq, now, wait);
            let batch = Forwards::encode_resend(refs, &items, |r| self.custody.check_ref(r).is_ok());
            self.metrics.forward_resends += 1;
            self.metrics.forward_resent_bytes += batch.len() as u64;
            self.send(to, Body::Forward { seq, batch });
        }
    }

    /// σ for `node`, once the commit latency and its R have been observed, and only while it
    /// is shorter than δ.
    pub(in crate::replica) fn silence_wait(&self, node: NodeId) -> Option<u64> {
        let (latency, reply) = (self.pacing.commit_latency()?, self.watch.reply_delay(node)?);
        let answer = reply.saturating_mul(2).max(reply.saturating_add(self.ack_every()));
        let sigma = latency.max(answer).max(self.cfg.hedge_min_ns());
        (sigma < self.hedge_delay()).then_some(sigma)
    }

    #[cfg(any(test, debug_assertions))]
    fn silent_since(&self, node: NodeId, t: Timestamp) -> bool {
        self.watch.last_heard(node).is_none_or(|h| h <= t)
    }

    #[cfg(any(test, debug_assertions))]
    pub(in crate::replica) fn silent_at(&self, at: Timestamp) -> Option<Timestamp> {
        let target = self.target();
        let since = self.watch.forwarded_since(target)?;
        let at = at.max(since);
        let sigma = self.silence_wait(target)?;
        self.silent_since(target, at).then(|| at.after(sigma))
    }

    /// When an entry forwarded at `at` is hedged although its target talks.
    pub(in crate::replica) fn late(&self, at: Timestamp, acked: bool) -> Option<(Timestamp, bool)> {
        let d = self.hedge_delay();
        let resumed = self.watch.disk.resumed();
        let busy = self.watch.progressed.filter(|&p| p > at);
        let from = if acked { busy.unwrap_or(at) } else { at };
        let wait = if busy.is_some() { self.busy_delay() } else { d };
        let unbounded = from.max(resumed).after(wait);
        let bound = at.max(resumed).after(self.cfg.hedge_max_ns().saturating_mul(4));
        let late = unbounded.min(bound);
        let held = !self.watch.is_aside()
            && self.is_member()
            && matches!(self.watch.disk.health(self.now, d), Health::SharedStall { since } if since <= late);
        (!held).then_some((late, bound < unbounded))
    }

    #[cfg(test)]
    pub(in crate::replica) fn late_at(&self, at: Timestamp, acked: bool) -> Option<Timestamp> {
        self.late(at, acked).map(|(t, _)| t)
    }

    pub(in crate::replica) fn lateness(&self, id: ProposalId, at: Timestamp) -> Option<(Timestamp, bool)> {
        self.late(at, self.watch.is_forward_acked(id))
    }

    #[cfg(any(test, debug_assertions))]
    pub(in crate::replica) fn hedge_at(&self, id: ProposalId, at: Timestamp) -> Option<Timestamp> {
        let (late, silent) = (self.lateness(id, at).map(|(t, _)| t), self.silent_at(at));
        late.into_iter().chain(silent).min()
    }

    /// Earliest `silent_at` across all forwarded own entries, in O(log P).
    pub(in crate::replica) fn earliest_silent_at(&self) -> Option<Timestamp> {
        let target = self.target();
        let since = self.watch.forwarded_since(target)?;
        let sigma = self.silence_wait(target)?;
        let min_at = self.watch.last_heard(target).filter(|&h| h > since);
        let (_, at) = match min_at {
            Some(h) => self.entries.earliest_forwarded_since(h)?,
            None => self.entries.oldest_forwarded()?,
        };
        Some(at.max(since).after(sigma))
    }

    /// Earliest `lateness` deadline across all forwarded own entries without an O(P) full scan.
    pub(in crate::replica) fn earliest_forwarded_late_at(&self) -> Option<Timestamp> {
        let (min_id, min_at) = self.entries.oldest_forwarded()?;
        let mut earliest: Option<Timestamp> = None;
        let mut consider = |t: Option<Timestamp>| {
            if let Some(ts) = t {
                earliest = Some(earliest.map_or(ts, |cur| cur.min(ts)));
            }
        };
        let Some(progressed) = self.watch.progressed else {
            return self.late(min_at, false).map(|(t, _)| t);
        };
        if min_at >= progressed {
            consider(self.late(min_at, false).map(|(t, _)| t));
        } else {
            if let Some((_, s1_at)) = self.entries.earliest_forwarded_since(progressed) {
                consider(self.late(s1_at, false).map(|(t, _)| t));
            }
            if !self.watch.is_forward_acked(min_id) {
                consider(self.late(min_at, false).map(|(t, _)| t));
            } else {
                consider(self.late(min_at, true).map(|(t, _)| t));
                if let Some((_, unacked_at)) = self.watch.oldest_forwarded_unacked()
                    && unacked_at < progressed
                {
                    consider(self.late(unacked_at, false).map(|(t, _)| t));
                }
            }
        }
        earliest
    }

    /// Earliest `hedge_at` across all forwarded own entries without an O(P) full scan.
    pub(in crate::replica) fn earliest_forwarded_hedge_at(&self) -> Option<Timestamp> {
        let earliest = match (self.earliest_silent_at(), self.earliest_forwarded_late_at()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        #[cfg(debug_assertions)]
        if self.entries.forwarded_len() <= 64 {
            let expected = self.entries.forwarded_since().filter_map(|(id, at)| self.hedge_at(id, at)).min();
            debug_assert_eq!(earliest, expected, "earliest_forwarded_hedge_at diverged from scan");
        }
        earliest
    }

    /// When to take over `slot`, seen at `seen`, from whoever started it.
    pub(in crate::replica) fn takeover_at(&self, slot: Slot, seen: Timestamp) -> Timestamp {
        let position = self.log_state.schedule().position(self.me, slot);
        let leader = self.log_state.schedule().leader(slot);
        let usual = seen.after((position + 1).saturating_mul(self.hedge_delay()));
        match self.silence_wait(leader) {
            Some(sigma) if leader != self.me => {
                let silent = self.watch.last_heard(leader).map_or(seen, |h| h.max(seen)).after(sigma);
                seen.after(position.max(1).saturating_mul(sigma)).max(silent).min(usual)
            }
            _ => usual,
        }
    }
}
