//! A follower's watch on the replica it hands its entries to: when to stop waiting for it.
//!
//! A follower hands its entries to its target: the first member of the leader order it does
//! not suspect, normally the leader. An entry the target leaves uncommitted for the hedge
//! delay δ is proposed here, as before; the target is still talking, only slow. A target
//! that says nothing at all, though, is suspected, and the follower hands everything still
//! waiting to the next member instead: the deputy, the one the schedule would rotate to. A
//! deputy proposes what it is handed itself; when the deputy is this replica, it proposes its
//! own entries too, and a batch of them that loses its slot is proposed again rather than
//! handed back. One proposer at a time, so followers do not contend for slots while the
//! schedule has not rotated yet. A suspected replica that speaks is alive again, and the
//! schedule naming a new leader moves the target with it. A dead leader's own values deciding
//! (its in-flight slots, taken over by others) say nothing about whether it is alive.
//!
//! Silence is judged against R, the delay from a forward to a member's next message, kept per
//! member: a deputy may be farther than the leader. A member acknowledges forwards at once,
//! before any write (`ack_forward`), so R is about a round trip even while its disk is slow;
//! R rises at once to a slower sample and decays slowly. Once σ = max(commit latency, 2R, R +
//! the acknowledgement cooldown, `hedge_min`) passes with no word from the target since an
//! entry was forwarded to it, the target is suspected; and a slot is taken over after
//! `position · σ` instead of `(position + 1) · δ` once its leader has said nothing for σ (a
//! busy leader whose slots queue keeps talking, and is waited for). Only while σ < δ:
//! otherwise silence is no earlier a sign than the hedge delay, and the follower behaves as
//! without it. A slow target still talks and is waited for as before.
//!
//! Only who proposes, and when, changes; any replica may propose in any slot, so none of
//! this affects safety.

mod disk;
#[cfg(test)]
mod disk_tests;
mod forwards;
mod replica;
#[cfg(test)]
mod tests;

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use self::disk::{Disk, Health};
use self::forwards::Forwards;
use crate::batch::{Item, Ref};
use crate::types::{NodeId, ProposalId, Timestamp};

/// Whether this replica has stepped aside because its own disk stalled while others progress.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(in crate::replica) enum StepAside {
    #[default]
    Active,
    Aside,
}

impl StepAside {
    pub(in crate::replica) fn is_aside(self) -> bool {
        matches!(self, Self::Aside)
    }
}

/// Suspicion state of a peer member.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum Suspicion {
    #[default]
    Alive,
    Suspected {
        since: Timestamp,
    },
}

/// Per-peer liveness, commit progress, and observed reply delay.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
struct PeerState {
    suspicion: Suspicion,
    heard: Option<Timestamp>,
    committed: Option<u64>,
    /// Smoothed delay from a forward to this peer's next message (R), in nanoseconds.
    reply: Option<u64>,
}

/// Whether the current forwarding target has answered since the first forward in this run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum Asked {
    Answered,
    Waiting { since: Timestamp },
}

/// Forwarding run to a single target: start, most recent forward, and unanswered clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
struct TargetRun {
    to: NodeId,
    since: Timestamp,
    last_forward: Timestamp,
    asked: Asked,
}

/// What a replica knows about the members it hands entries to, its disk health, and forwards.
#[derive(Clone, Debug, Default)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) struct Watch {
    peers: BTreeMap<NodeId, PeerState>,
    target_run: Option<TargetRun>,
    disk: Disk,
    aside: StepAside,
    /// When the target last announced a slot it decided.
    progressed: Option<Timestamp>,
    fwd: Forwards,
}

impl Watch {
    /// First member of `order` not suspected (or `me`, or earliest-suspected if none).
    #[inline]
    pub(in crate::replica) fn first_unsuspected(&self, order: &[NodeId], me: NodeId) -> NodeId {
        order
            .iter()
            .copied()
            .find(|n| *n == me || !self.is_suspected(*n))
            .unwrap_or_else(|| order.iter().copied().min_by_key(|n| self.suspected_since(*n)).unwrap_or(me))
    }

    /// First unsuspected member after `me` in `order` (`me` if none).
    #[inline]
    pub(in crate::replica) fn next_after_me(&self, order: &[NodeId], me: NodeId) -> NodeId {
        order.iter().copied().skip_while(|n| *n != me).skip(1).find(|n| !self.is_suspected(*n)).unwrap_or(me)
    }

    #[inline]
    pub(in crate::replica) fn is_suspected(&self, node: NodeId) -> bool {
        self.suspected_since(node).is_some()
    }

    fn suspected_since(&self, node: NodeId) -> Option<Timestamp> {
        match self.peers.get(&node)?.suspicion {
            Suspicion::Alive => None,
            Suspicion::Suspected { since } => Some(since),
        }
    }

    #[cfg(test)]
    pub(in crate::replica) fn suspected_ids(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.peers
            .iter()
            .filter_map(|(&id, p)| matches!(p.suspicion, Suspicion::Suspected { .. }).then_some(id))
    }

    /// Whether `leader` has answered recently enough that a non-direct, non-deputy proposal is
    /// a hedge around a live leader rather than a takeover of a silent one (#258).
    pub(in crate::replica) fn is_leader_talking(
        &self,
        leader: NodeId,
        me: NodeId,
        now: Timestamp,
        hedge_delay: u64,
        busy_delay: u64,
    ) -> bool {
        if leader == me || self.is_suspected(leader) {
            return false;
        }
        if let Some(run) = self.target_run
            && run.to == leader
            && let Asked::Waiting { since } = run.asked
            && now.0.saturating_sub(since.0) >= hedge_delay
        {
            return false;
        }
        self.last_heard(leader).is_some_and(|h| now.0.saturating_sub(h.0) <= busy_delay)
    }

    /// Marks `target` suspected (unless it is `me`), preserving the unanswered forward time so
    /// a late reply still raises R, and clears tracked forwarded-entry ack state.
    pub(in crate::replica) fn suspect_target(&mut self, target: NodeId, me: NodeId, now: Timestamp) {
        let asked = match &mut self.target_run {
            Some(run) if run.to == target => match run.asked {
                Asked::Waiting { since } => {
                    run.asked = Asked::Answered;
                    since
                }
                Asked::Answered => now,
            },
            _ => now,
        };
        if target != me {
            self.peers.entry(target).or_default().suspicion = Suspicion::Suspected { since: asked };
        }
        self.fwd.clear_entries();
    }

    /// A message arrived from `from`: clears any suspicion and updates R when a forward or
    /// suspicion was awaiting an answer.
    pub(in crate::replica) fn heard_from(&mut self, from: NodeId, now: Timestamp, hedge_max: u64) {
        let peer = self.peers.entry(from).or_default();
        let suspected = match peer.suspicion {
            Suspicion::Suspected { since } => {
                peer.suspicion = Suspicion::Alive;
                Some(since)
            }
            Suspicion::Alive => None,
        };
        peer.heard = Some(now);
        let at = match &mut self.target_run {
            Some(run) if run.to == from => match run.asked {
                Asked::Waiting { since } => {
                    run.asked = Asked::Answered;
                    Some(since)
                }
                Asked::Answered => suspected,
            },
            _ => suspected,
        };
        if let Some(at) = at {
            let sample = now.0.saturating_sub(at.0).min(hedge_max);
            let avg = peer.reply.get_or_insert(sample);
            *avg = if sample < *avg { *avg - *avg / 8 + sample / 8 } else { sample };
        }
    }

    pub(in crate::replica) fn note_committed(&mut self, from: NodeId, committed: u64) {
        self.peers.entry(from).or_default().committed = Some(committed);
    }

    pub(in crate::replica) fn peer_committed(&self, node: NodeId) -> Option<u64> {
        self.peers.get(&node)?.committed
    }

    pub(in crate::replica) fn last_heard(&self, node: NodeId) -> Option<Timestamp> {
        self.peers.get(&node)?.heard
    }

    pub(in crate::replica) fn reply_delay(&self, node: NodeId) -> Option<u64> {
        self.peers.get(&node)?.reply
    }

    /// Records that entries were just handed to `target` at `now`.
    pub(in crate::replica) fn note_forwarded(&mut self, target: NodeId, now: Timestamp) {
        match &mut self.target_run {
            Some(run) if run.to == target => {
                run.last_forward = now;
                if matches!(run.asked, Asked::Answered) {
                    run.asked = Asked::Waiting { since: now };
                }
            }
            _ => {
                self.target_run = Some(TargetRun {
                    to: target,
                    since: now,
                    last_forward: now,
                    asked: Asked::Waiting { since: now },
                });
            }
        }
    }

    pub(in crate::replica) fn forwarded_since(&self, target: NodeId) -> Option<Timestamp> {
        self.target_run.filter(|r| r.to == target).map(|r| r.since)
    }

    pub(in crate::replica) fn last_forward_to(&self, target: NodeId) -> Option<Timestamp> {
        self.target_run.filter(|r| r.to == target).map(|r| r.last_forward)
    }

    pub(in crate::replica) fn target_progressed(&mut self, now: Timestamp) {
        self.progressed = Some(now);
    }

    pub(in crate::replica) fn progressed_after(&self, t: Timestamp) -> bool {
        self.progressed.is_some_and(|p| p > t)
    }

    pub(in crate::replica) fn forward_acked(&mut self, from: NodeId, seqs: &[u64], now: Timestamp) {
        self.fwd.acked(from, seqs, now);
    }

    pub(in crate::replica) fn is_forward_acked(&self, id: ProposalId) -> bool {
        self.fwd.is_acked(id)
    }

    pub(in crate::replica) fn oldest_forwarded_unacked(&self) -> Option<(ProposalId, Timestamp)> {
        self.fwd.oldest_unacked()
    }

    pub(in crate::replica) fn forget_entry(&mut self, id: ProposalId) {
        self.fwd.forget(id);
    }

    pub(in crate::replica) fn forget_entries(&mut self, ids: &[ProposalId]) {
        for &id in ids {
            self.fwd.forget(id);
        }
    }

    pub(in crate::replica) fn ack_delay(&self, to: NodeId) -> Option<u64> {
        self.fwd.ack_delay(to)
    }

    pub(in crate::replica) fn next_forward_resend_at(&self) -> Option<Timestamp> {
        self.fwd.due()
    }

    pub(in crate::replica) fn next_ack_due(&self) -> Option<Timestamp> {
        self.fwd.next_ack_due()
    }

    #[inline]
    pub(in crate::replica) fn disk_issued(&mut self, id: u64, now: Timestamp) {
        self.disk.issued(id, now);
    }

    #[inline]
    pub(in crate::replica) fn disk_completed(&mut self, id: u64, now: Timestamp, d: u64) {
        self.disk.completed(id, now, d);
    }

    #[inline]
    pub(in crate::replica) fn disk_decided_elsewhere(&mut self, now: Timestamp) {
        self.disk.decided_elsewhere(now);
    }

    #[inline]
    pub(in crate::replica) fn is_disk_stalled(&self, now: Timestamp, d: u64) -> bool {
        matches!(self.disk.health(now, d), Health::Stuck { .. } | Health::SharedStall { .. })
    }

    #[inline]
    pub(in crate::replica) fn is_aside(&self) -> bool {
        self.aside.is_aside()
    }

    pub(in crate::replica) fn step_aside(&self) -> StepAside {
        self.aside
    }

    /// Updates the step-aside latch; returns `true` when the phase changed.
    fn set_aside(&mut self, aside: StepAside) -> bool {
        if self.aside == aside {
            return false;
        }
        self.aside = aside;
        true
    }

    pub(in crate::replica) fn fence(&mut self) {
        self.fwd.clear();
    }

    #[cfg(any(test, quepaxa_model))]
    pub(in crate::replica) fn check_invariants(
        &self,
        forwarded: impl Iterator<Item = (ProposalId, Timestamp)>,
    ) -> Result<(), alloc::string::String> {
        self.fwd.check_invariants(forwarded)
    }

    pub(super) fn forward_sent(
        &mut self,
        to: NodeId,
        ids: Vec<ProposalId>,
        refs: Vec<Ref>,
        now: Timestamp,
        due: Timestamp,
    ) -> u64 {
        self.fwd.sent(to, ids, refs, now, due)
    }

    pub(super) fn unacked_forward_count(&self, to: NodeId) -> usize {
        self.fwd.unacked_count(to)
    }

    #[expect(clippy::too_many_arguments, reason = "bounded forward-ack coalescing forwarder")]
    pub(super) fn ack_forward_capped(
        &mut self,
        from: NodeId,
        take_seq: Option<u64>,
        now: Timestamp,
        every: u64,
        aside: StepAside,
        max_seqs: usize,
        is_known: impl FnMut(NodeId) -> bool,
    ) -> Option<Vec<u64>> {
        self.fwd.ack_forward_capped(from, take_seq, now, every, aside, max_seqs, is_known)
    }

    pub(super) fn flush_due_acks(&mut self, now: Timestamp, aside: StepAside) -> Vec<(NodeId, Vec<u64>)> {
        self.fwd.flush_due_acks(now, aside)
    }

    pub(super) fn due_resends(&self, now: Timestamp) -> Vec<u64> {
        self.fwd.due_resends(now)
    }

    pub(super) fn collect_resend_items<'a>(
        &self,
        seq: u64,
        forwarded_item: impl FnMut(ProposalId) -> Option<&'a Item>,
    ) -> Option<(NodeId, u32, Vec<Item>)> {
        self.fwd.collect_resend_items(seq, forwarded_item)
    }

    pub(super) fn drop_unacked(&mut self, seq: u64) {
        self.fwd.drop_unacked(seq);
    }

    pub(super) fn mark_resent(&mut self, seq: u64, now: Timestamp, wait: u64) -> Vec<Ref> {
        self.fwd.mark_resent(seq, now, wait)
    }

    pub(in crate::replica) fn retain_peers(&mut self, mut keep: impl FnMut(NodeId) -> bool) {
        self.peers.retain(|&id, _| keep(id));
        self.fwd.retain_peers(keep);
    }
}

#[cfg(test)]
impl Watch {
    pub(in crate::replica) fn seed_reply_delay(&mut self, node: NodeId, ns: u64) {
        self.peers.entry(node).or_default().reply = Some(ns);
    }

    pub(in crate::replica) fn clear_reply_delays(&mut self) {
        for peer in self.peers.values_mut() {
            peer.reply = None;
        }
    }

    pub(in crate::replica) fn seed_ack_delay(&mut self, node: NodeId, ns: u64) {
        self.fwd.seed_ack_delay(node, ns);
    }

    pub(in crate::replica) fn seed_heard(&mut self, node: NodeId, at: Timestamp) {
        self.peers.entry(node).or_default().heard = Some(at);
    }

    pub(in crate::replica) fn seed_suspect(&mut self, node: NodeId, at: Timestamp) {
        self.peers.entry(node).or_default().suspicion = Suspicion::Suspected { since: at };
    }

    pub(in crate::replica) fn seed_forwarded_since(&mut self, target: NodeId, since: Timestamp) {
        match &mut self.target_run {
            Some(run) if run.to == target => run.since = since,
            _ => {
                self.target_run =
                    Some(TargetRun { to: target, since, last_forward: since, asked: Asked::Answered });
            }
        }
    }

    pub(in crate::replica) fn seed_progressed(&mut self, at: Timestamp) {
        self.progressed = Some(at);
    }

    pub(in crate::replica) fn seed_aside(&mut self, aside: StepAside) {
        self.aside = aside;
    }

    pub(in crate::replica) fn last_progressed(&self) -> Option<Timestamp> {
        self.progressed
    }

    pub(in crate::replica) fn asked_target(&self) -> Option<NodeId> {
        self.target_run.filter(|r| matches!(r.asked, Asked::Waiting { .. })).map(|r| r.to)
    }

    pub(in crate::replica) fn ack_due_for(&self, from: NodeId) -> Option<Timestamp> {
        self.fwd.ack_due_for(from)
    }

    pub(in crate::replica) fn assume_usual_disk(&mut self, ns: u64) {
        self.disk.assume_usual(ns);
    }

    pub(in crate::replica) fn disk_usual(&self) -> Option<u64> {
        self.disk.usual()
    }

    pub(in crate::replica) fn disk_in_flight_ids(&self) -> Vec<u64> {
        self.disk.in_flight().collect()
    }

    pub(in crate::replica) fn disk_last_decided_elsewhere(&self) -> Timestamp {
        self.disk.last_decided_elsewhere()
    }

    pub(in crate::replica) fn is_disk_stuck(&self, now: Timestamp, d: u64) -> bool {
        matches!(self.disk.health(now, d), Health::Stuck { .. })
    }

    pub(in crate::replica) fn disk_shared_stall_since(&self, now: Timestamp, d: u64) -> Option<Timestamp> {
        match self.disk.health(now, d) {
            Health::SharedStall { since } => Some(since),
            _ => None,
        }
    }

    pub(in crate::replica) fn is_disk_writing(&self, now: Timestamp, d: u64) -> bool {
        matches!(self.disk.health(now, d), Health::Writing)
    }
}
