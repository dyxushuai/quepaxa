//! Proposer timers, RTT/backoff tracking, slot pacing, and stalled-slot takeover.

use alloc::vec::Vec;

use crate::batch::Kind;
use crate::replica::{Replica, placement};
use crate::types::{Slot, Timestamp};

impl Replica {
    /// Rises at once to a slower sample and decays by an eighth toward a faster one, as R
    /// does (`watch.rs`): a link that starts queueing is followed at once. A resent slot's
    /// decision may answer either copy, so the time since the last copy only raises the
    /// estimate (or sets it if it already exceeds half the floor), never pulls it down:
    /// otherwise a link whose round trip crosses `retransmit_interval` resends every slot
    /// and never gets a clean sample to raise the floor (#231).
    pub(in crate::replica) fn note_request_rtt(&mut self, sample: u64, resent: bool) {
        self.request_rtt_seeded = false;
        let sample = sample.min(self.cfg.hedge_max);
        match self.request_rtt {
            Some(avg) if sample >= avg => self.request_rtt = Some(sample),
            Some(avg) if !resent => self.request_rtt = Some(avg - avg / 8 + sample / 8),
            Some(_) => {}
            None if !resent || sample.saturating_mul(2) > self.cfg.retransmit_interval => {
                self.request_rtt = Some(sample);
            }
            None => {}
        }
    }

    /// How long to wait for an answer before sending again, after `resent` earlier resends
    /// (`None`: a first send). Each resend waits twice as long as the one before, from the
    /// floor up to `hedge_max` (or the floor, if that is longer) (#231). The floor is
    /// `retransmit_interval`, or twice the smoothed first-step round trip (`request_rtt`) if
    /// that is longer. On a saturated link an unanswered message is queued, not lost: resent
    /// at a fixed period shorter than the queue, every request went out again with its value,
    /// the queue grew, decisions collapsed and the leader rotated. The floor follows the round
    /// trip, so nothing is resent while its answer can still be on the way.
    pub(in crate::replica) fn resend_wait(&self, resent: Option<u32>) -> u64 {
        let retransmit = self.cfg.retransmit_interval;
        let floor = self.request_rtt.map_or(retransmit, |rtt| rtt.saturating_mul(2).max(retransmit));
        let wait = resent.map_or(floor, |k| floor.saturating_mul(1 << (k.min(31) + 1)));
        wait.min(self.cfg.hedge_max.max(floor))
    }

    /// The hedge delay δ.
    pub(in crate::replica) fn hedge_delay(&self) -> u64 {
        let (lo, hi) = (self.cfg.hedge_min, self.cfg.hedge_max);
        self.commit_latency.map_or(hi / 4, |l| l.saturating_mul(4)).clamp(lo, hi)
    }

    /// Active driving window: the tuned `in_flight_slots` while leading (or whenever tuning is
    /// off), and up to `min(max_in_flight_slots, 8)` when acting as a deputy taking over for a
    /// silent, slow, or stepped-aside leader so rotation through `ROTATE_AFTER + LAG` slots is
    /// never throttled to `W = 1`.
    pub(super) fn driving_window(&self, as_leader: bool) -> u64 {
        if as_leader || self.tuner.is_none() { self.active_window() } else { self.window().min(8) }
    }

    /// When online tuning is active on a multi-member cluster and the leader already has slots
    /// in flight at `W > 1`, stagger subsequent non-full batches by `request_rtt / W` so slots
    /// spread across the RTT instead of convoying back-to-back and hiding latency gains from
    /// the tuner.
    pub(in crate::replica) fn slot_pace_at(&self) -> Option<Timestamp> {
        if self.tuner.is_none()
            || !self.leads_now()
            || !self.proposes_directly()
            || self.log_state.committed_members().len() <= 1
        {
            return None;
        }
        let cap = self.active_window();
        if cap <= 1 || self.proposers.is_empty() || (self.proposers.len() as u64) >= cap {
            return None;
        }
        let max = self.cfg.max_batch_bytes as usize;
        if !self.entries.proposable(true)
            || self.entries.waiting().is_some()
            || self.entries.has_relayed()
            || self.entries.pending_urgent(max)
            || self.entries.pending_exceeds(max / 2)
        {
            return None;
        }
        let pace = self.request_rtt? / cap;
        if pace == 0 {
            return None;
        }
        let due = self.last_slot_started?.after(pace);
        (self.now < due).then_some(due)
    }

    /// Undecided slots in the window someone else drives, with when to take them over.
    fn stalled(&self) -> impl Iterator<Item = (Slot, Timestamp)> + '_ {
        let limit = if self.tuner.is_some() { self.window() } else { self.active_window() };
        let end = Slot(self.log_state.committed() + limit);
        self.seen
            .range(..end)
            .filter(|(s, _)| !self.log_state.contains_decided(**s) && !self.proposers.contains_key(s))
            .map(|(s, t)| (*s, self.takeover_at(*s, *t)))
    }

    pub(in crate::replica) fn earliest_timer(&self) -> Option<Timestamp> {
        let mut earliest: Option<Timestamp> = None;
        let mut consider = |t: Option<Timestamp>| {
            if let Some(ts) = t {
                earliest = Some(earliest.map_or(ts, |cur| cur.min(ts)));
            }
        };
        if !self.proposers.is_empty() {
            for a in self.proposers.values() {
                consider(a.resend_at());
            }
        }
        if !self.seen.is_empty() {
            for (_, at) in self.stalled() {
                consider(Some(at));
            }
        }
        consider(self.earliest_forwarded_hedge_at());
        // Behind a peer: retry bulk catch-up on the timer, not only when a message arrives.
        let outside = self.outside();
        consider(self.catch_up.deadline_with(
            self.log_state.committed(),
            outside,
            self.catch_up_window(),
            self.last_committed_at,
            self.now,
            self.cfg.retransmit_interval,
        ));
        consider(self.follow.deadline(outside, self.cfg.follow_interval));
        consider(self.retirement.probe_at());
        consider(self.reads.resend_at());
        consider(self.phase.probe_at());
        consider(self.watch.next_ack_due());
        consider(self.forward_flush_at());
        consider(self.slot_pace_at());
        consider(self.watch.next_forward_resend_at());
        if !self.watch.is_aside() {
            consider(self.aside_at());
        }
        if let Some(p) = &self.placement {
            consider(p.next_probe_at());
        }
        if !self.unresolved.is_empty() {
            consider(self.earliest_unresolved());
        }
        consider(self.earliest_fetch());
        earliest
    }

    pub(in crate::replica) fn fire_timers(&mut self) {
        self.resend_reads();
        self.check_aside();
        let now = self.now;
        self.flush_due_forward_acks();
        if self.phase.probe_at().is_some_and(|t| t <= now) {
            self.probe_peers();
        }
        if self.placement.is_some() {
            self.tick_placement();
        }
        self.retry_unresolved();
        self.retry_fetches();
        let due: Vec<Slot> = self
            .proposers
            .iter()
            .filter(|(_, a)| a.resend_at().is_some_and(|t| t <= now))
            .map(|(s, _)| *s)
            .collect();
        for slot in due {
            self.metrics.retransmits += 1;
            if self.leads_now()
                && let Some(w) = self.tuner.as_mut().and_then(|t| t.on_distress(now))
            {
                self.apply_tuned_w(w);
            }
            self.send_requests(slot, true);
        }
        self.resend_forwards();
        if self.earliest_silent_at().is_some_and(|t| t <= now) {
            self.suspect_target();
        }
        // The target talks but is slow: entries it left uncommitted too long are proposed here
        // while a member (or handed to the target again if stepped aside); a non-member cannot
        // propose in current slots, so suspect the target and rotate to the next member.
        if self.earliest_forwarded_late_at().is_some_and(|t| t <= now) {
            if !self.is_member() {
                self.suspect_target();
            } else {
                let aside = self.watch.step_aside();
                let late: Vec<_> = self
                    .entries
                    .forwarded_since()
                    .filter_map(|(id, at)| {
                        self.lateness(id, at).filter(|(t, _)| *t <= now).map(|(_, b)| (id, b))
                    })
                    .collect();
                if !aside.is_aside() {
                    self.metrics.hedges_at_bound += late.iter().filter(|(_, bound)| *bound).count() as u64;
                }
                let late_ids: Vec<_> = late.into_iter().map(|(id, _)| id).collect();
                self.watch.forget_entries(&late_ids);
                self.metrics.hedged += self.entries.late(late_ids, aside);
            }
        }
        // Outside the membership, the answers' commit indexes may predate the slots the read
        // marks wait for, and the round's resend timer brings this back here until the read
        // is ready.
        let interval = self.cfg.retransmit_interval;
        let outside = self.outside();
        // A voting member's first timer-driven CatchUp after deferring within `catch_up_window()`
        // or on `Body::Data` is an initial request, not a retry; only timed-out in-flight
        // requests (and timer-driven outside-reader catch-ups) count as retries.
        let retrying = self.catch_up.in_flight() || outside;
        let timed_out = self.catch_up.timed_out_peer(now, interval);
        if let Some(peer) = self.catch_up.retry_with(
            self.log_state.committed(),
            outside,
            self.catch_up_window(),
            self.last_committed_at,
            now,
            interval,
            || {
                self.read_catch_up_from().or_else(|| {
                    (outside && (self.reads.is_stalled(now, interval) || self.entries.own_len() > 0))
                        .then(|| self.fallback_catch_up_peer())
                        .flatten()
                })
            },
        ) {
            if retrying {
                self.metrics.catch_up_retries += 1;
            }
            let target = self.next_catch_up_peer(peer, timed_out);
            self.request_catch_up(target);
        }
        self.fire_follow();
        let stalled: Vec<Slot> = self.stalled().filter(|(_, at)| *at <= now).map(|(s, _)| s).collect();
        for slot in stalled {
            let seq = self.entries.new_batch(&[]);
            self.start(slot, seq);
        }
    }

    /// Runs one placement probe/evaluation tick and dispatches any emitted probes or move.
    fn tick_placement(&mut self) {
        let may_move = self.leads_now()
            && !self.stepped_aside()
            && self.log_state.schedule().settled(Slot(self.log_state.committed()))
            && !self.entries.any_change();
        let Some(p) = &mut self.placement else {
            return;
        };
        let out = p.tick(placement::TickInput {
            now: self.now,
            me: self.me,
            incarnation: self.incarnation,
            periods: placement::Periods {
                sustain: self.cfg.placement_sustain,
                hold: self.cfg.placement_hold,
            },
            applied_members: self.log_state.applied_members(),
            committed_order: self.log_state.committed_members(),
            may_move,
            probe_peers: self.cfg.probe_peer_rtt,
        });
        for (to, body) in out.probes {
            self.send(to, body);
        }
        if let Some(new_order) = out.move_order {
            let change = crate::schedule::encode_change(self.log_state.schedule().generation(), &new_order);
            if let Ok(id) = self.submit(change, Kind::Reconfigure) {
                self.metrics.placement_moves += 1;
                if let Some(p) = &mut self.placement {
                    p.on_submitted(id);
                }
            }
        }
    }
}
