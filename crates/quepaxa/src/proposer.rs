//! Proposer for one slot (paper Alg. 4).
//!
//! Drives `record` requests through the step clock until it learns a decision. It holds
//! no durable state: safety comes from the recorders, so a restarted proposer may start
//! a slot afresh (except for the leader priority, which the replica guards).

use alloc::vec;
use alloc::vec::Vec;
use bytes::Bytes;

use crate::proposal::{LEADER_PRIORITY, Proposal, ValueKey};
use crate::rng::ChaCha20;
use crate::types::{NodeId, Step};

const FIRST_STEP: Step = 4;

/// A recorder's answer to this proposer's request at `req_step`, values already resolved.
#[derive(Clone, Debug)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct Reply {
    pub req_step: Step,
    pub step: Step,
    pub first: Option<Proposal>,
    pub prev_agg: Option<Proposal>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    /// Nothing new to send.
    Waiting,
    /// Moved to a new step: send [`SlotProposer::requests`] to every recorder.
    Advanced,
    /// The slot is decided with this value.
    Decided(Proposal),
}

/// Whether a slot proposer acts as the slot's agreed leader at step 4.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) enum ProposerRole {
    /// Agreed leader for the slot: uses `LEADER_PRIORITY` on step 4.
    Leader,
    /// Non-leader proposer: draws randomized priorities on every phase-0 step.
    Follower,
}

#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub(crate) struct SlotProposer {
    /// Original recorder order (determines `rng.priority()` draw order).
    recorders: Vec<NodeId>,
    /// Sorted unique recorders (indexes `sent` and `replies` in ascending `NodeId` order).
    peers: Vec<NodeId>,
    quorum: usize,
    /// Whether this proposer is the slot's agreed leader (may use `H` at the first step).
    role: ProposerRole,
    step: Step,
    /// Working proposal `p`.
    p: Proposal,
    /// Per-recorder proposals `p_j` sent at the current step, indexed by `peers`.
    sent: Vec<Proposal>,
    /// Same-step replies at the current step, one per recorder, indexed by `peers`.
    replies: Vec<Option<Reply>>,
    reply_count: usize,
    decided: Option<Proposal>,
    /// How many times the current step's requests were sent again.
    resends: u32,
}

impl SlotProposer {
    /// Starts at round 1, phase 0 proposing `value` (its priority is chosen here).
    pub fn new(recorders: Vec<NodeId>, role: ProposerRole, value: Proposal, rng: &mut ChaCha20) -> Self {
        let mut peers = recorders.clone();
        peers.sort_unstable();
        peers.dedup();
        let quorum = recorders.len() / 2 + 1;
        let p = Proposal { priority: LEADER_PRIORITY, ..value };
        let n = peers.len();
        let mut s = Self {
            recorders,
            peers,
            quorum,
            role,
            step: FIRST_STEP,
            p,
            sent: Vec::with_capacity(n),
            replies: vec![None; n],
            reply_count: 0,
            decided: None,
            resends: 0,
        };
        s.prepare(rng);
        s
    }

    fn peer_index(&self, j: NodeId) -> Option<usize> {
        self.peers.iter().position(|&p| p == j)
    }

    pub fn step(&self) -> Step {
        self.step
    }

    #[cfg(test)]
    pub fn decided(&self) -> Option<&Proposal> {
        self.decided.as_ref()
    }

    /// The working proposal `p`.
    pub fn working(&self) -> &Proposal {
        &self.p
    }

    /// The value this proposer holds under `key`: its working proposal, a request it sent,
    /// or one a recorder reported.
    pub fn value_of(&self, key: ValueKey) -> Option<&Bytes> {
        let replies =
            self.replies.iter().flatten().flat_map(|r| [r.first.as_ref(), r.prev_agg.as_ref()]).flatten();
        core::iter::once(&self.p)
            .chain(self.sent.iter())
            .chain(replies)
            .find(|p| p.key == key)
            .map(|p| &p.value)
    }

    /// The request for recorder `j` at the current step.
    pub fn request_for(&self, j: NodeId) -> Option<&Proposal> {
        self.peer_index(j).and_then(|i| self.sent.get(i))
    }

    /// Counts a retransmission of the current step's requests; returns how many came before.
    pub fn resent(&mut self) -> u32 {
        self.resends = self.resends.saturating_add(1);
        self.resends - 1
    }

    /// Whether the current step's requests were sent again.
    pub fn was_resent(&self) -> bool {
        self.resends > 0
    }

    /// Current-step requests not yet answered (for first send and retransmission).
    pub fn requests(&self) -> impl Iterator<Item = (NodeId, &Proposal)> {
        self.peers
            .iter()
            .zip(&self.sent)
            .enumerate()
            .filter(|(i, _)| self.replies[*i].is_none())
            .map(|(_, (j, p))| (*j, p))
    }

    /// Paper Alg. 4 loop head: the per-recorder proposals for the current step.
    fn prepare(&mut self, rng: &mut ChaCha20) {
        let is_leader = self.role == ProposerRole::Leader;
        let randomize = self.step.is_multiple_of(4) && (self.step > FIRST_STEP || !is_leader);
        self.sent.clear();
        self.sent.resize(self.peers.len(), self.p.clone());
        if randomize {
            for &j in &self.recorders {
                let priority = rng.priority();
                if let Some(idx) = self.peer_index(j) {
                    self.sent[idx].priority = priority;
                }
            }
        }
        self.replies.fill(None);
        self.reply_count = 0;
        self.resends = 0;
        // Later phases may carry an adopted leader proposal, so only phase 0 is checked.
        debug_assert!(
            !self.step.is_multiple_of(4)
                || self
                    .sent
                    .iter()
                    .all(|q| q.priority != LEADER_PRIORITY || (is_leader && self.step == FIRST_STEP)),
            "P3: phase-0 H only from the leader at the first step"
        );
    }

    fn advance(&mut self, step: Step, rng: &mut ChaCha20) -> Progress {
        debug_assert!(step > self.step, "P2: step strictly increases");
        self.step = step;
        self.prepare(rng);
        Progress::Advanced
    }

    pub fn on_reply(&mut self, from: NodeId, reply: Reply, rng: &mut ChaCha20) -> Progress {
        let Some(idx) = self.peer_index(from) else {
            return Progress::Waiting;
        };
        if self.decided.is_some() || reply.req_step != self.step {
            return Progress::Waiting;
        }
        debug_assert!(reply.step >= reply.req_step, "P1: recorder replied with an older step");
        if reply.step > self.step {
            // Catch up to the recorder's step, adopting its first value there (A12: take
            // the first reply that is ahead; any such reply is valid by Lemma C.3).
            let Some(first) = reply.first else {
                return Progress::Waiting;
            };
            self.p = first;
            return self.advance(reply.step, rng);
        }
        if reply.step < self.step {
            return Progress::Waiting;
        }
        if self.replies[idx].replace(reply).is_none() {
            self.reply_count += 1;
        }
        if self.reply_count < self.quorum {
            return Progress::Waiting;
        }
        let firsts = || self.replies.iter().flatten().map(|r| r.first.as_ref());
        let best_agg = self.replies.iter().flatten().filter_map(|r| r.prev_agg.as_ref()).max().cloned();
        match self.step % 4 {
            0 => {
                if self.step == FIRST_STEP
                    && self.role == ProposerRole::Leader
                    && firsts()
                        .all(|f| f.is_some_and(|f| f.priority == LEADER_PRIORITY && f.key == self.p.key))
                {
                    return self.decide(Some(self.p.clone()));
                }
                if let Some(best) = firsts().flatten().max().cloned() {
                    self.p = best;
                }
            }
            2 => {
                if best_agg.as_ref() == Some(&self.p) {
                    let p = self.p.clone();
                    return self.decide(Some(p));
                }
            }
            3 => match best_agg {
                Some(best) => self.p = best,
                None => debug_assert!(false, "P6: phase 3 quorum must carry an aggregate"),
            },
            _ => {}
        }
        match self.step.checked_add(1) {
            Some(next) => self.advance(next, rng),
            None => Progress::Waiting,
        }
    }

    fn decide(&mut self, v: Option<Proposal>) -> Progress {
        let Some(v) = v else { return Progress::Waiting };
        debug_assert!(self.decided.is_none(), "P5: decide once");
        self.decided = Some(v.clone());
        Progress::Decided(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proposal::tests::prop;
    use crate::recorder::Register;
    use alloc::vec;
    use proptest::prelude::*;

    fn ids(n: u32) -> Vec<NodeId> {
        (0..n).map(NodeId).collect()
    }

    fn rng() -> ChaCha20 {
        ChaCha20::new([5; 32])
    }

    /// Delivers proposer `pi`'s request for recorder `j` and its reply.
    fn exchange(
        ps: &mut [SlotProposer],
        regs: &mut [Register],
        pi: usize,
        j: usize,
        rng: &mut ChaCha20,
    ) -> Progress {
        let Some(req) = ps[pi].request_for(NodeId(j as u32)).cloned() else {
            return Progress::Waiting;
        };
        let req_step = ps[pi].step();
        regs[j].record(req_step, req);
        let s = regs[j].summary();
        let reply = Reply { req_step, step: s.step, first: s.first, prev_agg: s.prev_agg };
        ps[pi].on_reply(NodeId(j as u32), reply, rng)
    }

    fn run_alone(p: &mut SlotProposer, regs: &mut [Register], rng: &mut ChaCha20) -> Proposal {
        for _ in 0..64 {
            for j in 0..regs.len() {
                if let Progress::Decided(v) = exchange(core::slice::from_mut(p), regs, 0, j, rng) {
                    return v;
                }
            }
        }
        panic!("no decision")
    }

    #[test]
    fn leader_alone_decides_on_fast_path_at_first_step() {
        let mut rng = rng();
        let mut regs = vec![Register::default(); 3];
        let mut p = SlotProposer::new(ids(3), ProposerRole::Leader, prop(0, 1, 0), &mut rng);
        assert_eq!(exchange(core::slice::from_mut(&mut p), &mut regs, 0, 0, &mut rng), Progress::Waiting);
        let Progress::Decided(v) = exchange(core::slice::from_mut(&mut p), &mut regs, 0, 1, &mut rng) else {
            panic!()
        };
        assert_eq!((v.key, v.priority, p.step()), (prop(0, 1, 0).key, LEADER_PRIORITY, 4));
    }

    #[test]
    fn non_leader_alone_decides_its_value_at_round_one_phase_two() {
        let mut rng = rng();
        let mut regs = vec![Register::default(); 3];
        let mut p = SlotProposer::new(ids(3), ProposerRole::Follower, prop(0, 2, 0), &mut rng);
        let v = run_alone(&mut p, &mut regs, &mut rng);
        assert_eq!((v.key, p.step()), (prop(0, 2, 0).key, 6));
    }

    #[test]
    fn non_leader_sends_a_distinct_random_priority_to_each_recorder() {
        let p = SlotProposer::new(ids(3), ProposerRole::Follower, prop(0, 2, 0), &mut rng());
        let prios: Vec<u64> = p.requests().map(|(_, q)| q.priority).collect();
        assert!(prios[0] != prios[1] && prios[1] != prios[2] && !prios.contains(&LEADER_PRIORITY));
    }

    #[test]
    fn phase_zero_adopts_the_best_first_value_of_the_quorum() {
        let mut rng = rng();
        let mut p = SlotProposer::new(ids(3), ProposerRole::Follower, prop(0, 2, 0), &mut rng);
        let reply = |first| Reply { req_step: 4, step: 4, first: Some(first), prev_agg: None };
        p.on_reply(NodeId(0), reply(prop(3, 7, 0)), &mut rng);
        assert_eq!(p.on_reply(NodeId(1), reply(prop(9, 8, 0)), &mut rng), Progress::Advanced);
        assert!(p.requests().all(|(_, q)| *q == prop(9, 8, 0)));
    }

    #[test]
    fn fast_path_rejects_quorum_matching_firsts_with_foreign_value_key() {
        let mut rng = rng();
        let leader = prop(0, 0, 0);
        let foreign = Proposal { priority: LEADER_PRIORITY, ..prop(LEADER_PRIORITY, 1, 0) };
        let mut p = SlotProposer::new(ids(3), ProposerRole::Leader, leader, &mut rng);
        let reply = Reply { req_step: FIRST_STEP, step: FIRST_STEP, first: Some(foreign), prev_agg: None };
        p.on_reply(NodeId(0), reply.clone(), &mut rng);
        assert_ne!(p.on_reply(NodeId(1), reply, &mut rng), Progress::Decided(prop(0, 0, 0)));
        assert!(p.decided().is_none(), "fast path must require f.key == self.p.key");
    }

    fn feed(
        p: &mut SlotProposer,
        rng: &mut ChaCha20,
        step: Step,
        first: Proposal,
        agg: Option<Proposal>,
    ) -> Progress {
        let r = |f: Proposal| Reply { req_step: step, step, first: Some(f), prev_agg: agg.clone() };
        p.on_reply(NodeId(0), r(first.clone()), rng);
        p.on_reply(NodeId(1), r(first), rng)
    }

    #[test]
    fn phase_two_without_matching_aggregate_continues_to_phase_three() {
        let mut rng = rng();
        let mut p = SlotProposer::new(ids(3), ProposerRole::Follower, prop(0, 2, 0), &mut rng);
        feed(&mut p, &mut rng, 4, prop(5, 2, 0), None);
        feed(&mut p, &mut rng, 5, prop(5, 2, 0), Some(prop(5, 2, 0)));
        assert_eq!(feed(&mut p, &mut rng, 6, prop(5, 2, 0), Some(prop(8, 3, 0))), Progress::Advanced);
        assert_eq!(p.step(), 7);
        assert_eq!(feed(&mut p, &mut rng, 7, prop(5, 2, 0), Some(prop(8, 3, 0))), Progress::Advanced);
        assert!(p.requests().all(|(_, q)| q.key == prop(8, 3, 0).key), "phase 3 adopts best aggregate");
    }

    #[test]
    fn reply_from_a_recorder_ahead_makes_the_proposer_catch_up() {
        let mut rng = rng();
        let mut p = SlotProposer::new(ids(3), ProposerRole::Follower, prop(0, 2, 0), &mut rng);
        let reply = Reply { req_step: 4, step: 9, first: Some(prop(4, 6, 0)), prev_agg: None };
        assert_eq!(p.on_reply(NodeId(2), reply, &mut rng), Progress::Advanced);
        assert_eq!(p.step(), 9);
        assert!(p.requests().all(|(_, q)| *q == prop(4, 6, 0)));
    }

    #[test]
    fn leader_catching_up_at_the_first_step_keeps_the_adopted_priority() {
        // Ambiguity A14: the leader must not stamp H onto another proposer's value.
        let mut rng = rng();
        let mut p = SlotProposer::new(ids(3), ProposerRole::Leader, prop(0, 1, 0), &mut rng);
        let reply = Reply { req_step: 4, step: 4, first: Some(prop(4, 6, 0)), prev_agg: None };
        p.on_reply(NodeId(0), reply.clone(), &mut rng);
        p.on_reply(NodeId(1), reply, &mut rng);
        assert!(p.requests().all(|(_, q)| q.priority != LEADER_PRIORITY && q.key == prop(4, 6, 0).key));
    }

    #[test]
    fn replies_to_older_requests_are_ignored() {
        let mut rng = rng();
        let mut p = SlotProposer::new(ids(3), ProposerRole::Follower, prop(0, 2, 0), &mut rng);
        let stale = Reply { req_step: 3, step: 9, first: Some(prop(4, 6, 0)), prev_agg: None };
        assert_eq!(p.on_reply(NodeId(0), stale, &mut rng), Progress::Waiting);
        assert_eq!(p.step(), 4);
    }

    // Several proposers race over shared recorders in a random delivery order: every
    // decision agrees (G1) and is some proposer's input (G2).
    proptest! {
        #[test]
        fn racing_proposers_agree(n_props in 1usize..4, n_recs in prop::sample::select(vec![3usize, 5]),
                                  seed: [u8; 32], order in prop::collection::vec((0usize..4, 0usize..5), 0..400)) {
            let mut rng = ChaCha20::new(seed);
            let mut regs = vec![Register::default(); n_recs];
            let mut ps: Vec<SlotProposer> = (0..n_props)
                .map(|i| {
                    let role = if i == 0 { ProposerRole::Leader } else { ProposerRole::Follower };
                    SlotProposer::new(ids(n_recs as u32), role, prop(0, i as u32, 0), &mut rng)
                })
                .collect();
            for (pi, j) in order.into_iter().chain((0..2000).map(|k| (k % 4, (k / 4) % 5))) {
                let (pi, j) = (pi % n_props, j % n_recs);
                if ps[pi].decided().is_none() {
                    exchange(&mut ps, &mut regs, pi, j, &mut rng);
                }
                if ps.iter().all(|p| p.decided().is_some()) {
                    break;
                }
            }
            let decided: Vec<&Proposal> = ps.iter().filter_map(SlotProposer::decided).collect();
            prop_assert!(!decided.is_empty(), "liveness under fair delivery");
            for d in &decided {
                prop_assert_eq!(d.key, decided[0].key, "G1 agreement");
                prop_assert!((d.key.origin.0 as usize) < n_props, "G2 validity");
            }
        }
    }
}
