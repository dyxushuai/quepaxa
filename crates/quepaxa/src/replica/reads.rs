//! Linearizable reads without a log slot (`verification/tla/Reads.tla`, proved in
//! `ReadsLemmas.tla` and `ReadsProof.tla`).
//!
//! A write completes only once its slot is decided, and a slot is decided only on record
//! replies from a majority of its members, each sent after the reply's register was
//! durable. So every completed write is a slot that a majority of its members hold state
//! for, and a read that hears from a majority learns a bound past it.
//!
//! Recorder side: a replica answers a read query with its high-water mark, the first slot
//! past every slot it holds state for: registers, decided slots, and the snapshot floor
//! (registers go once their decisions are durable, decided slots once compacted). It
//! answers from memory, without waiting for pending writes: what is in memory is never
//! below what is durable, and a mark that is too high only makes the reader wait for a
//! slot that takeover then decides.
//!
//! Reader side: reads requested while no round is in flight start one; others wait for the
//! next. A round asks the members of every epoch in force from the decided prefix on
//! (pending ones included) and takes K, the largest mark answered (at least 1, so the first
//! read of a fresh cluster waits for slot 0). Its reads are ready once the decided prefix,
//! all applied, reaches K and a majority of each of those member sets answered. Learning
//! slots may teach the replica a new epoch; its members are asked in the same round, sent
//! after every read in it. Slots below the prefix are applied; an epoch the replica does not
//! know cannot hold a write completed before the read: the change that started it was
//! decided in a known epoch, which a majority answered, so K would be past it.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use core::mem;

use crate::api::{Action, DropReason, Error};
use crate::codec::Body;
use crate::types::{NodeId, ProposalId, READ_ID_BASE, Slot, Timestamp};

use super::Replica;

/// Reads waiting for a round, and the round in flight.
#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(super) struct Reads {
    queued: Vec<ProposalId>,
    round: Option<Round>,
    next_round: u64,
    /// Reads never enter the log, so they must not consume the dedup sequence.
    next_id: u64,
}

#[derive(Clone, Debug)]
#[cfg_attr(feature = "model", derive(Hash))]
struct Round {
    number: u64,
    reads: Vec<ProposalId>,
    asked: BTreeSet<NodeId>,
    /// Marks answered, by replica.
    answers: BTreeMap<NodeId, u64>,
    /// When this round started, to detect an outside reader stalled on retired epoch members.
    started_at: Timestamp,
    /// When to ask again those that have not answered.
    resend_at: Timestamp,
}

impl Reads {
    pub(super) fn len(&self) -> usize {
        self.queued.len() + self.round.as_ref().map_or(0, |r| r.reads.len())
    }

    pub(super) fn resend_at(&self) -> Option<Timestamp> {
        self.round.as_ref().map(|r| r.resend_at)
    }

    /// Whether an active round has received no answer for `interval`, or stayed unresolved past
    /// four intervals (covering retired members whose earlier answers cannot advance past them).
    pub(super) fn is_stalled(&self, now: Timestamp, interval: u64) -> bool {
        self.round.as_ref().is_some_and(|r| {
            (r.answers.is_empty() && r.started_at.after(interval) <= now)
                || r.started_at.after(interval.saturating_mul(4)) <= now
        })
    }

    #[cfg(test)]
    pub(super) fn round_info(&self) -> Option<(u64, &BTreeMap<NodeId, u64>)> {
        self.round.as_ref().map(|r| (r.number, &r.answers))
    }
}

impl Replica {
    /// The first slot past every slot this replica holds state for.
    pub(super) fn high_water(&self) -> u64 {
        self.log_state.high_water()
    }

    pub(super) fn on_read_query(&mut self, from: NodeId, incarnation: u64, round: u64) {
        let high = Slot(self.high_water());
        self.send(from, Body::ReadReply { incarnation, round, high });
    }

    /// Round numbers restart with each incarnation: a late answer to a round asked before
    /// a restart must not count toward one asked after it.
    pub(super) fn on_read_reply(&mut self, from: NodeId, incarnation: u64, round: u64, high: Slot) {
        if incarnation != self.incarnation {
            return;
        }
        if let Some(r) = self.reads.round.as_mut().filter(|r| r.number == round) {
            let first = r.answers.is_empty();
            let mark = r.answers.entry(from).or_default();
            *mark = (*mark).max(high.0);
            if first && self.outside() && self.is_follow_peer(from) {
                self.follow.prefer(from);
            }
        }
    }

    /// Queues a read for the next round; the caller pumps it.
    pub(super) fn submit_read(&mut self) -> Result<ProposalId, Error> {
        if self.phase.fenced() {
            return Err(Error::Fenced);
        }
        if self.entries.own_len() + self.reads.len() >= self.cfg.max_outstanding_proposals as usize {
            return Err(Error::Busy);
        }
        if self.reads.next_id >= READ_ID_BASE {
            return Err(Error::RequestIdExhausted);
        }
        let id = ProposalId(READ_ID_BASE + self.reads.next_id);
        self.reads.next_id += 1;
        self.reads.queued.push(id);
        Ok(id)
    }

    /// Member sets of every epoch from the decided prefix on, without repeats.
    fn read_member_sets(&self) -> &[Vec<NodeId>] {
        self.log_state.schedule().read_member_sets(Slot(self.log_state.committed()))
    }

    fn ask(&mut self, number: u64, members: impl IntoIterator<Item = NodeId>) {
        for m in members {
            self.send(m, Body::ReadQuery { incarnation: self.incarnation, round: number });
        }
    }

    /// Starts a round for the queued reads, finishes the round in flight once it is ready,
    /// and makes progress toward it otherwise. Run after the inbox is drained, so a ready
    /// read follows the commits it covers.
    pub(super) fn check_reads(&mut self) {
        if self.phase.fenced() {
            return;
        }
        loop {
            let Some(round) = &self.reads.round else {
                if self.reads.queued.is_empty() {
                    return;
                }
                self.start_round();
                continue;
            };
            let k = round.answers.values().copied().max().unwrap_or(0).max(1);
            if self.log_state.committed() < k || self.log_state.emitted() < self.log_state.committed() {
                self.wait_for(k);
                return;
            }
            let sets = self.read_member_sets();
            let mut is_short = false;
            let mut new: Vec<NodeId> = Vec::new();
            for set in sets {
                if 2 * set.iter().filter(|m| round.answers.contains_key(m)).count() <= set.len() {
                    is_short = true;
                    for &m in set {
                        if !round.asked.contains(&m) && !new.contains(&m) {
                            new.push(m);
                        }
                    }
                }
            }
            if is_short {
                if !new.is_empty() {
                    new.sort_unstable();
                    let number = round.number;
                    if let Some(r) = self.reads.round.as_mut() {
                        r.asked.extend(new.iter().copied());
                    }
                    self.ask(number, new);
                }
                return;
            }
            let Some(round) = self.reads.round.take() else { return };
            let ready_slot = self.log_state.read_ready_slot();
            for id in round.reads {
                self.actions.push(Action::ReadReady { id, slot: ready_slot });
            }
        }
    }

    fn start_round(&mut self) {
        let number = self.reads.next_round;
        self.reads.next_round += 1;
        let members = self.log_state.schedule().read_members_union(Slot(self.log_state.committed()));
        let asked: BTreeSet<NodeId> = members.iter().copied().collect();
        let n_members = members.len();
        let reads = mem::take(&mut self.reads.queued);
        let resend_at = self.now.after(self.cfg.retransmit_interval);
        self.reads.round =
            Some(Round { number, reads, asked, answers: BTreeMap::new(), started_at: self.now, resend_at });
        for i in 0..n_members {
            let m = self.log_state.schedule().read_members_union(Slot(self.log_state.committed()))[i];
            self.send(m, Body::ReadQuery { incarnation: self.incarnation, round: number });
        }
    }

    /// Below K: the next slot is driven if nobody else does (on a fresh cluster nobody has
    /// recorded it). Later ones are driven by the recorders that recorded them, and a
    /// replica that decided them says so in every envelope, which starts a catch-up; driving
    /// them from here would only contend with their proposers.
    fn wait_for(&mut self, k: u64) {
        let committed = self.log_state.committed();
        if committed < k {
            self.seen.entry(Slot(committed)).or_insert(self.now);
        }
    }

    /// Outside the membership, nobody sends this replica decisions: once a majority answered
    /// a mark past its prefix, the answerer with the highest mark to ask for the slots below
    /// it. (A member learns them from its peers' traffic.)
    pub(super) fn read_catch_up_from(&self) -> Option<NodeId> {
        let round = self.reads.round.as_ref().filter(|_| self.outside())?;
        let (peer, mark) = round.answers.iter().max_by_key(|(_, m)| **m)?;
        (self.log_state.committed() < *mark).then_some(*peer)
    }

    /// Asks again the members that have not answered the round in flight.
    pub(super) fn resend_reads(&mut self) {
        let Some(round) = self.reads.round.as_mut().filter(|r| r.resend_at <= self.now) else { return };
        round.resend_at = self.now.after(self.cfg.retransmit_interval);
        let number = round.number;
        let silent: Vec<NodeId> =
            round.asked.iter().copied().filter(|m| !round.answers.contains_key(m)).collect();
        self.ask(number, silent);
    }

    /// Fencing drops every pending read.
    pub(super) fn drop_reads(&mut self) {
        let queued = mem::take(&mut self.reads.queued);
        let ids = queued.into_iter().chain(self.reads.round.take().into_iter().flat_map(|r| r.reads));
        for id in ids {
            self.actions.push(Action::Dropped { id, reason: DropReason::Fenced });
        }
    }
}

#[cfg(test)]
mod tests;
