//! Forwards, their acknowledgements, and target-side ack coalescing (#231).
//!
//! Every `Forward` carries a number, and the target acknowledges every one it takes: its
//! `ForwardAck` lists the numbers taken since the last (acknowledgements still coalesce,
//! once per eighth of `retransmit_interval`). A forward the target refused (its queue was
//! full) or that never arrived is not listed.
//!
//! The origin keeps each forward that carried own entries until it is acknowledged. One left
//! unacknowledged for the resend floor (`forward_wait`) is sent again to the same target,
//! with the same number and only the entries still waiting on it, backing off as record
//! requests do; the target drops entries already committed, and commit-time dedup filters
//! any other copy. A forward dropped on the wire is so retried, not hedged.
//!
//! This module is the single authoritative owner of per-entry forward acknowledgement state
//! (`ForwardAckState`) and the unacknowledged-by-time index used for O(log P) hedge scans.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use super::StepAside;
use crate::batch::{self, Item, Ref};
use crate::types::{NodeId, ProposalId, Timestamp};

/// A forward not yet acknowledged.
#[derive(Clone, Debug)]
#[cfg_attr(quepaxa_model, derive(Hash))]
struct Unacked {
    to: NodeId,
    /// The own entries it carried.
    ids: Vec<ProposalId>,
    /// Data-batch references for this forward when it carried own entries by reference
    /// (`inline_batch_bytes < max_batch_bytes`), empty for inline forwards.
    refs: Vec<Ref>,
    /// How many times it was sent again.
    resends: u32,
    /// When it was last sent.
    sent_at: Timestamp,
    /// When to send it again.
    due: Timestamp,
}

/// Authoritative acknowledgement state of the latest forward carrying an own entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum ForwardAckState {
    Unacked { seq: u64, at: Timestamp },
    Acked,
}

/// Target-side forward acknowledgement coalescing state per peer.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum PeerAck {
    /// Acknowledged at `last_acked`; no pending sequences queued.
    Idle { last_acked: Timestamp },
    /// Coalescing `seqs` until `due` (within cooldown since `last_acked`).
    Coalescing { last_acked: Timestamp, due: Timestamp, seqs: Vec<u64> },
}

#[derive(Clone, Debug, Default)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) struct Forwards {
    /// The number of the next forward.
    next: u64,
    /// Forwards not yet acknowledged, by number.
    unacked: BTreeMap<u64, Unacked>,
    /// Authoritative forward-ack state per currently forwarded own entry.
    entries: BTreeMap<ProposalId, ForwardAckState>,
    /// Time-ordered index of currently unacknowledged forwarded own entries.
    unacked_by_time: BTreeSet<(Timestamp, ProposalId)>,
    /// Target side: coalesced acknowledgements and cooldown per sender.
    peer_acks: BTreeMap<NodeId, PeerAck>,
    /// Smoothed delay from sending a forward to its acknowledgement, per target, in ns.
    ack_delay: BTreeMap<NodeId, u64>,
}

impl Forwards {
    /// Numbers the next forward, to `to` carrying own entries `ids`, resent at `due` until
    /// acknowledged (if it carries any).
    pub(super) fn sent(
        &mut self,
        to: NodeId,
        ids: Vec<ProposalId>,
        refs: Vec<Ref>,
        now: Timestamp,
        due: Timestamp,
    ) -> u64 {
        let seq = self.next;
        self.next += 1;
        if !ids.is_empty() {
            for &id in &ids {
                if let Some(ForwardAckState::Unacked { at: old_at, .. }) =
                    self.entries.insert(id, ForwardAckState::Unacked { seq, at: now })
                {
                    self.unacked_by_time.remove(&(old_at, id));
                }
                self.unacked_by_time.insert((now, id));
            }
            self.unacked.insert(seq, Unacked { to, ids, refs, resends: 0, sent_at: now, due });
        }
        seq
    }

    /// `from` acknowledged forwards `seqs` at `now`.
    pub(super) fn acked(&mut self, from: NodeId, seqs: &[u64], now: Timestamp) {
        for seq in seqs {
            if !self.unacked.get(seq).is_some_and(|u| u.to == from) {
                continue;
            }
            let Some(u) = self.unacked.remove(seq) else { continue };
            let sample = now.0.saturating_sub(u.sent_at.0);
            let avg = self.ack_delay.entry(from).or_insert(sample);
            // Rises at once to a slower sample; decays by an eighth toward a faster one, and
            // only on a forward sent once (an acknowledgement of a resend may answer either
            // copy, so it is a lower bound at best).
            *avg = if sample >= *avg {
                sample
            } else if u.resends == 0 {
                *avg - *avg / 8 + sample / 8
            } else {
                *avg
            };
            for id in u.ids {
                if let Some(state) = self.entries.get_mut(&id)
                    && let ForwardAckState::Unacked { seq: s, at } = *state
                    && s == *seq
                {
                    self.unacked_by_time.remove(&(at, id));
                    *state = ForwardAckState::Acked;
                }
            }
        }
    }

    /// The smoothed acknowledgement delay of `to`, once one was seen.
    pub(super) fn ack_delay(&self, to: NodeId) -> Option<u64> {
        self.ack_delay.get(&to).copied()
    }

    /// How many forwards to `to` are still awaiting acknowledgement.
    pub(super) fn unacked_count(&self, to: NodeId) -> usize {
        self.unacked.values().filter(|u| u.to == to).count()
    }

    /// Whether the latest forward of own entry `id` was acknowledged.
    pub(super) fn is_acked(&self, id: ProposalId) -> bool {
        matches!(self.entries.get(&id), Some(ForwardAckState::Acked))
    }

    /// Oldest unacknowledged forwarded own entry.
    pub(super) fn oldest_unacked(&self) -> Option<(ProposalId, Timestamp)> {
        self.unacked_by_time.first().map(|&(t, id)| (id, t))
    }

    /// Own entry `id` is no longer awaited.
    pub(super) fn forget(&mut self, id: ProposalId) {
        if let Some(ForwardAckState::Unacked { at, .. }) = self.entries.remove(&id) {
            self.unacked_by_time.remove(&(at, id));
        }
    }

    /// Every forwarded entry was taken back (target suspected).
    pub(super) fn clear_entries(&mut self) {
        self.entries.clear();
        self.unacked_by_time.clear();
    }

    /// Everything is dropped (fenced).
    pub(super) fn clear(&mut self) {
        let (next, ack_delay) = (self.next, core::mem::take(&mut self.ack_delay));
        *self = Self { next, ack_delay, ..Self::default() };
    }

    /// Retains per-peer acknowledgement state only for peers matching `keep`.
    pub(super) fn retain_peers(&mut self, mut keep: impl FnMut(NodeId) -> bool) {
        self.peer_acks.retain(|&id, _| keep(id));
        self.ack_delay.retain(|&id, _| keep(id));
    }

    /// When the next unacknowledged forward is due to be sent again.
    pub(super) fn due(&self) -> Option<Timestamp> {
        self.unacked.values().map(|u| u.due).min()
    }

    /// Forward sequence numbers due to be resent at or before `now`.
    pub(super) fn due_resends(&self, now: Timestamp) -> Vec<u64> {
        self.unacked.iter().filter(|(_, u)| u.due <= now).map(|(s, _)| *s).collect()
    }

    /// Target, resend count, and still-forwarded items for unacknowledged forward `seq`.
    pub(super) fn collect_resend_items<'a>(
        &self,
        seq: u64,
        mut forwarded_item: impl FnMut(ProposalId) -> Option<&'a Item>,
    ) -> Option<(NodeId, u32, Vec<Item>)> {
        let u = self.unacked.get(&seq)?;
        let items = u
            .ids
            .iter()
            .filter(|id| {
                matches!(self.entries.get(id), Some(ForwardAckState::Unacked { seq: s, .. }) if *s == seq)
            })
            .filter_map(|id| forwarded_item(*id).cloned())
            .collect();
        Some((u.to, u.resends, items))
    }

    pub(super) fn drop_unacked(&mut self, seq: u64) {
        self.unacked.remove(&seq);
    }

    /// Advances resend state for `seq` and returns its data references (if any).
    pub(super) fn mark_resent(&mut self, seq: u64, now: Timestamp, wait: u64) -> Vec<Ref> {
        let Some(u) = self.unacked.get_mut(&seq) else { return Vec::new() };
        u.resends = u.resends.saturating_add(1);
        (u.sent_at, u.due) = (now, now.after(wait));
        u.refs.clone()
    }

    /// Records a taken forward (when `take_seq` is `Some`) and/or flushes or schedules the
    /// acknowledgement for `from`. Returns the sequence list to send immediately, if any.
    pub(super) fn ack_forward(
        &mut self,
        from: NodeId,
        take_seq: Option<u64>,
        now: Timestamp,
        every: u64,
        aside: StepAside,
    ) -> Option<Vec<u64>> {
        if aside.is_aside() {
            if let Some(PeerAck::Coalescing { last_acked, .. }) = self.peer_acks.get(&from) {
                let last_acked = *last_acked;
                self.peer_acks.insert(from, PeerAck::Idle { last_acked });
            }
            return None;
        }
        match self.peer_acks.get_mut(&from) {
            None => {
                self.peer_acks.insert(from, PeerAck::Idle { last_acked: now });
                Some(take_seq.into_iter().collect())
            }
            Some(state) => match state {
                PeerAck::Idle { last_acked } => {
                    let due = last_acked.after(every);
                    if now < due {
                        *state = PeerAck::Coalescing {
                            last_acked: *last_acked,
                            due,
                            seqs: take_seq.into_iter().collect(),
                        };
                        None
                    } else {
                        *last_acked = now;
                        Some(take_seq.into_iter().collect())
                    }
                }
                PeerAck::Coalescing { due, seqs, .. } => {
                    if let Some(s) = take_seq {
                        seqs.push(s);
                    }
                    if now < *due {
                        None
                    } else {
                        let out = core::mem::take(seqs);
                        *state = PeerAck::Idle { last_acked: now };
                        Some(out)
                    }
                }
            },
        }
    }

    #[expect(clippy::too_many_arguments, reason = "bounded forward-ack coalescing helper")]
    pub(super) fn ack_forward_capped(
        &mut self,
        from: NodeId,
        take_seq: Option<u64>,
        now: Timestamp,
        every: u64,
        aside: StepAside,
        max_seqs: usize,
        mut is_known: impl FnMut(NodeId) -> bool,
    ) -> Option<Vec<u64>> {
        if aside.is_aside() {
            if let Some(PeerAck::Coalescing { last_acked, .. }) = self.peer_acks.get(&from) {
                let last_acked = *last_acked;
                self.peer_acks.insert(from, PeerAck::Idle { last_acked });
            }
            return None;
        }
        if !self.peer_acks.contains_key(&from) {
            let from_known = is_known(from);
            if self.peer_acks.len() >= crate::schedule::MAX_MEMBERS {
                let oldest_idle_unknown = self
                    .peer_acks
                    .iter()
                    .filter_map(|(&id, st)| match st {
                        PeerAck::Idle { last_acked } if !is_known(id) => Some((id, *last_acked)),
                        _ => None,
                    })
                    .min_by_key(|&(id, ts)| (ts, id))
                    .map(|(id, _)| id);
                if let Some(evict) = oldest_idle_unknown {
                    self.peer_acks.remove(&evict);
                } else if !from_known {
                    return None;
                }
            }
            self.peer_acks.insert(from, PeerAck::Idle { last_acked: now });
            return Some(take_seq.into_iter().take(max_seqs).collect());
        }
        let state = self.peer_acks.get_mut(&from)?;
        match state {
            PeerAck::Idle { last_acked } => {
                let due = last_acked.after(every);
                if now < due {
                    *state = PeerAck::Coalescing {
                        last_acked: *last_acked,
                        due,
                        seqs: take_seq.into_iter().take(max_seqs).collect(),
                    };
                    None
                } else {
                    *last_acked = now;
                    Some(take_seq.into_iter().take(max_seqs).collect())
                }
            }
            PeerAck::Coalescing { due, seqs, .. } => {
                if let Some(s) = take_seq
                    && seqs.len() < max_seqs
                {
                    seqs.push(s);
                }
                if now < *due {
                    None
                } else {
                    let out = core::mem::take(seqs);
                    *state = PeerAck::Idle { last_acked: now };
                    Some(out)
                }
            }
        }
    }

    /// Flushes all coalesced acknowledgements whose cooldown expired by `now`.
    pub(super) fn flush_due_acks(&mut self, now: Timestamp, aside: StepAside) -> Vec<(NodeId, Vec<u64>)> {
        let due_nodes: Vec<NodeId> = self
            .peer_acks
            .iter()
            .filter_map(|(&node, state)| match state {
                PeerAck::Coalescing { due, .. } if *due <= now => Some(node),
                _ => None,
            })
            .collect();
        let mut sends = Vec::new();
        for node in due_nodes {
            if let Some(seqs) = self.ack_forward(node, None, now, 0, aside) {
                sends.push((node, seqs));
            }
        }
        sends
    }

    /// Earliest scheduled coalesced acknowledgement deadline across all senders.
    pub(super) fn next_ack_due(&self) -> Option<Timestamp> {
        self.peer_acks
            .values()
            .filter_map(|p| match p {
                PeerAck::Coalescing { due, .. } => Some(*due),
                PeerAck::Idle { .. } => None,
            })
            .min()
    }

    /// Encodes `refs` as `Piece::Ref` if all are available, else `items` inline.
    pub(super) fn encode_resend(
        refs: Vec<Ref>,
        items: &[Item],
        has_ref: impl Fn(Ref) -> bool,
    ) -> bytes::Bytes {
        if !refs.is_empty() && refs.iter().all(|&r| has_ref(r)) {
            let pieces: Vec<batch::Piece> = refs.into_iter().map(batch::Piece::Ref).collect();
            batch::encode_pieces(&pieces)
        } else {
            batch::encode(items)
        }
    }

    #[cfg(any(test, quepaxa_model))]
    pub(super) fn check_invariants(
        &self,
        forwarded: impl Iterator<Item = (ProposalId, Timestamp)>,
    ) -> Result<(), alloc::string::String> {
        use alloc::format;
        let expected_by_time: BTreeSet<(Timestamp, ProposalId)> = self
            .entries
            .iter()
            .filter_map(|(&id, &state)| match state {
                ForwardAckState::Unacked { at, .. } => Some((at, id)),
                ForwardAckState::Acked => None,
            })
            .collect();
        if self.unacked_by_time != expected_by_time {
            return Err(format!(
                "E4: Forwards::unacked_by_time {:?} disagrees with entries {:?}",
                self.unacked_by_time, expected_by_time
            ));
        }
        let fwd_map: BTreeMap<ProposalId, Timestamp> = forwarded.collect();
        if fwd_map.len() != self.entries.len() {
            return Err(format!(
                "E4: Forwards::entries ({}) disagrees with Entries::forwarded ({})",
                self.entries.len(),
                fwd_map.len()
            ));
        }
        for (id, at) in fwd_map {
            match self.entries.get(&id) {
                None => {
                    return Err(format!("E4: forwarded entry {id:?} missing from Forwards::entries"));
                }
                Some(ForwardAckState::Unacked { at: ack_at, .. }) if *ack_at != at => {
                    return Err(format!(
                        "E4: Forwards entry {id:?} time {ack_at:?} disagrees with Entries::forwarded {at:?}"
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn seed_ack_delay(&mut self, to: NodeId, ns: u64) {
        self.ack_delay.insert(to, ns);
    }

    #[cfg(test)]
    pub(super) fn ack_due_for(&self, from: NodeId) -> Option<Timestamp> {
        match self.peer_acks.get(&from) {
            Some(PeerAck::Coalescing { due, .. }) => Some(*due),
            _ => None,
        }
    }
}
