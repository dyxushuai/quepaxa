//! Waking parked content waiters, compaction floor advances, and fencing for [`Replica`].

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;

use super::Replica;
use crate::batch::{self, DataId, Piece};
use crate::content::PinError;
use crate::types::{MAX_SLOT, NodeId, Slot};

impl Replica {
    pub(in crate::replica) fn wake_pending_forwards(&mut self) {
        if self.fetching.pending_forwards.is_empty() {
            return;
        }
        let staged = core::mem::take(&mut self.fetching.pending_forwards);
        let mut keep_staged = Vec::new();
        let mut released = Vec::new();
        let cap =
            self.cfg.max_outstanding_proposals as usize * self.schedule.members(Slot(self.committed)).len();
        for pf in staged {
            let mut missing = false;
            let mut mismatch = false;
            for p in &pf.pieces {
                if let Piece::Ref(r) = *p {
                    match self.content.check(r) {
                        Ok(()) => {}
                        Err(PinError::Missing) => missing = true,
                        Err(PinError::Mismatch) => mismatch = true,
                    }
                }
            }
            let refs: Vec<DataId> = pf
                .pieces
                .iter()
                .filter_map(|p| match *p {
                    Piece::Ref(r) => Some(r.id),
                    Piece::Entry(_) => None,
                })
                .collect();
            if mismatch {
                self.metrics.messages_rejected += 1;
                released.extend(refs);
                continue;
            }
            if missing {
                keep_staged.push(pf);
                continue;
            }
            let mut live_pieces = Vec::with_capacity(pf.pieces.len());
            let mut live_refs = Vec::new();
            for p in pf.pieces {
                match p {
                    Piece::Entry(ref i) => {
                        let (o, inc, id) = i.key();
                        if !self.dedup.contains(o, inc, id) {
                            live_pieces.push(p);
                        }
                    }
                    Piece::Ref(r) => {
                        if Self::ref_all_committed(&self.content, &self.dedup, r) {
                            released.push(r.id);
                        } else {
                            live_refs.push(r.id);
                            live_pieces.push(Piece::Ref(r));
                        }
                    }
                }
            }
            if self.entries.received(live_pieces, pf.to_pending, cap, self.now) {
                for id in live_refs {
                    self.content.keep(id);
                }
                self.watch.fwd.took(pf.from, pf.seq);
                self.ack_forward(pf.from);
            } else {
                released.extend(live_refs);
            }
        }
        self.fetching.pending_forwards = keep_staged;
        for id in released {
            self.maybe_release_content(id);
        }
    }

    pub(in crate::replica) fn wake_missing_log(&mut self, id: DataId) {
        if self.fetching.missing_log.is_empty() {
            return;
        }
        let slots: Vec<Slot> = self
            .fetching
            .missing_log
            .keys()
            .copied()
            .filter(|s| {
                self.log.get(s).is_some_and(|d| batch::refs(&d.proposal.value).iter().any(|r| r.id == id))
            })
            .collect();
        if slots.is_empty() {
            return;
        }
        for slot in slots {
            let Some(value) = self.log.get(&slot).map(|d| d.proposal.value.clone()) else {
                self.fetching.missing_log.remove(&slot);
                continue;
            };
            match self.pin_and_write_refs(&value, slot) {
                Ok(missing) if !missing.is_empty() => {}
                Ok(_) => {
                    self.fetching.missing_log.remove(&slot);
                }
                Err(()) => {
                    self.fetching.missing_log.remove(&slot);
                    self.fetching.mismatched_log.insert(slot);
                }
            }
        }
        let before = self.held;
        self.advance_held();
        // If unblocking missing data advanced the held prefix, advertise the new tip so a peer
        // that earlier saw a stale commit_index learns the newly held slots in a quiet cluster.
        if self.held > before
            && let Some(d) = self.log.get(&Slot(self.held - 1))
        {
            let (priority, key) = (d.proposal.priority, d.proposal.key);
            self.broadcast_decided(Slot(self.held - 1), priority, key);
        }
        self.emit_commits();
    }

    pub(in crate::replica) fn wake_parked(&mut self, id: DataId) {
        if self.fetching.parked.is_empty() {
            return;
        }
        let ready: Vec<(Slot, NodeId)> = self
            .fetching
            .parked
            .iter()
            .filter(|(_, p)| {
                let refs = batch::refs(&p.proposal.value);
                refs.iter().any(|r| r.id == id)
                    && self.check_refs(&p.proposal.value).map_or(true, |m| m.is_empty())
            })
            .map(|(k, _)| *k)
            .collect();
        for key in ready {
            if let Some(p) = self.fetching.parked.remove(&key) {
                let (slot, from) = key;
                let refs = batch::refs(&p.proposal.value);
                self.on_request(from, slot, p.step, p.proposal);
                for r in refs {
                    self.maybe_release_content(r.id);
                }
            }
        }
    }

    pub(in crate::replica) fn wake_proposers(&mut self, id: DataId) {
        let ready: Vec<Slot> = self
            .proposers
            .iter()
            .filter(|(_, a)| {
                a.waiting_content && {
                    let val = &a.prop.working().value;
                    batch::refs(val).iter().any(|r| r.id == id)
                        && self.check_refs(val).map_or(true, |m| m.is_empty())
                }
            })
            .map(|(s, _)| *s)
            .collect();
        for slot in ready {
            let refs =
                self.proposers.get(&slot).map(|a| batch::refs(&a.prop.working().value)).unwrap_or_default();
            self.send_requests(slot, false);
            for r in refs {
                self.maybe_release_content(r.id);
            }
        }
    }

    pub(in crate::replica) fn active_waiter_slot(&self, target: DataId) -> Option<Slot> {
        let mut min_slot: Option<Slot> = None;
        let mut bump = |s: Slot| {
            min_slot = Some(min_slot.map_or(s, |cur| cur.min(s)));
        };
        for &slot in self.fetching.missing_log.keys() {
            if let Some(d) = self.log.get(&slot)
                && batch::refs(&d.proposal.value).iter().any(|r| r.id == target)
            {
                bump(slot);
            }
        }
        for (&(slot, _), p) in &self.fetching.parked {
            if batch::refs(&p.proposal.value).iter().any(|r| r.id == target) {
                bump(slot);
            }
        }
        for pf in &self.fetching.pending_forwards {
            if pf.pieces.iter().any(|p| matches!(p, Piece::Ref(r) if r.id == target)) {
                bump(Slot(MAX_SLOT));
            }
        }
        for (&slot, a) in &self.proposers {
            if a.waiting_content && batch::refs(&a.prop.working().value).iter().any(|r| r.id == target) {
                bump(slot);
            }
        }
        min_slot
    }

    pub(in crate::replica) fn needed_data_slots(&self) -> BTreeMap<DataId, Slot> {
        let mut needed: BTreeMap<DataId, Slot> = BTreeMap::new();
        let mut bump = |id: DataId, slot: Slot| {
            needed.entry(id).and_modify(|s| *s = (*s).min(slot)).or_insert(slot);
        };
        for &slot in self.fetching.missing_log.keys() {
            if let Some(d) = self.log.get(&slot) {
                for r in batch::refs(&d.proposal.value) {
                    bump(r.id, slot);
                }
            }
        }
        for (&(slot, _), p) in &self.fetching.parked {
            for r in batch::refs(&p.proposal.value) {
                bump(r.id, slot);
            }
        }
        for pf in &self.fetching.pending_forwards {
            for p in &pf.pieces {
                if let Piece::Ref(r) = *p {
                    bump(r.id, Slot(MAX_SLOT));
                }
            }
        }
        for (&slot, a) in &self.proposers {
            if a.waiting_content {
                for r in batch::refs(&a.prop.working().value) {
                    bump(r.id, slot);
                }
            }
        }
        needed
    }

    pub(in crate::replica) fn release_committed_own_data(&mut self) {
        if self.fetching.own_data.is_empty() {
            return;
        }
        let mut released = Vec::new();
        let dedup = &self.dedup;
        self.fetching.own_data.retain(|&id, keys| {
            keys.retain(|&(o, inc, pid)| !dedup.contains(o, inc, pid));
            if keys.is_empty() {
                released.push(id);
                false
            } else {
                true
            }
        });
        for id in released {
            self.maybe_release_content(id);
        }
    }

    pub(super) fn still_kept(&self, id: DataId) -> bool {
        self.fetching.own_data.contains_key(&id)
            || self.entries.contains_ref(id)
            || self
                .fetching
                .pending_forwards
                .iter()
                .any(|pf| pf.pieces.iter().any(|p| matches!(p, Piece::Ref(r) if r.id == id)))
            || self
                .fetching
                .parked
                .values()
                .any(|p| batch::refs(&p.proposal.value).iter().any(|r| r.id == id))
            || self
                .proposers
                .values()
                .any(|a| a.waiting_content && batch::refs(&a.prop.working().value).iter().any(|r| r.id == id))
    }

    pub(in crate::replica) fn maybe_release_content(&mut self, id: DataId) {
        if !self.still_kept(id) {
            self.content.release(id);
        }
    }

    pub(in crate::replica) fn release_value_refs(&mut self, value: &Bytes) {
        for r in batch::refs(value) {
            self.maybe_release_content(r.id);
        }
    }

    #[cfg(test)]
    pub(in crate::replica) fn fetch_slot(&self, id: DataId) -> Option<Slot> {
        self.fetching.fetches.get(&id).map(|f| f.slot)
    }

    #[cfg(any(test, feature = "model"))]
    pub(in crate::replica) fn check_fetch_slots(&self) -> Result<(), alloc::string::String> {
        for (&id, f) in &self.fetching.fetches {
            if f.slot.0 > MAX_SLOT {
                return Err(alloc::format!("Q1: fetch {id:?} has out-of-range slot {}", f.slot.0));
            }
        }
        if !self.fetching.pending_forwards.is_empty() {
            let needed = self.needed_data_slots();
            for pf in &self.fetching.pending_forwards {
                for p in &pf.pieces {
                    if let Piece::Ref(r) = *p {
                        let expected = self.active_waiter_slot(r.id);
                        if needed.get(&r.id).copied() != expected {
                            return Err(alloc::format!(
                                "Q1: needed_data_slots {:?} disagrees with active_waiter_slot {:?} for {:?}",
                                needed.get(&r.id),
                                expected,
                                r.id
                            ));
                        }
                        if expected.is_none() {
                            return Err(alloc::format!(
                                "Q1: pending_forwards ref {:?} missing from active_waiter_slot",
                                r.id
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Cleans up content tracking when compaction raises the floor.
    pub(in crate::replica) fn raise_floor_content(&mut self, next: u64) {
        let floor = Slot(next);
        let mut released = Vec::new();
        self.fetching.parked.retain(|(s, _), p| {
            if *s >= floor {
                true
            } else {
                released.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                false
            }
        });
        self.fetching.missing_log = self.fetching.missing_log.split_off(&floor);
        self.fetching.mismatched_log = self.fetching.mismatched_log.split_off(&floor);
        if !self.fetching.fetches.is_empty() {
            let needed = self.needed_data_slots();
            self.fetching.fetches.retain(|id, f| {
                if let Some(&slot) = needed.get(id)
                    && slot >= floor
                {
                    f.slot = slot;
                    true
                } else {
                    false
                }
            });
        }
        for id in released {
            self.maybe_release_content(id);
        }
        self.content.raise_floor(next);
        self.content.prune_evicted(|origin| self.schedule.knows(origin));
        self.release_committed_own_data();
    }

    /// Drops transient fetch and parking state on storage fencing.
    pub(in crate::replica) fn fence_content(&mut self) {
        self.fetching.parked.clear();
        self.fetching.pending_forwards.clear();
        self.fetching.fetches.clear();
        self.fetching.missing_log.clear();
        self.fetching.mismatched_log.clear();
        self.fetching.own_data.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Parked, PendingForward};
    use crate::api::{Action, Config, Input};
    use crate::batch::{self, DataId, Entry, Item, Kind, Piece, Ref};
    use crate::codec::Body;
    use crate::crc::crc32c;
    use crate::proposal::{Proposal, ValueKey};
    use crate::replica::tests::{data_id, from_peer};
    use crate::replica::{Decision, Replica};
    use crate::types::{NodeId, ProposalId, Slot, Timestamp};
    use alloc::vec::Vec;
    use bytes::Bytes;

    #[test]
    fn waiter_retention_compaction_and_fencing_invariants() {
        let mk = |seq: u64| {
            let e = Entry {
                origin: NodeId(2),
                incarnation: 1,
                id: ProposalId(seq),
                payload: Bytes::from(alloc::vec![seq as u8; 70]),
            };
            let bytes = batch::encode(&[Item { entry: e, kind: Kind::App }]);
            let id = data_id(2, seq);
            let rf = Ref { id, len: bytes.len() as u32, crc: crc32c(&bytes) };
            (id, bytes, rf)
        };
        let (id_a, bytes_a, ref_a) = mk(20);
        let (id_b, bytes_b, ref_b) = mk(21);
        let other_id = data_id(2, 99);
        let prop_ab = Proposal {
            priority: 0,
            key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 20 },
            value: batch::encode_pieces(&[Piece::Ref(ref_a), Piece::Ref(ref_b)]),
        };

        let mut c = Config::new([3; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1), NodeId(2)], [9; 32]);
        c.max_batch_bytes = 128;
        c.max_in_flight_slots = 1;
        c.inline_batch_bytes = 64;
        let mut r = Replica::new(c, [], Timestamp(0)).unwrap();
        let mut out = Vec::new();
        r.poll_actions(&mut out);
        for a in out.drain(..) {
            if let Action::Persist { id, .. } = a {
                r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
            }
        }

        // `active_waiter_slot` across missing_log, parked, and waiting proposers.
        assert_eq!(r.active_waiter_slot(id_a), None);
        r.log.insert(Slot(5), Decision::new(prop_ab.clone()));
        r.fetching.missing_log.insert(Slot(5), None);
        assert_eq!(r.active_waiter_slot(id_a), Some(Slot(5)));
        assert_eq!(r.active_waiter_slot(other_id), None);
        r.fetching.missing_log.clear();
        r.log.clear();

        r.fetching.parked.insert((Slot(3), NodeId(2)), Parked { step: 4, proposal: prop_ab.clone() });
        assert_eq!(r.active_waiter_slot(id_a), Some(Slot(3)));
        assert_eq!(r.active_waiter_slot(other_id), None);
        assert!(r.still_kept(id_a));
        assert!(!r.still_kept(other_id));
        r.fetching.parked.clear();

        r.propose(Timestamp(2), Bytes::from_static(b"p")).unwrap();
        r.poll_actions(&mut out);
        for a in out.drain(..) {
            if let Action::Persist { id, .. } = a {
                r.handle(Timestamp(2), Input::Persisted(id)).unwrap();
            }
        }
        let reply = Body::RecordReply {
            slot: Slot(0),
            req_step: 4,
            step: 5,
            first: Some(crate::codec::WireProposal {
                priority: 9,
                key: prop_ab.key,
                value: Some(prop_ab.value.clone()),
            }),
            prev_agg: None,
        };
        r.handle(Timestamp(3), from_peer(2, 0, reply)).unwrap();
        r.poll_actions(&mut out);
        out.clear();
        assert_eq!(r.active_waiter_slot(id_a), Some(Slot(0)));
        assert_eq!(r.active_waiter_slot(other_id), None);
        assert!(r.still_kept(id_a));
        assert!(!r.still_kept(other_id));
        r.fetching.fetches.get_mut(&id_b).unwrap().sent = false;
        r.wake_proposers(id_a);
        assert!(!r.fetching.fetches[&id_b].sent, "partial wake must not prematurely send fetch for sibling");
        r.proposers.get_mut(&Slot(0)).unwrap().waiting_content = false;
        assert_eq!(r.active_waiter_slot(id_a), None);
        assert!(!r.still_kept(id_a));
        r.proposers.clear();
        r.fetching.fetches.clear();

        // `release_committed_own_data` drops own_data once its entries commit, permitting eviction.
        r.content.insert(id_a, bytes_a);
        r.content.keep(id_a);
        let own_key = (NodeId(2), 1, ProposalId(20));
        r.fetching.own_data.insert(id_a, alloc::vec![own_key]);
        r.release_committed_own_data();
        assert!(r.fetching.own_data.contains_key(&id_a));
        r.dedup.first_time(own_key.0, own_key.1, own_key.2);
        r.release_committed_own_data();
        assert!(!r.fetching.own_data.contains_key(&id_a));
        r.content.insert(data_id(2, 200), Bytes::from(alloc::vec![0u8; 80]));
        r.content.insert(data_id(2, 201), Bytes::from(alloc::vec![0u8; 80]));
        assert!(r.content.get(&id_a).is_none());

        // `raise_floor_content` prunes parked < floor, keeps parked >= floor, and drops orphaned fetches.
        r.content.insert(id_b, bytes_b);
        r.content.keep(id_b);
        let single_a = Proposal {
            priority: 0,
            key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 20 },
            value: batch::encode_pieces(&[Piece::Ref(ref_a)]),
        };
        let single_b = Proposal {
            priority: 0,
            key: ValueKey { origin: NodeId(2), incarnation: 1, seq: 21 },
            value: batch::encode_pieces(&[Piece::Ref(ref_b)]),
        };
        r.fetching.parked.insert((Slot(1), NodeId(2)), Parked { step: 4, proposal: single_b });
        r.fetching.parked.insert((Slot(4), NodeId(2)), Parked { step: 4, proposal: single_a });
        r.fetch_refs(Slot(1), NodeId(2), &[ref_a, ref_b]);
        assert_eq!(r.fetch_slot(id_a), Some(Slot(1)));
        assert_eq!(r.fetch_slot(id_b), Some(Slot(1)));

        r.raise_floor_content(4);
        assert!(!r.fetching.parked.contains_key(&(Slot(1), NodeId(2))));
        assert!(r.fetching.parked.contains_key(&(Slot(4), NodeId(2))));
        assert_eq!(r.fetch_slot(id_a), Some(Slot(4)));
        assert_eq!(r.fetch_slot(id_b), None, "orphaned fetch must be dropped below floor");

        // `fence_content` clears all transient fetch/parking maps.
        r.fetching.pending_forwards.push(PendingForward {
            from: NodeId(1),
            seq: 0,
            to_pending: false,
            pieces: Vec::new(),
            expires_at: Timestamp(10),
        });
        r.fetching.missing_log.insert(Slot(6), None);
        r.fetching.mismatched_log.insert(Slot(7));
        r.fetching.own_data.insert(DataId { origin: NodeId(9), incarnation: 1, seq: 0 }, Vec::new());
        r.fence_content();
        assert!(r.fetching.parked.is_empty());
        assert!(r.fetching.fetches.is_empty());
        assert!(r.fetching.pending_forwards.is_empty());
        assert!(r.fetching.missing_log.is_empty());
        assert!(r.fetching.mismatched_log.is_empty());
        assert!(r.fetching.own_data.is_empty());
    }
}
