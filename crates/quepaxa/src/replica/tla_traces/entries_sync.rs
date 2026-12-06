//! Synchronizing `Replica::entries` transitions into `EntriesTracker`.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use super::entries::{EntriesTracker, ORIGIN, PendingDecided, TlaBatch};
use super::entries_render::EntriesEvent;
use crate::api::Action;
use crate::codec::Body;
use crate::proposal::ValueKey;
use crate::replica::Replica;
use crate::types::{NodeId, Slot};

type CurBatches = BTreeMap<u64, (ValueKey, Option<u64>, bool, BTreeSet<usize>)>;

impl EntriesTracker {
    pub(super) fn sync_node(&mut self, node: usize, actions: &[Action], replicas: &[Option<Replica>]) {
        let Some(r) = replicas[node].as_ref() else { return };
        self.check_submits(r);
        let cur_batches: CurBatches = r
            .entries
            .batch_views()
            .into_iter()
            .filter_map(|b| {
                let es = self.ents_of(b.entries.into_iter());
                (!es.is_empty()).then_some((b.seq, (b.key, b.slot, b.handed, es)))
            })
            .collect();

        self.sync_hear_and_forward_delivery(node, r, &cur_batches);

        self.sync_decided_and_emitted(node, r, &cur_batches, replicas);
        self.sync_handover_and_aside(node, r);
        self.sync_outbound_and_drive(node, actions, r, &cur_batches);
        self.assert_matches_replica(node, r, &cur_batches);
    }

    fn sync_hear_and_forward_delivery(&mut self, node: usize, r: &Replica, cur_batches: &CurBatches) {
        if node == ORIGIN {
            let cur_susp: BTreeSet<usize> = r.watch.suspected_ids().map(|n| n.0 as usize).collect();
            let heard: Vec<usize> = self.susp.difference(&cur_susp).copied().collect();
            for n in heard {
                self.susp.remove(&n);
                self.push(EntriesEvent::Hear { n });
            }
        } else {
            assert!(r.watch.suspected_ids().next().is_none(), "non-origin node {node} must not suspect");
        }
        if let Some((to, ents)) = self.pending_forward.take() {
            assert_eq!(to, node);
            self.msgs.remove(&(to, ents.clone()));
            let cur_p = self.ents_of(r.entries.pending_keys());
            let cur_rel = self.ents_of(r.entries.relayed_keys());
            let new_batched: BTreeSet<usize> = cur_batches
                .iter()
                .filter(|(seq, _)| !self.batches[node].contains_key(seq))
                .flat_map(|(_, (_, _, _, es))| es.iter().copied())
                .collect();
            let fresh: BTreeSet<usize> = ents
                .iter()
                .copied()
                .filter(|e| {
                    !self.dedup.contains(e)
                        || cur_p.contains(e)
                        || cur_rel.contains(e)
                        || new_batched.contains(e)
                })
                .collect();
            if self.leads(node) || self.aside[node] {
                self.pending[node].extend(&fresh);
            } else {
                self.relayed[node].extend(&fresh);
            }
            let ev = if node == ORIGIN {
                EntriesEvent::HandBack { to, ents, kept: fresh }
            } else {
                EntriesEvent::Deliver { to, ents, kept: fresh }
            };
            self.push(ev);
        }
    }

    fn sync_decided_and_emitted(
        &mut self,
        node: usize,
        r: &Replica,
        cur_batches: &CurBatches,
        replicas: &[Option<Replica>],
    ) {
        let mut new_slots: Vec<u64> =
            r.log_state.log_slots().into_iter().filter(|s| !self.seen_log[node].contains(s)).collect();
        new_slots.sort_unstable();
        for rust_s in new_slots {
            self.seen_log[node].insert(rust_s);
            let p = r.log_state.decision_proposal(Slot(rust_s)).expect("decided slot");
            let won = self.value_ents(&p.value);
            let winner = p.key.origin.0 as usize;
            let first = !self.decided_rust.contains_key(&rust_s);
            let has_any = self.rust_to_tla.contains_key(&rust_s);
            if first {
                self.decided_rust.insert(rust_s, PendingDecided { winner, key: p.key, won: won.clone() });
            }
            if won.is_empty() && !has_any {
                continue;
            }
            let tla_s = self.alloc_tla_slot(rust_s);
            if first {
                let win = winner == node
                    && self.batches[node].values().any(|b| b.slot == Some(tla_s) && b.ents == won);
                if win {
                    let applied_here = r.emitted_index() > rust_s
                        && !cur_batches.values().any(|(_, sl, _, es)| *sl == Some(rust_s) && *es == won);
                    let resolve_fwd = applied_here && node == ORIGIN;
                    for &e in &won {
                        if self.dedup.insert(e) {
                            self.count[e - 1] += 1;
                        }
                    }
                    if resolve_fwd {
                        for e in &won {
                            self.fwd.remove(e);
                        }
                    }
                    if applied_here {
                        let win_seq = self.batches[node]
                            .iter()
                            .find(|(_, b)| b.slot == Some(tla_s) && b.ents == won)
                            .map(|(seq, _)| *seq)
                            .expect("winning batch");
                        self.batches[node].remove(&win_seq);
                    }
                    self.push(EntriesEvent::DecideWin { s: tla_s, w: node, applied_here, resolve_fwd });
                    continue;
                }
                let has_batch = self.batches.iter().any(|m| m.values().any(|b| b.slot == Some(tla_s)));
                if has_batch {
                    self.left_loss += 1;
                }
                self.push(EntriesEvent::DecideLose { s: tla_s, w: winner, has_batch });
            }
            self.settle_loser_on(node, rust_s, tla_s, cur_batches, r);
        }

        let mut check_slots = Vec::new();
        while self.emitted[node] < r.emitted_index() {
            check_slots.push(self.emitted[node]);
            self.emitted[node] += 1;
        }
        for rust_s in check_slots {
            if let Some(&tla_s) = self.rust_to_tla.get(&rust_s) {
                let won = self.decided_rust[&rust_s].won.clone();
                let batch_seq = self.batches[node]
                    .iter()
                    .find(|(_, b)| b.slot == Some(tla_s) && b.ents == won)
                    .map(|(seq, _)| *seq);
                let resolve_fwd = node == ORIGIN && won.iter().any(|e| self.fwd.contains(e));
                if batch_seq.is_some() || resolve_fwd {
                    if let Some(seq) = batch_seq {
                        self.batches[node].remove(&seq);
                    }
                    if resolve_fwd {
                        for e in &won {
                            self.fwd.remove(e);
                        }
                    }
                    self.push(EntriesEvent::CommitWin { r: node, s: tla_s, resolve_fwd, ents: won });
                }
            }
            self.maybe_free_tla_slot(rust_s, replicas);
        }
    }

    fn sync_handover_and_aside(&mut self, node: usize, r: &Replica) {
        if self.order == self.order1
            && node == self.order1[0]
            && !r.leads_now()
            && self.order1[0] != self.order2[0]
        {
            let old = self.order[0];
            let unstarted: Vec<u64> =
                self.batches[old].iter().filter(|(_, b)| b.slot.is_none()).map(|(s, _)| *s).collect();
            let mut moved = BTreeSet::new();
            for seq in unstarted {
                if let Some(b) = self.batches[old].remove(&seq) {
                    moved.extend(b.ents.difference(&self.dedup).copied());
                }
            }
            self.order = self.order2;
            self.pending[old].extend(moved);
            self.aside[old] = false;
            self.left_handover += 1;
            self.push(EntriesEvent::Handover);
        }

        if r.watch.is_aside() != self.aside[node] {
            if r.watch.is_aside() {
                self.aside[node] = true;
                self.left_aside += 1;
                let mut back = core::mem::take(&mut self.relayed[node]);
                let mut batch_keep = BTreeSet::new();
                let seqs: Vec<u64> = self.batches[node].keys().copied().collect();
                for seq in seqs {
                    let ents = self.batches[node][&seq].ents.clone();
                    let keep: Vec<usize> =
                        ents.into_iter().filter(|&e| !self.r_has_committed(r, e)).collect();
                    batch_keep.extend(keep);
                    let b = self.batches[node].get_mut(&seq).expect("seq");
                    if b.slot.is_some() {
                        b.handed = true;
                    } else {
                        self.batches[node].remove(&seq);
                    }
                }
                back.extend(&batch_keep);
                self.pending[node].extend(back);
                self.push(EntriesEvent::StepAside { r: node, keep: batch_keep });
            } else {
                self.aside[node] = false;
                self.push(EntriesEvent::Back { r: node });
            }
        }
    }

    fn sync_outbound_and_drive(
        &mut self,
        node: usize,
        actions: &[Action],
        r: &Replica,
        cur_batches: &CurBatches,
    ) {
        let mut resend_left = r.metrics().forward_resends - self.last_resends[node];
        self.last_resends[node] = r.metrics().forward_resends;
        for a in actions {
            if resend_left > 0
                && let Action::Send(out) = a
                && let Ok(pkt) = crate::codec::Packet::decode(&out.frame.to_bytes(), &r.wire)
            {
                for body in pkt.bodies {
                    let Body::Forward { batch, .. } = body else { continue };
                    let ents = self.value_ents(&batch);
                    if !ents.is_empty() && resend_left > 0 {
                        resend_left -= 1;
                        self.msgs.insert((out.to.0 as usize, ents.clone()));
                        self.push(EntriesEvent::Resend { to: out.to.0 as usize, ents });
                    }
                }
            }
        }

        if node == ORIGIN {
            let cur_susp: BTreeSet<usize> = r.watch.suspected_ids().map(|n| n.0 as usize).collect();
            if cur_susp != self.susp {
                assert!(self.susp.is_subset(&cur_susp));
                let target = self.target(ORIGIN);
                if target != ORIGIN {
                    self.susp.insert(target);
                }
                self.pending[ORIGIN].extend(core::mem::take(&mut self.fwd));
                self.push(EntriesEvent::Suspect);
            }
            let cur_fwd = self.ents_of(
                r.entries.forwarded_since().map(|(id, _)| (NodeId(ORIGIN as u32), r.incarnation(), id)),
            );
            let hedged: Vec<usize> = self
                .fwd
                .difference(&cur_fwd)
                .copied()
                .filter(|e| !self.pending[ORIGIN].contains(e) || self.aside[ORIGIN])
                .collect();
            for e in hedged {
                self.fwd.remove(&e);
                if self.aside[ORIGIN] {
                    self.pending[ORIGIN].insert(e);
                } else {
                    self.relayed[ORIGIN].insert(e);
                }
                self.push(EntriesEvent::Late { e });
            }
        }

        let cur_pending = self.ents_of(r.entries.pending_keys());
        if !self.direct(node) && !self.pending[node].is_empty() && cur_pending.is_empty() {
            let pending_list: Vec<usize> = self.pending[node].iter().copied().collect();
            let sent: BTreeSet<usize> =
                pending_list.into_iter().filter(|&e| !self.r_has_committed(r, e)).collect();
            if !sent.is_empty() {
                let to = self.target(node);
                self.msgs.insert((to, sent.clone()));
                if node == ORIGIN {
                    self.fwd.extend(&sent);
                }
            }
            self.pending[node].clear();
            self.push(EntriesEvent::Forward { r: node, sent });
        }

        let dead: Vec<u64> = self.batches[node]
            .iter()
            .filter(|(seq, b)| b.slot.is_none() && !cur_batches.contains_key(seq))
            .map(|(seq, _)| *seq)
            .collect();
        if !dead.is_empty() {
            for seq in dead {
                self.batches[node].remove(&seq);
            }
            self.push(EntriesEvent::Prune { r: node });
        }

        let mut newly_slotted: Vec<(u64, u64, BTreeSet<usize>)> = cur_batches
            .iter()
            .filter_map(|(&seq, &(_k, opt_s, _, ref es))| {
                opt_s
                    .filter(|_| !self.batches[node].get(&seq).is_some_and(|b| b.slot.is_some()))
                    .map(|s| (seq, s, es.clone()))
            })
            .collect();
        newly_slotted.sort_unstable_by_key(|x| x.0);
        for (seq, rust_s, es) in newly_slotted {
            let tla_s = self.alloc_tla_slot(rust_s);
            let contended = self
                .batches
                .iter()
                .enumerate()
                .any(|(q, m)| q != node && m.values().any(|b| b.slot == Some(tla_s)));
            let waiting = self.batches[node].contains_key(&seq);
            let starts = waiting
                || !self.relayed[node].is_empty()
                || (self.direct(node) && !self.pending[node].is_empty());
            if starts && contended {
                self.left_loss += 1;
            }
            self.batches[node].retain(|_, b| b.slot.is_some() || !b.ents.is_subset(&self.dedup));
            if waiting {
                self.batches[node].get_mut(&seq).expect("waiting").slot = Some(tla_s);
            } else {
                self.relayed[node].clear();
                if self.direct(node) {
                    self.pending[node].clear();
                }
                self.batches[node]
                    .insert(seq, TlaBatch { ents: es.clone(), slot: Some(tla_s), handed: false });
            }
            self.push(EntriesEvent::Drive { r: node, s: tla_s, take: es });
        }
    }

    fn settle_loser_on(
        &mut self,
        node: usize,
        rust_s: u64,
        tla_s: u64,
        cur_batches: &CurBatches,
        r: &Replica,
    ) {
        let win_key = self.decided_rust[&rust_s].key;
        let winner = self.decided_rust[&rust_s].winner;
        let Some((&seq, b)) = self.batches[node].iter().find(|(_, b)| b.slot == Some(tla_s)) else {
            return;
        };
        if cur_batches.get(&seq).is_some_and(|(k, sl, _, _)| *k == win_key && *sl == Some(tla_s)) {
            return;
        }
        let b_clone = b.clone();
        let keep: BTreeSet<usize> = if self.direct(node) {
            self.batches[node].get_mut(&seq).expect("b").slot = None;
            b_clone.ents.clone()
        } else {
            self.batches[node].remove(&seq);
            let cur_p = self.ents_of(r.entries.pending_keys());
            let cur_rel = self.ents_of(r.entries.relayed_keys());
            b_clone
                .ents
                .iter()
                .copied()
                .filter(|e| cur_p.contains(e) || cur_rel.contains(e) || !self.dedup.contains(e))
                .collect()
        };
        let dec_r =
            !self.direct(node) && winner == self.target(node) && !b_clone.handed && !keep.is_empty() && {
                let cur_p = self.ents_of(r.entries.pending_keys());
                node != ORIGIN && keep.is_subset(&cur_p)
            };
        if !self.direct(node) {
            if node == ORIGIN {
                self.pending[node].extend(&keep);
            } else if !b_clone.handed {
                if dec_r {
                    self.pending[node].extend(&keep);
                } else {
                    self.relayed[node].extend(&keep);
                }
            }
        }
        self.push(EntriesEvent::LoseSlot { r: node, s: tla_s, keep, dec_r });
    }

    fn assert_matches_replica(&mut self, node: usize, r: &Replica, cur_batches: &CurBatches) {
        let cur_p = self.ents_of(r.entries.pending_keys());
        assert_eq!(self.pending[node], cur_p, "pending mismatch on n{node}");
        let cur_rel = self.ents_of(r.entries.relayed_keys());
        assert_eq!(self.relayed[node], cur_rel, "relayed mismatch on n{node}");
        if node == ORIGIN {
            let cur_fwd = self.ents_of(
                r.entries.forwarded_since().map(|(id, _)| (NodeId(ORIGIN as u32), r.incarnation(), id)),
            );
            assert_eq!(self.fwd, cur_fwd, "fwd mismatch on origin");
        }
        assert_eq!(self.aside[node], r.watch.is_aside(), "aside mismatch on n{node}");
        let mut expected = BTreeSet::new();
        for (_k, sl, handed, es) in cur_batches.values() {
            let tla_sl = sl.map(|s| self.rust_to_tla[&s]);
            expected.insert(TlaBatch { ents: es.clone(), slot: tla_sl, handed: *handed });
        }
        let actual: BTreeSet<TlaBatch> = self.batches[node].values().cloned().collect();
        assert_eq!(actual, expected, "batches mismatch on n{node}");
    }
}
