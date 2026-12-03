//! `Entries.tla` trace tracker state and `TraceHook` implementation.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use bytes::Bytes;

use super::TraceHook;
use super::entries_render::{EntriesEntry, EntriesEvent};
use crate::api::Action;
use crate::batch::{self, Piece};
use crate::codec::Body;
use crate::proposal::ValueKey;
use crate::replica::Replica;
use crate::types::{NodeId, ProposalId};

pub(super) const ORIGIN: usize = 0;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct TlaBatch {
    pub(super) ents: BTreeSet<usize>,
    pub(super) slot: Option<u64>,
    pub(super) handed: bool,
}

pub(super) struct PendingDecided {
    pub(super) winner: usize,
    pub(super) key: ValueKey,
    pub(super) won: BTreeSet<usize>,
}

pub(super) struct EntriesTracker {
    pub(super) n_entries: usize,
    entry_map: BTreeMap<(NodeId, u64, ProposalId), usize>,
    pub(super) entry_keys: Vec<(NodeId, u64, ProposalId)>,
    pub(super) submitted: BTreeSet<usize>,
    pub(super) pending: Vec<BTreeSet<usize>>,
    pub(super) relayed: Vec<BTreeSet<usize>>,
    pub(super) fwd: BTreeSet<usize>,
    pub(super) batches: Vec<BTreeMap<u64, TlaBatch>>,
    pub(super) msgs: BTreeSet<(usize, BTreeSet<usize>)>,
    pub(super) susp: BTreeSet<usize>,
    pub(super) aside: Vec<bool>,
    pub(super) order: [usize; 3],
    pub(super) order1: [usize; 3],
    pub(super) order2: [usize; 3],
    pub(super) dedup: BTreeSet<usize>,
    pub(super) count: Vec<u64>,
    pub(super) lost: BTreeSet<usize>,
    pub(super) left_loss: u64,
    pub(super) left_aside: u64,
    pub(super) left_handover: u64,
    pub(super) left_drop: u64,
    pub(super) max_tla_slot: u64,
    pub(super) rust_to_tla: BTreeMap<u64, u64>,
    pub(super) decided_rust: BTreeMap<u64, PendingDecided>,
    pub(super) seen_log: Vec<BTreeSet<u64>>,
    pub(super) emitted: Vec<u64>,
    pub(super) last_resends: [u64; 3],
    pub(super) pending_forward: Option<(usize, BTreeSet<usize>)>,
    pub(super) entries: Vec<EntriesEntry>,
}

impl EntriesTracker {
    pub(super) fn new(order1: [usize; 3], order2: [usize; 3]) -> Self {
        Self {
            n_entries: 0,
            entry_map: BTreeMap::new(),
            entry_keys: Vec::new(),
            submitted: BTreeSet::new(),
            pending: alloc::vec![BTreeSet::new(); 3],
            relayed: alloc::vec![BTreeSet::new(); 3],
            fwd: BTreeSet::new(),
            batches: alloc::vec![BTreeMap::new(); 3],
            msgs: BTreeSet::new(),
            susp: BTreeSet::new(),
            aside: alloc::vec![false; 3],
            order: order1,
            order1,
            order2,
            dedup: BTreeSet::new(),
            count: Vec::new(),
            lost: BTreeSet::new(),
            left_loss: 0,
            left_aside: 0,
            left_handover: 0,
            left_drop: 0,
            max_tla_slot: 0,
            rust_to_tla: BTreeMap::new(),
            decided_rust: BTreeMap::new(),
            seen_log: alloc::vec![BTreeSet::new(); 3],
            emitted: alloc::vec![0; 3],
            last_resends: [0; 3],
            pending_forward: None,
            entries: Vec::new(),
        }
    }

    pub(super) fn target(&self, r: usize) -> usize {
        let susp = |n: usize| r == ORIGIN && self.susp.contains(&n);
        let first = self.order.iter().copied().find(|&n| n == r || !susp(n)).unwrap_or(r);
        if first == r && self.aside[r] {
            let pos = self.order.iter().position(|&n| n == r).unwrap_or(0);
            self.order[pos + 1..].iter().copied().find(|&n| !susp(n)).unwrap_or(r)
        } else {
            first
        }
    }

    pub(super) fn direct(&self, r: usize) -> bool {
        self.target(r) == r
    }

    pub(super) fn leads(&self, r: usize) -> bool {
        self.order[0] == r
    }

    pub(super) fn alloc_tla_slot(&mut self, rust_s: u64) -> u64 {
        if let Some(&tla_s) = self.rust_to_tla.get(&rust_s) {
            return tla_s;
        }
        let used: BTreeSet<u64> = self.rust_to_tla.values().copied().collect();
        let mut s = 0;
        while used.contains(&s) {
            s += 1;
        }
        self.rust_to_tla.insert(rust_s, s);
        self.max_tla_slot = self.max_tla_slot.max(s);
        s
    }

    pub(super) fn maybe_free_tla_slot(&mut self, rust_s: u64, replicas: &[Option<Replica>]) {
        let Some(&tla_s) = self.rust_to_tla.get(&rust_s) else { return };
        if self.batches.iter().any(|m| m.values().any(|b| b.slot == Some(tla_s))) {
            return;
        }
        let all_past = (0..3).all(|i| {
            self.seen_log[i].contains(&rust_s)
                && replicas[i].as_ref().is_none_or(|r| r.emitted_index() > rust_s)
        });
        if all_past {
            self.rust_to_tla.remove(&rust_s);
        }
    }

    fn intern(&mut self, key: (NodeId, u64, ProposalId)) -> Option<usize> {
        if key.0.0 as usize != ORIGIN {
            return None;
        }
        if let Some(&e) = self.entry_map.get(&key) {
            return Some(e);
        }
        self.n_entries += 1;
        let id = self.n_entries;
        self.entry_map.insert(key, id);
        self.entry_keys.push(key);
        self.count.push(0);
        Some(id)
    }

    pub(super) fn r_has_committed(&self, r: &Replica, e: usize) -> bool {
        let k = self.entry_keys[e - 1];
        r.log_state.dedup().contains(k.0, k.1, k.2)
    }

    pub(super) fn ents_of(
        &mut self,
        keys: impl Iterator<Item = (NodeId, u64, ProposalId)>,
    ) -> BTreeSet<usize> {
        keys.filter_map(|k| self.intern(k)).collect()
    }

    pub(super) fn value_ents(&mut self, value: &Bytes) -> BTreeSet<usize> {
        let Ok(pieces) = batch::decode_pieces(value) else { return BTreeSet::new() };
        let mut out = BTreeSet::new();
        for p in pieces {
            if let Piece::Entry(i) = p
                && let Some(e) = self.intern(i.key())
            {
                out.insert(e);
            }
        }
        out
    }

    pub(super) fn push(&mut self, event: EntriesEvent) {
        let batch_sets: Vec<BTreeSet<TlaBatch>> =
            self.batches.iter().map(|m| m.values().cloned().collect()).collect();
        self.entries.push(EntriesEntry {
            event,
            submitted: self.submitted.clone(),
            pending: self.pending.clone(),
            relayed: self.relayed.clone(),
            fwd: self.fwd.clone(),
            batches: batch_sets,
            msgs: self.msgs.clone(),
            susp: self.susp.clone(),
            aside: self.aside.clone(),
            order: self.order,
            dedup: self.dedup.clone(),
            count: self.count.clone(),
            lost: self.lost.clone(),
            left: [self.left_loss, self.left_aside, self.left_handover, self.left_drop],
        });
    }

    pub(super) fn check_submits(&mut self, r: &Replica) {
        if r.id().0 as usize != ORIGIN {
            return;
        }
        let mut newly = Vec::new();
        for k in r.entries.pending_keys() {
            if k.0.0 as usize == ORIGIN && k.1 == r.incarnation() {
                let e = self.intern(k).expect("origin entry");
                if !self.submitted.contains(&e) {
                    newly.push(e);
                }
            }
        }
        for (id, _) in r.entries.forwarded_since() {
            let k = (NodeId(ORIGIN as u32), r.incarnation(), id);
            if let Some(e) = self.intern(k)
                && !self.submitted.contains(&e)
            {
                newly.push(e);
            }
        }
        for b in r.entries.batch_views() {
            for k in b.entries {
                if k.0.0 as usize == ORIGIN && k.1 == r.incarnation() {
                    let e = self.intern(k).expect("origin entry");
                    if !self.submitted.contains(&e) {
                        newly.push(e);
                    }
                }
            }
        }
        newly.sort_unstable();
        newly.dedup();
        for e in newly {
            self.submitted.insert(e);
            self.pending[ORIGIN].insert(e);
            self.push(EntriesEvent::Submit { e });
        }
    }
}

impl TraceHook for EntriesTracker {
    fn on_init(&mut self, _replicas: &[Option<Replica>], _disks: &[Vec<Bytes>]) {
        self.push(EntriesEvent::Init);
    }

    fn on_drop_net(&mut self, _from: usize, to: usize, body: &Body) {
        if let Body::Forward { batch, .. } = body {
            let ents = self.value_ents(batch);
            if !ents.is_empty() {
                self.msgs.remove(&(to, ents.clone()));
                self.lost.extend(&ents);
                self.left_drop += 1;
                self.push(EntriesEvent::Drop { to, ents });
            }
        }
    }

    fn on_pre_deliver(&mut self, _from: usize, to: usize, body: &Body, _replicas: &[Option<Replica>]) {
        if let Body::Forward { batch, .. } = body {
            let ents = self.value_ents(batch);
            if !ents.is_empty() {
                self.pending_forward = Some((to, ents));
            }
        }
    }

    fn on_post_replica(
        &mut self,
        node: usize,
        actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        self.sync_node(node, actions, replicas);
    }

    fn on_post_persist(
        &mut self,
        node: usize,
        actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        self.sync_node(node, actions, replicas);
    }
}
