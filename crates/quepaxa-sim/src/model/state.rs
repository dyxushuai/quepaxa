use std::collections::{BTreeSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use bytes::Bytes;
use quepaxa::inspect::FastHasher;
use quepaxa::{Action, DropReason, NodeId, ProposalId, Replica, Slot, Timestamp};

use super::{Event, KIND_DATA, MNode, PersistData, config, ids};

#[derive(Clone)]
pub(super) struct State {
    pub(super) nodes: Vec<Arc<MNode>>,
    pub(super) touched: u64,
    pub(super) events: VecDeque<Event>,
    pub(super) deviations: u32,
    pub(super) crashes: u32,
    pub(super) isolated: Option<usize>,
    pub(super) directed_cuts: BTreeSet<(usize, usize)>,
    pub(super) asymmetric_partitions: bool,
    pub(super) down: Option<usize>,
    pub(super) inline_batch_bytes: u32,
    pub(super) drop_data_to: Option<usize>,
    pub(super) crash_after_warmup: Option<usize>,
    pub(super) crash_on_parked: Option<usize>,
    pub(super) compact_on_commit: bool,
    pub(super) history: Arc<crate::invariants::History>,
    pub(super) custody: Arc<crate::custody::Custody>,
    pub(super) ledger: Arc<crate::invariants::Ledger>,
    /// Payloads that must eventually commit: client writes, minus those whose replica
    /// crashed before committing them (the client retries those as new payloads).
    pub(super) required: Arc<Vec<Bytes>>,
    /// Replicas still to request a read once a write is acknowledged.
    pub(super) read_at: Vec<usize>,
    pub(super) depth: usize,
    pub(super) slow_disk: Option<usize>,
    pub(super) slow_net: Option<usize>,
    pub(super) later: Vec<usize>,
    pub(super) silenced: Option<usize>,
    pub(super) link_delay: u64,
    /// Writes in `proposals` not yet acknowledged; `later` and `silenced` wait for them.
    pub(super) warmup: BTreeSet<Bytes>,
    /// An entry committed in a deputy's batch (not part of the fingerprint: coverage only).
    pub(super) deputy: bool,
    /// The members of epoch 0 (the other replicas are spares) and every applied epoch.
    pub(super) epochs: crate::invariants::Epochs,
    /// The membership change to make (its members), and the proposal awaiting `Committed`
    /// and where (it is in no `Commit`).
    pub(super) reconfigure: Option<Vec<NodeId>>,
    pub(super) change: Option<(usize, ProposalId)>,
    /// A competing membership change on the same base.
    pub(super) rival: Option<Vec<NodeId>>,
    pub(super) rival_change: Option<(usize, ProposalId)>,
}

/// Extracts the first Wire v5 sub-message kind from `bytes`.
pub(super) fn first_wire_sub_kind(bytes: &[u8]) -> Option<u8> {
    find_wire_sub_kind(bytes, |_| true)
}

/// Returns `true` if `bytes` is a Wire v5 packet containing at least one `target_kind` sub-message.
pub(super) fn contains_wire_kind(bytes: &[u8], target_kind: u8) -> bool {
    find_wire_sub_kind(bytes, |k| k == target_kind).is_some()
}

fn find_wire_sub_kind(bytes: &[u8], mut pred: impl FnMut(u8) -> bool) -> Option<u8> {
    if bytes.len() < 50 || bytes[0..2] != *b"QP" || bytes[2] != 5 {
        return None;
    }
    let msg_count = u16::from_le_bytes([bytes[48], bytes[49]]) as usize;
    let mut pos = 50usize;
    if (bytes[3] & 0x02) != 0 {
        let ext = bytes.get(pos..pos.checked_add(2)?)?;
        let ext_len = u16::from_le_bytes([ext[0], ext[1]]) as usize;
        pos = pos.checked_add(2)?.checked_add(ext_len)?;
        if pos > bytes.len() {
            return None;
        }
    }
    for _ in 0..msg_count {
        let sub = bytes.get(pos..pos.checked_add(6)?)?;
        let kind = sub[0];
        let sub_len = u32::from_le_bytes([sub[2], sub[3], sub[4], sub[5]]) as usize;
        let next = pos.checked_add(6)?.checked_add(sub_len)?;
        if next > bytes.len() {
            return None;
        }
        if pred(kind) {
            return Some(kind);
        }
        pos = next;
    }
    None
}

impl State {
    pub(super) fn node_mut(&mut self, i: usize) -> &mut MNode {
        debug_assert!(i < 64, "model checker touched bitmask requires < 64 nodes");
        self.touched |= 1u64 << i;
        Arc::make_mut(&mut self.nodes[i])
    }

    pub(super) fn fingerprint(&self) -> u64 {
        debug_assert_eq!(self.touched, 0, "fingerprint read with stale node cache");
        let mut h = FastHasher::default();
        for n in &self.nodes {
            n.node_fp.hash(&mut h);
        }
        (
            &self.events,
            self.slow_disk,
            self.slow_net,
            &self.later,
            self.silenced,
            (self.down, self.crash_on_parked, &self.warmup, &self.epochs, self.change, self.rival_change),
            self.deviations,
            self.crashes,
            (self.isolated, &self.directed_cuts),
            &*self.ledger,
            &*self.history,
            &self.read_at,
        )
            .hash(&mut h);
        h.finish()
    }

    pub(super) fn isolate(&mut self, node: usize) {
        self.isolated = Some(node);
        self.events.retain(|e| !matches!(e, Event::Deliver { from, to, .. } if *from == node || *to == node));
    }

    pub(super) fn cut_link(&mut self, from_node: usize, to_node: usize) {
        self.directed_cuts.insert((from_node, to_node));
        self.events.retain(
            |e| !matches!(e, Event::Deliver { from, to, .. } if *from == from_node && *to == to_node),
        );
    }

    fn kill_node(&mut self, node: usize) {
        self.isolated = None;
        self.down = Some(node);
        Arc::make_mut(&mut self.history).forget(&self.epochs, node);
        self.events.retain(|e| {
            !matches!(e, Event::Deliver { from, to, .. } if *from == node || *to == node)
                && !matches!(e, Event::Persisted { node: n, .. } if *n == node)
        });
    }

    pub(super) fn pad_payload(&self, mut payload: Bytes) -> Bytes {
        if self.inline_batch_bytes < u32::MAX {
            let min = self.inline_batch_bytes as usize + 64;
            if payload.len() < min {
                let mut v = payload.to_vec();
                v.resize(min, b'x');
                payload = Bytes::from(v);
            }
        }
        payload
    }

    /// Proposes a client write at `i`.
    pub(super) fn propose(&mut self, i: usize, payload: Bytes) -> Result<(), String> {
        let payload = self.pad_payload(payload);
        let n = self.node_mut(i);
        let id = n.replica.propose(Timestamp(n.now), payload.clone()).map_err(|e| e.to_string())?;
        n.proposed.insert(id, payload.clone());
        Arc::make_mut(&mut self.ledger).proposed(payload.clone());
        Arc::make_mut(&mut self.required).push(payload);
        self.drain(i)
    }

    /// Queues a message unless either end is cut off or down.
    pub(super) fn post(&mut self, from: usize, to: usize, bytes: Bytes) {
        if self.drop_data_to == Some(to)
            && contains_wire_kind(&bytes, KIND_DATA)
            && self.nodes[to].replica.metrics().fetches == 0
        {
            return;
        }
        if self.isolated != Some(from)
            && self.isolated != Some(to)
            && !self.directed_cuts.contains(&(from, to))
            && self.down != Some(from)
            && self.down != Some(to)
        {
            let at = if self.link_delay > 0 { self.nodes[from].now + self.link_delay } else { 0 };
            self.events.push_back(Event::Deliver { from, to, bytes, at });
        }
    }

    pub(super) fn crash(&mut self, node: usize, keep: usize) -> Result<(), String> {
        self.crashes -= 1;
        Arc::make_mut(&mut self.history).forget(&self.epochs, node);
        let mut first = true;
        let mut kept = Vec::new();
        let mut replaced = None;
        self.events.retain(|e| match e {
            Event::Persisted { node: n, data, .. } if *n == node => {
                if first {
                    first = false;
                    if data.replace {
                        replaced = (keep == 1).then(|| data.records.clone());
                    } else {
                        kept = data.records[..keep].to_vec();
                    }
                }
                false
            }
            _ => true,
        });
        let total = self.epochs.initial.len();
        let durable = {
            let n = self.node_mut(node);
            if let Some(records) = replaced {
                n.durable = records;
                n.sync_durable_fp(None);
                (true, n.durable.clone())
            } else {
                let prev = n.durable.len();
                n.durable.extend(kept);
                n.sync_durable_fp(Some(prev));
                (false, n.durable[prev..].to_vec())
            }
        };
        if durable.0 {
            Arc::make_mut(&mut self.custody).on_replace(node, &durable.1)?;
        } else {
            Arc::make_mut(&mut self.custody).on_append(node, &durable.1)?;
        }
        let inline_batch_bytes = self.inline_batch_bytes;
        let rechange = self.change.take_if(|(at, _)| *at == node).is_some();
        self.rival_change.take_if(|(at, _)| *at == node);
        let (starts, lost) = {
            let n = self.node_mut(node);
            n.starts += 1;
            n.next_commit = 0;
            // Its clients' reads are lost with it.
            n.reads.clear();
            // The client retries exactly the writes it never saw acknowledged.
            let acked = std::mem::take(&mut n.acked);
            let lost: Vec<Bytes> = std::mem::take(&mut n.proposed)
                .into_iter()
                .filter(|(id, _)| !acked.contains(id))
                .map(|(_, p)| p)
                .collect();
            let rcfg = config(total, node, n.starts, inline_batch_bytes);
            n.replica = if n.durable.is_empty() {
                Replica::bootstrap(rcfg, Timestamp(n.now))
            } else {
                Replica::new(rcfg, n.durable.clone(), Timestamp(n.now))
            }
            .map_err(|e| e.to_string())?;
            (n.starts, lost)
        };
        self.drain(node)?;
        // The operator proposes the change again unless the replica still has it pending.
        if rechange {
            let members = self.reconfigure.clone().expect("a change was proposed");
            let n = self.node_mut(node);
            match n.replica.propose_reconfiguration(Timestamp(n.now), members.clone(), members) {
                Ok(id) => self.change = Some((node, id)),
                Err(quepaxa::Error::ReconfigurationPending) => {}
                Err(e) => return Err(e.to_string()),
            }
            self.drain(node)?;
        }
        // The client retries writes whose outcome it never learned, as new payloads.
        for p in lost {
            Arc::make_mut(&mut self.required).retain(|r| *r != p);
            let retry = Bytes::from(format!("{}/retry{starts}", String::from_utf8_lossy(&p)));
            if self.warmup.remove(&p) {
                self.warmup.insert(retry.clone());
            }
            self.propose(node, retry)?;
        }
        Ok(())
    }

    pub(super) fn drain(&mut self, i: usize) -> Result<(), String> {
        let mut actions = Vec::new();
        self.node_mut(i).replica.poll_actions(&mut actions);
        let mut acked_slot = None;
        let mut compacted_slot = None;
        let mut installs = Vec::new();
        for a in actions {
            match a {
                Action::Send(o) => self.post(i, o.to.0 as usize, o.frame.into_bytes()),
                Action::Persist { id, records, then, mode } => {
                    let records = records.into_iter().map(quepaxa::Frame::into_bytes).collect();
                    let then = then.into_iter().map(|o| (o.to.0 as usize, o.frame.into_bytes())).collect();
                    let data = Arc::new(PersistData { records, then, replace: mode.is_replace() });
                    self.events.push_back(Event::Persisted { node: i, id, data });
                }
                Action::Commit { slot, entries } => {
                    let deputy_needed =
                        !self.deputy && !entries.is_empty() && slot.0 as usize >= self.ledger.slots();
                    let by = if deputy_needed {
                        let decided = self.nodes[i].replica.inspect().decided;
                        decided.iter().find(|(s, _)| *s == slot.0).map(|(_, p)| p.origin)
                    } else {
                        None
                    };
                    let n = self.node_mut(i);
                    if slot.0 != n.next_commit {
                        return Err(format!("n{i} committed slot {} out of order", slot.0));
                    }
                    n.next_commit += 1;
                    // Checked at the first replica to commit the slot (inspecting is costly).
                    if deputy_needed {
                        self.deputy =
                            by.is_some_and(|by| by != 0 && entries.iter().any(|e| e.origin.0 != by));
                    }
                    Arc::make_mut(&mut self.ledger).commit(slot.0, &entries)?;
                    if self.compact_on_commit {
                        compacted_slot = Some(slot.0);
                    }
                }
                Action::SnapshotNeeded { peer, through } => {
                    installs.push((peer.0 as usize, through.0));
                }
                Action::Committed { id, .. } if self.change == Some((i, id)) => {
                    self.change = None;
                }
                Action::Committed { id, .. } if self.rival_change == Some((i, id)) => {
                    self.rival_change = None;
                }
                // A copy proposed again after a crash loses to the original, and one of two
                // rivals loses to the other: what is in force is one of the changes made.
                Action::Dropped { id, reason: DropReason::Superseded }
                    if self.change == Some((i, id)) || self.rival_change == Some((i, id)) =>
                {
                    let have = self.in_force();
                    let made = |m: &Option<Vec<NodeId>>| m.as_ref().is_some_and(|m| ids(m) == have);
                    let beaten = if self.rival_change == Some((i, id)) {
                        made(&self.reconfigure)
                    } else {
                        made(&self.reconfigure) || made(&self.rival)
                    };
                    if !beaten {
                        return Err(format!(
                            "n{i}'s change was superseded by {have:?}, not by the change it lost to"
                        ));
                    }
                    if self.change == Some((i, id)) {
                        self.change = None;
                    } else {
                        self.rival_change = None;
                    }
                }
                Action::Dropped { id, reason } => {
                    let payload = self.nodes[i].proposed.get(&id);
                    return Err(format!(
                        "n{i} dropped {} ({payload:?}): {reason:?}",
                        if payload.is_some() { "write" } else { "change" }
                    ));
                }
                Action::Committed { id, slot } => {
                    let (payload, installed) = {
                        let n = self.node_mut(i);
                        n.acked.insert(id);
                        let payload = n.proposed.get(&id).cloned().unwrap_or_default();
                        let installed =
                            n.installed_snapshot.then(|| n.snapshot.as_ref().map(|(t, _)| *t)).flatten();
                        (payload, installed)
                    };
                    self.warmup.remove(&payload);
                    self.ledger.acknowledged(NodeId(i as u32), id, &payload, slot.0, installed)?;
                    acked_slot = Some(slot.0);
                }
                Action::Reconfigured { epoch, from, members } => {
                    let members = ids(&members);
                    match self.epochs.applied.get(&epoch) {
                        Some(seen) if *seen != (from.0, members.clone()) => {
                            return Err(format!(
                                "n{i} applied epoch {epoch} from {} as {members:?}; another replica: {seen:?}",
                                from.0
                            ));
                        }
                        Some(_) => {}
                        // Rivals share a base: once one applies, the other is stale.
                        None if self.rival.is_some() && !self.epochs.applied.is_empty() => {
                            return Err(format!(
                                "n{i} applied epoch {epoch} after {:?}: both rivals applied",
                                self.epochs.applied
                            ));
                        }
                        None => {
                            // The members in force are exactly those some change asked for,
                            // however many they are.
                            let asked =
                                |m: &Option<Vec<NodeId>>| m.as_ref().is_some_and(|m| ids(m) == members);
                            if !asked(&self.reconfigure) && !asked(&self.rival) {
                                return Err(format!(
                                    "n{i} applied epoch {epoch} as {members:?}, which no change asked for"
                                ));
                            }
                            if let Some((other, _)) =
                                self.epochs.applied.iter().find(|(_, (f, _))| *f == from.0)
                            {
                                return Err(format!(
                                    "n{i} applied epoch {epoch} from {}, where another replica began epoch {other}",
                                    from.0
                                ));
                            }
                            self.epochs.applied.insert(epoch, (from.0, members));
                        }
                    }
                }
                Action::ReadReady { id, slot } => {
                    let n = self.node_mut(i);
                    if let Some(covers) = n.reads.remove(&id)
                        && (slot.0 < covers || n.next_commit <= slot.0)
                    {
                        return Err(format!(
                            "n{i} read ready at slot {} (applied up to {}) misses the write acknowledged in slot {covers}",
                            slot.0, n.next_commit
                        ));
                    }
                }
                _ => {}
            }
        }
        if let Some(through) = compacted_slot {
            let n = self.node_mut(i);
            let core = n.replica.core_state();
            n.snapshot = Some((through, core.clone()));
            n.replica.compact(Timestamp(n.now), Slot(through), core).map_err(|e| e.to_string())?;
            self.drain(i)?;
        }
        for (peer, through) in installs {
            if let Some((snap_through, core)) = self.nodes[peer].snapshot.clone()
                && snap_through >= through
            {
                let n = self.node_mut(i);
                if n.replica
                    .install_snapshot(Timestamp(n.now), Slot(snap_through), core.clone())
                    .map_err(|e| e.to_string())?
                {
                    n.next_commit = snap_through + 1;
                    n.snapshot = Some((snap_through, core));
                    n.installed_snapshot = true;
                    self.drain(i)?;
                }
            }
        }
        if self.nodes[i].replica.metrics().parked_requests > 0
            && let Some(node) = self.crash_on_parked.take()
        {
            self.kill_node(node);
        }
        if acked_slot.is_some() && self.warmup.is_empty() {
            if let Some(node) = self.silenced.take() {
                self.isolate(node);
            }
            if let Some(node) = self.crash_after_warmup.take() {
                self.kill_node(node);
            }
            for (k, j) in std::mem::take(&mut self.later).into_iter().enumerate() {
                self.propose(j, Bytes::from(format!("later{k}@n{j}")))?;
            }
        }
        if let Some(covers) = acked_slot {
            for j in std::mem::take(&mut self.read_at) {
                let n = self.node_mut(j);
                let id = n.replica.read_barrier(Timestamp(n.now)).map_err(|e| e.to_string())?;
                n.reads.insert(id, covers);
                self.drain(j)?;
            }
        }
        Ok(())
    }

    /// Checks protocol invariants on touched replicas, refreshes cached fingerprints,
    /// and verifies content custody.
    pub(super) fn observe(&mut self) -> Result<(), String> {
        let mut mask = core::mem::take(&mut self.touched);
        while mask != 0 {
            let i = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            Arc::make_mut(&mut self.nodes[i]).refresh_fp();
            if self.down != Some(i) {
                let n = &self.nodes[i];
                crate::invariants::check_replica(&n.replica)?;
                crate::invariants::History::observe_replica_cow(
                    &mut self.history,
                    &self.epochs,
                    i,
                    &n.replica,
                    || {
                        self.nodes
                            .iter()
                            .enumerate()
                            .filter(|(j, _)| self.down != Some(*j))
                            .map(|(j, m)| (j, &m.replica))
                            .collect()
                    },
                )?;
            }
        }
        if self.custody.needs_check(&self.epochs, self.history.decided()) {
            Arc::make_mut(&mut self.custody).check_decided(&self.epochs, self.history.decided())?;
        }
        Ok(())
    }

    pub(super) fn refresh_all_fps(&mut self) {
        let mut mask = core::mem::take(&mut self.touched);
        while mask != 0 {
            let i = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            Arc::make_mut(&mut self.nodes[i]).refresh_fp();
        }
    }

    /// Every client write committed somewhere and acknowledged to its client, every read
    /// issued and finished, and the membership change in effect and acknowledged, with
    /// every live replica's emitted prefix caught up to its decided prefix.
    pub(super) fn served(&self) -> bool {
        self.required.iter().all(|p| self.ledger.is_committed(p))
            && self.later.is_empty()
            && self.read_at.is_empty()
            && self.nodes.iter().enumerate().filter(|(i, _)| self.down != Some(*i)).all(|(_, n)| {
                n.reads.is_empty()
                    && n.proposed.keys().all(|id| n.acked.contains(id))
                    && n.replica.emitted_index() == n.replica.commit_index()
            })
            && self.change.is_none()
            && self.rival_change.is_none()
            && (self.reconfigure.is_none() || !self.epochs.applied.is_empty())
    }

    /// The members of the latest applied epoch (none before the first change).
    pub(super) fn in_force(&self) -> Vec<usize> {
        self.epochs.applied.values().next_back().map(|(_, m)| m.clone()).unwrap_or_default()
    }

    pub(super) fn complete(&self) -> bool {
        self.served()
            && self
                .nodes
                .iter()
                .enumerate()
                .filter(|(i, _)| self.down != Some(*i))
                .all(|(_, n)| n.next_commit as usize == self.ledger.slots())
    }
}
