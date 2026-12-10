use std::sync::Arc;

use bytes::Bytes;
use quepaxa::{Action, DropReason, Entry, NodeId, ProposalId, Slot, Timestamp, peek_header};

use super::state::State;
use super::{Event, KIND_DATA, PersistData, ids};

const WIRE_HEADER_LEN: usize = 50;
const WIRE_FLAG_HAS_EXT: u8 = 1 << 1;

/// Extracts the first Wire v5 sub-message kind from `bytes`.
pub(super) fn first_wire_sub_kind(bytes: &[u8]) -> Option<u8> {
    find_wire_sub_kind(bytes, |_| true)
}

/// Returns `true` if `bytes` is a Wire v5 packet containing at least one `target_kind` sub-message.
pub(super) fn contains_wire_kind(bytes: &[u8], target_kind: u8) -> bool {
    find_wire_sub_kind(bytes, |k| k == target_kind).is_some()
}

fn find_wire_sub_kind(bytes: &[u8], mut pred: impl FnMut(u8) -> bool) -> Option<u8> {
    let hdr = peek_header(bytes)?;
    // `quepaxa::peek_header` validates magic, version, flags, and `msg_count`; sub-message
    // framing inside a Wire v5 packet is not exposed separately by `quepaxa::inspect`, so scan
    // `(kind: u8, flags: u8, len: u32 LE)` starting past the 50-byte `PacketHeader`.
    let mut pos = WIRE_HEADER_LEN;
    if (hdr.flags & WIRE_FLAG_HAS_EXT) != 0 {
        let ext = bytes.get(pos..pos.checked_add(2)?)?;
        let ext_len = u16::from_le_bytes([ext[0], ext[1]]) as usize;
        pos = pos.checked_add(2)?.checked_add(ext_len)?;
        if pos > bytes.len() {
            return None;
        }
    }
    for _ in 0..hdr.msg_count {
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

struct DrainEffects {
    acked_slot: Option<u64>,
    compacted_slot: Option<u64>,
    installs: Vec<(usize, u64)>,
}

impl State {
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

    pub(super) fn drain(&mut self, i: usize) -> Result<(), String> {
        let mut actions = Vec::new();
        self.node_mut(i).replica.poll_actions(&mut actions);
        let mut fx = DrainEffects { acked_slot: None, compacted_slot: None, installs: Vec::new() };
        for a in actions {
            self.handle_action(i, a, &mut fx)?;
        }
        self.compact_and_install(i, fx.compacted_slot, fx.installs)?;
        if self.nodes[i].replica.metrics().parked_requests > 0
            && let Some(node) = self.crash_on_parked.take()
        {
            self.kill_node(node);
        }
        if fx.acked_slot.is_some() && self.warmup.is_empty() {
            self.trigger_post_warmup()?;
        }
        if let Some(covers) = fx.acked_slot {
            self.issue_pending_reads(covers)?;
        }
        Ok(())
    }

    fn handle_action(&mut self, i: usize, a: Action, fx: &mut DrainEffects) -> Result<(), String> {
        match a {
            Action::Send(o) => self.post(i, o.to.0 as usize, o.frame.into_bytes()),
            Action::Persist { id, records, then, mode } => {
                let records = records.into_iter().map(quepaxa::Frame::into_bytes).collect();
                let then = then.into_iter().map(|o| (o.to.0 as usize, o.frame.into_bytes())).collect();
                let data = Arc::new(PersistData { records, then, replace: mode.is_replace() });
                self.events.push_back(Event::Persisted { node: i, id, data });
            }
            Action::Commit { slot, entries } => {
                if self.handle_commit(i, slot, &entries)? {
                    fx.compacted_slot = Some(slot.0);
                }
            }
            Action::SnapshotNeeded { peer, through } => fx.installs.push((peer.0 as usize, through.0)),
            Action::Committed { id, .. } if self.change == Some((i, id)) => self.change = None,
            Action::Committed { id, .. } if self.rival_change == Some((i, id)) => {
                self.rival_change = None;
            }
            Action::Dropped { id, reason: DropReason::Superseded }
                if self.change == Some((i, id)) || self.rival_change == Some((i, id)) =>
            {
                self.handle_superseded_change(i, id)?;
            }
            Action::Dropped { id, reason } => {
                let payload = self.nodes[i].proposed.get(&id);
                return Err(format!(
                    "n{i} dropped {} ({payload:?}): {reason:?}",
                    if payload.is_some() { "write" } else { "change" }
                ));
            }
            Action::Committed { id, slot } => fx.acked_slot = Some(self.handle_committed(i, id, slot)?),
            Action::Reconfigured { epoch, from, members } => {
                self.handle_reconfigured(i, epoch, from, &members)?;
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
        Ok(())
    }

    fn handle_commit(&mut self, i: usize, slot: Slot, entries: &[Entry]) -> Result<bool, String> {
        let deputy_needed = !self.deputy && !entries.is_empty() && slot.0 as usize >= self.ledger.slots();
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
            self.deputy = by.is_some_and(|by| by != 0 && entries.iter().any(|e| e.origin.0 != by));
        }
        Arc::make_mut(&mut self.ledger).commit(slot.0, entries)?;
        Ok(self.compact_on_commit)
    }

    fn handle_committed(&mut self, i: usize, id: ProposalId, slot: Slot) -> Result<u64, String> {
        let (payload, installed) = {
            let n = self.node_mut(i);
            n.acked.insert(id);
            let payload = n.proposed.get(&id).cloned().unwrap_or_default();
            let installed = n.installed_snapshot.then(|| n.snapshot.as_ref().map(|(t, _)| *t)).flatten();
            (payload, installed)
        };
        self.warmup.remove(&payload);
        self.ledger.acknowledged(NodeId(i as u32), id, &payload, slot.0, installed)?;
        Ok(slot.0)
    }

    fn handle_superseded_change(&mut self, i: usize, id: ProposalId) -> Result<(), String> {
        // A copy proposed again after a crash loses to the original, and one of two
        // rivals loses to the other: what is in force is one of the changes made.
        let have = self.in_force();
        let made = |m: &Option<Vec<NodeId>>| m.as_ref().is_some_and(|m| ids(m) == have);
        let beaten = if self.rival_change == Some((i, id)) {
            made(&self.reconfigure)
        } else {
            made(&self.reconfigure) || made(&self.rival)
        };
        if !beaten {
            return Err(format!("n{i}'s change was superseded by {have:?}, not by the change it lost to"));
        }
        if self.change == Some((i, id)) {
            self.change = None;
        } else {
            self.rival_change = None;
        }
        Ok(())
    }

    fn handle_reconfigured(
        &mut self,
        i: usize,
        epoch: u64,
        from: Slot,
        members: &[NodeId],
    ) -> Result<(), String> {
        let members = ids(members);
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
                // The members in force are exactly those some change asked for.
                let asked = |m: &Option<Vec<NodeId>>| m.as_ref().is_some_and(|m| ids(m) == members);
                if !asked(&self.reconfigure) && !asked(&self.rival) {
                    return Err(format!(
                        "n{i} applied epoch {epoch} as {members:?}, which no change asked for"
                    ));
                }
                if let Some((other, _)) = self.epochs.applied.iter().find(|(_, (f, _))| *f == from.0) {
                    return Err(format!(
                        "n{i} applied epoch {epoch} from {}, where another replica began epoch {other}",
                        from.0
                    ));
                }
                self.epochs.applied.insert(epoch, (from.0, members));
            }
        }
        Ok(())
    }

    fn compact_and_install(
        &mut self,
        i: usize,
        compacted_slot: Option<u64>,
        installs: Vec<(usize, u64)>,
    ) -> Result<(), String> {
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
        Ok(())
    }

    fn trigger_post_warmup(&mut self) -> Result<(), String> {
        if let Some(node) = self.silenced.take() {
            self.isolate(node);
        }
        if let Some(node) = self.crash_after_warmup.take() {
            self.kill_node(node);
        }
        for (k, j) in std::mem::take(&mut self.later).into_iter().enumerate() {
            self.propose(j, Bytes::from(format!("later{k}@n{j}")))?;
        }
        Ok(())
    }

    fn issue_pending_reads(&mut self, covers: u64) -> Result<(), String> {
        for j in std::mem::take(&mut self.read_at) {
            let n = self.node_mut(j);
            let id = n.replica.read_barrier(Timestamp(n.now)).map_err(|e| e.to_string())?;
            n.reads.insert(id, covers);
            self.drain(j)?;
        }
        Ok(())
    }
}
