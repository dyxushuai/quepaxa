//! Event dispatch, action draining, WAL persist, and fault/workload stepping for [`MultiSim`].

use std::cmp::Reverse;

use bytes::Bytes;
use quepaxa::{DropReason, Frame, NodeId, Slot, Timestamp, peek_header};
use quepaxa_multi::{
    BatchPersistId, GroupId, MultiAction, MultiError, OutboundBatch, PersistBatch, SnapshotRequest,
    shard_for, shard_for_group,
};

use super::{GroupSnap, MS, MultiEvent, MultiSim};
use crate::kv::{KEYS, key_of, write_payload};
use crate::multi_invariants::check_shard_invariants;

impl MultiSim {
    pub(crate) fn push(&mut self, at: u64, ev: MultiEvent) {
        let seq = self.seq;
        self.seq += 1;
        self.queue.push(Reverse((at, seq, ev)));
    }

    pub(crate) fn chance(&mut self, per_mille: u32) -> bool {
        per_mille > 0 && self.rng.below(1000) < u64::from(per_mille)
    }

    pub(crate) fn drain_shard(&mut self, node_idx: usize, shard_idx: usize) {
        if self.nodes[node_idx].crashed {
            return;
        }
        let mut actions = Vec::new();
        loop {
            actions.clear();
            self.nodes[node_idx].shards[shard_idx].poll_actions(&mut actions);
            if actions.is_empty() {
                break;
            }
            for action in actions.drain(..) {
                self.on_action(node_idx, shard_idx, action);
            }
        }
        self.schedule_shard_timer(node_idx, shard_idx);
    }

    pub(crate) fn schedule_shard_timer(&mut self, node_idx: usize, shard_idx: usize) {
        let node = &mut self.nodes[node_idx];
        if node.crashed {
            return;
        }
        let dl = node.shards[shard_idx].next_deadline();
        if let Some(Timestamp(at)) = dl {
            let clamped = Timestamp(at.max(self.now));
            if node.timer_at[shard_idx] != Some(clamped) {
                node.timer_at[shard_idx] = Some(clamped);
                let generation = node.generation;
                self.push(
                    clamped.0,
                    MultiEvent::Timer { node: node_idx, shard: shard_idx, generation, at: clamped.0 },
                );
            }
        } else {
            node.timer_at[shard_idx] = None;
        }
    }

    fn on_action(&mut self, node_idx: usize, shard_idx: usize, action: MultiAction) {
        match action {
            MultiAction::Persist(pb) => self.on_persist_batch(node_idx, shard_idx, pb),
            MultiAction::SendBatch(batch) => self.net_send_batch(node_idx, batch),
            MultiAction::Commit { group, slot, entries } => {
                if let Err(e) = self.oracle.record_commit(group, node_idx, slot, &entries) {
                    panic!("commit oracle violation on node {node_idx}: {e}");
                }
            }
            MultiAction::Committed { group, id, .. } => {
                if let Some(payload) = self.nodes[node_idx].inflight_writes.remove(&(group, id)) {
                    self.oracle.write_completed(group, &payload);
                }
            }
            MultiAction::ReadReady { group, id, .. } => {
                self.oracle.read_ready(group, node_idx, id);
            }
            MultiAction::Dropped { group, id, reason } => {
                self.nodes[node_idx].inflight_writes.remove(&(group, id));
                self.oracle.read_dropped(group, node_idx, id);
                if reason == DropReason::Fenced {
                    self.nodes[node_idx].pending_splits.remove(&(group, id));
                }
            }
            MultiAction::SnapshotNeeded { group, peer, through } => {
                self.request_snapshot(node_idx, shard_idx, group, peer, through);
            }
            MultiAction::RecommendCompact { group, .. } => {
                self.on_recommend_compact(node_idx, shard_idx, group);
            }
            MultiAction::UnknownGroupMessage { .. } => {
                self.unknown_group_msgs += 1;
            }
            MultiAction::GroupRetired { .. } => {
                self.groups_retired += 1;
            }
            MultiAction::SplitReady { parent, child, split_slot, .. } => {
                self.on_split_ready(node_idx, parent, child, split_slot);
            }
            MultiAction::MergeDrainReady { source, target, .. } => {
                self.on_merge_drain_ready(node_idx, source, target);
            }
            MultiAction::SplitAborted { .. }
            | MultiAction::MergeAborted { .. }
            | MultiAction::Reconfigured { .. } => {}
            _ => {}
        }
    }

    fn on_persist_batch(&mut self, node_idx: usize, shard_idx: usize, pb: PersistBatch) {
        let batch_id = pb.id;
        let generation = self.nodes[node_idx].generation;
        for gp in &pb.groups {
            if gp.replace
                && let Some(snap) = self.nodes[node_idx].snapshots.get(&gp.group).cloned()
            {
                self.nodes[node_idx].pending_replace_snaps.insert((gp.group, gp.persist_id), snap);
            }
        }
        self.nodes[node_idx].pending_batches.insert((shard_idx, batch_id), pb);
        let fail = self.faults_on && self.chance(self.cfg.storage_fail_per_mille);
        let mut delay = 1 + self.rng.below(4);
        if self.faults_on && self.chance(self.cfg.ooo_persist_per_mille) {
            delay += 6 + self.rng.below(10);
        }
        self.push(
            self.now + delay * MS,
            MultiEvent::PersistDone { node: node_idx, shard: shard_idx, generation, batch_id, fail },
        );
    }

    fn is_directed_cut(&self, from: usize, to: usize) -> bool {
        self.directed_cut.contains(&(from, to))
            || self.cfg.directed_cuts.as_ref().is_some_and(|rules| {
                rules.iter().any(|&(f, t, at, ms)| {
                    f == from && t == to && (at * MS..(at + ms) * MS).contains(&self.now)
                })
            })
    }

    fn net_send_batch(&mut self, from: usize, batch: OutboundBatch) {
        let to = batch.to.0 as usize;
        if to >= self.nodes.len() {
            return;
        }
        let drop_rate = self
            .cfg
            .drop_matrix
            .as_ref()
            .and_then(|m| m.get(from))
            .and_then(|row| row.get(to))
            .copied()
            .unwrap_or(self.cfg.drop_per_mille);
        for frame in batch.frames {
            if self.faults_on
                && (self.cut.contains(&from) != self.cut.contains(&to)
                    || self.is_directed_cut(from, to)
                    || self.chance(drop_rate))
            {
                continue;
            }
            let bytes = frame.into_bytes();
            let copies = if self.faults_on && self.chance(self.cfg.dup_per_mille) { 2 } else { 1 };
            for _ in 0..copies {
                let lat = 1 + self.rng.below(self.cfg.max_delay_ms.max(1) * MS);
                self.push(self.now + lat, MultiEvent::Deliver { to_node: to, bytes: bytes.clone() });
            }
        }
    }

    fn request_snapshot(
        &mut self,
        node_idx: usize,
        shard_idx: usize,
        group: GroupId,
        peer: NodeId,
        through: Slot,
    ) {
        let peer_idx = peer.0 as usize;
        let Some(snap) = self.nodes.get(peer_idx).and_then(|n| n.snapshots.get(&group)).cloned() else {
            return;
        };
        if snap.through < through {
            return;
        }
        let req = SnapshotRequest { group, peer, through: snap.through, estimated_bytes: 4096 };
        if let Some(permit) = self.nodes[node_idx].snapshot_budget.request(req) {
            let generation = self.nodes[node_idx].generation;
            self.push(
                self.now + 5 * MS,
                MultiEvent::SnapshotDone {
                    node: node_idx,
                    shard: shard_idx,
                    generation,
                    group,
                    permit_id: permit.id,
                    through: snap.through,
                    core: snap.core,
                    state: snap.state,
                },
            );
        }
    }

    fn commit_persist_to_wal(&mut self, node: usize, shard: usize, pb: PersistBatch) {
        for gp in pb.groups {
            let fenced = self.nodes[node].shards[shard].group_stats(gp.group).is_some_and(|s| s.fenced);
            if self.nodes[node].tombstoned.contains(&gp.group) || fenced {
                self.nodes[node].pending_replace_snaps.remove(&(gp.group, gp.persist_id));
                continue;
            }
            if gp.replace
                && let Some(snap) = self.nodes[node].pending_replace_snaps.remove(&(gp.group, gp.persist_id))
            {
                self.nodes[node].wal_snap.insert(gp.group, snap);
            }
            let has_records = !gp.records.is_empty();
            let wal = self.nodes[node].wal.entry(gp.group).or_default();
            if gp.replace {
                wal.clear();
            }
            wal.extend(gp.records.into_iter().map(Frame::into_bytes));
            if has_records || !wal.is_empty() {
                self.nodes[node].has_persisted_group.insert(gp.group);
            }
        }
    }

    fn try_complete_persist(&mut self, node: usize, shard: usize, pb: PersistBatch) -> Result<bool, String> {
        let batch_id = pb.id;
        match self.nodes[node].shards[shard].handle_persisted(Timestamp(self.now), batch_id) {
            Ok(()) => {
                self.commit_persist_to_wal(node, shard, pb);
                Ok(true)
            }
            Err(MultiError::OutOfOrderPersist { expected, got, .. }) => {
                if expected >= got {
                    return Err(format!(
                        "OutOfOrderPersist invariant violated on node {node} shard {shard}: expected {expected:?} < got {got:?}"
                    ));
                }
                self.ooo_persist_probed += 1;
                self.nodes[node].buffered_persists.insert((shard, batch_id), pb);
                Ok(false)
            }
            Err(e) => Err(format!("handle_persisted: {e}")),
        }
    }

    fn drain_buffered_persists(&mut self, node: usize, shard: usize) -> Result<(), String> {
        loop {
            let ready_ids: Vec<BatchPersistId> = self.nodes[node]
                .buffered_persists
                .range((shard, BatchPersistId(0))..)
                .take_while(|&(&(s, _), _)| s == shard)
                .map(|(&(_, id), _)| id)
                .collect();
            if ready_ids.is_empty() {
                break;
            }
            let mut progressed = false;
            for bid in ready_ids {
                let Some(pb) = self.nodes[node].buffered_persists.remove(&(shard, bid)) else {
                    continue;
                };
                if self.try_complete_persist(node, shard, pb)? {
                    self.drain_shard(node, shard);
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn dispatch(&mut self, ev: MultiEvent) -> Result<(), String> {
        match ev {
            MultiEvent::Deliver { to_node, bytes } => {
                if self.nodes[to_node].crashed {
                    return Ok(());
                }
                let shard_idx = match peek_header(&bytes) {
                    Some(hdr) => shard_for(hdr.cluster_id, self.cfg.shards_per_node),
                    None => 0,
                };
                self.nodes[to_node].shards[shard_idx]
                    .handle_message(Timestamp(self.now), bytes)
                    .map_err(|e| format!("handle_message node {to_node} shard {shard_idx}: {e}"))?;
                self.drain_shard(to_node, shard_idx);
            }
            MultiEvent::PersistDone { node, shard, generation, batch_id, fail } => {
                if self.nodes[node].crashed || self.nodes[node].generation != generation {
                    return Ok(());
                }
                let Some(pb) = self.nodes[node].pending_batches.remove(&(shard, batch_id)) else {
                    return Ok(());
                };
                if fail {
                    self.storage_failures += 1;
                    for gp in &pb.groups {
                        self.nodes[node].pending_replace_snaps.remove(&(gp.group, gp.persist_id));
                    }
                    self.nodes[node].shards[shard]
                        .handle_storage_failed(Timestamp(self.now), batch_id)
                        .map_err(|e| format!("handle_storage_failed: {e}"))?;
                    self.drain_shard(node, shard);
                    self.drain_buffered_persists(node, shard)?;
                } else if self.try_complete_persist(node, shard, pb)? {
                    self.drain_shard(node, shard);
                    self.drain_buffered_persists(node, shard)?;
                }
            }
            MultiEvent::Timer { node, shard, generation, at } => {
                if self.nodes[node].crashed || self.nodes[node].generation != generation {
                    return Ok(());
                }
                if self.nodes[node].timer_at[shard] != Some(Timestamp(at)) {
                    return Ok(());
                }
                self.nodes[node].timer_at[shard] = None;
                self.timer_wakeups += 1;
                self.nodes[node].shards[shard]
                    .handle_timeout(Timestamp(self.now))
                    .map_err(|e| format!("handle_timeout: {e}"))?;
                self.drain_shard(node, shard);
            }
            MultiEvent::SnapshotDone { node, shard, generation, group, permit_id, through, core, state } => {
                if self.nodes[node].crashed || self.nodes[node].generation != generation {
                    return Ok(());
                }
                let woken = self.nodes[node].snapshot_budget.release(permit_id);
                for permit in woken {
                    let sidx = shard_for_group(permit.group, self.cfg.shards_per_node);
                    if let Some(snap) = self
                        .nodes
                        .get(permit.peer.0 as usize)
                        .and_then(|n| n.snapshots.get(&permit.group))
                        .cloned()
                    {
                        self.push(
                            self.now + 5 * MS,
                            MultiEvent::SnapshotDone {
                                node,
                                shard: sidx,
                                generation,
                                group: permit.group,
                                permit_id: permit.id,
                                through: snap.through,
                                core: snap.core,
                                state: snap.state,
                            },
                        );
                    }
                }
                if self.nodes[node].shards[shard].contains_group(group) {
                    let adopted = self.nodes[node].shards[shard]
                        .install_snapshot(Timestamp(self.now), group, through, core.clone())
                        .map_err(|e| format!("install_snapshot: {e}"))?;
                    if adopted {
                        self.nodes[node]
                            .snapshots
                            .insert(group, GroupSnap { through, core, state: state.clone() });
                        self.snapshots_installed += 1;
                        self.oracle.snapshot_installed(group, node, through, state);
                    }
                    self.drain_shard(node, shard);
                }
            }
            MultiEvent::Restart { node } => {
                self.restart_node(node)?;
            }
            MultiEvent::Blackout { targets } => {
                if self.faults_on {
                    self.blackout(&targets);
                }
            }
            MultiEvent::Tick => {
                if self.faults_on {
                    self.on_tick()?;
                    self.push(self.now + self.cfg.tick_ms * MS, MultiEvent::Tick);
                }
            }
        }
        for (nidx, n) in self.nodes.iter().enumerate() {
            if !n.crashed {
                for s in &n.shards {
                    check_shard_invariants(s).map_err(|e| format!("node {nidx}: {e}"))?;
                }
            }
        }
        Ok(())
    }

    fn on_tick(&mut self) -> Result<(), String> {
        if self.chance(self.cfg.partition_per_mille) && self.cfg.absent_node.is_none() {
            if self.cut.is_empty() {
                let victim = self.rng.below(self.nodes.len() as u64) as usize;
                self.cut.insert(victim);
            } else {
                self.cut.clear();
            }
        }
        if self.cfg.asymmetric_partition_per_mille > 0
            && self.nodes.len() > 1
            && self.chance(self.cfg.asymmetric_partition_per_mille)
        {
            if self.directed_cut.is_empty() {
                let from = self.rng.below(self.nodes.len() as u64) as usize;
                let mut to = self.rng.below(self.nodes.len() as u64) as usize;
                while to == from {
                    to = self.rng.below(self.nodes.len() as u64) as usize;
                }
                self.directed_cut.insert((from, to));
            } else {
                self.directed_cut.clear();
            }
        }
        if self.cfg.blackout_per_mille > 0 && self.chance(self.cfg.blackout_per_mille) {
            if self.rng.below(2) == 0 {
                self.blackout(&[]);
            } else {
                let mut pool: Vec<usize> = (0..self.cfg.nodes).collect();
                let maj = self.cfg.nodes / 2 + 1;
                while pool.len() > maj {
                    let idx = self.rng.below(pool.len() as u64) as usize;
                    pool.swap_remove(idx);
                }
                self.blackout(&pool);
            }
        } else if self.chance(self.cfg.crash_per_mille) {
            let victim = self.rng.below(self.nodes.len() as u64) as usize;
            if self.cfg.absent_node != Some(victim) {
                self.crash_node(victim);
            }
        }
        if self.cfg.inject_junk_packets {
            let to = self.rng.below(self.nodes.len() as u64) as usize;
            if !self.nodes[to].crashed {
                self.nodes[to].shards[0]
                    .handle_message(Timestamp(self.now), Bytes::from_static(b"bad-pkt"))
                    .map_err(|e| format!("malformed handle_message: {e}"))?;
                self.drain_shard(to, 0);
            }
        }

        self.step_split_merge();

        let gids: Vec<GroupId> = self.group_members.keys().copied().collect();
        if gids.is_empty() {
            return Ok(());
        }

        let gid = gids[self.rng.below(gids.len() as u64) as usize];
        self.propose_one(gid);
        if let Some(hot) = self.cfg.hot_group
            && self.group_members.contains_key(&hot)
        {
            for _ in 0..4 {
                self.propose_one(hot);
            }
        }

        let r_gid = gids[self.rng.below(gids.len() as u64) as usize];
        let node_idx = self.rng.below(self.nodes.len() as u64) as usize;
        let sidx = shard_for_group(r_gid, self.cfg.shards_per_node);
        if !self.nodes[node_idx].crashed
            && self.nodes[node_idx].shards[sidx].contains_group(r_gid)
            && let Ok(id) = self.nodes[node_idx].shards[sidx].read_barrier(Timestamp(self.now), r_gid)
        {
            let key = b'0' + (self.rng.below(KEYS) as u8);
            self.oracle.read_invoked(r_gid, node_idx, id, key);
            self.drain_shard(node_idx, sidx);
        }

        if self.cfg.enable_window_rebalance {
            for node_idx in 0..self.nodes.len() {
                if self.nodes[node_idx].crashed {
                    continue;
                }
                let peer = NodeId(((node_idx + 1) % self.nodes.len()) as u32);
                let rtt = (2 + self.rng.below(20)) * MS;
                for sidx in 0..self.cfg.shards_per_node {
                    self.nodes[node_idx].shards[sidx].note_peer_rtt(Timestamp(self.now), peer, rtt);
                    self.nodes[node_idx].shards[sidx].rebalance_in_flight_slots(16);
                }
            }
        }
        Ok(())
    }

    fn propose_one(&mut self, gid: GroupId) {
        let Some(members) = self.group_members.get(&gid) else {
            return;
        };
        if members.is_empty() {
            return;
        }
        let node_idx = members[self.rng.below(members.len() as u64) as usize].0 as usize;
        if self.nodes[node_idx].crashed {
            return;
        }
        let sidx = shard_for_group(gid, self.cfg.shards_per_node);
        let key = self.rng.below(KEYS);
        self.next_tag += 1;
        let tag = format!("{}:{node_idx}", self.next_tag);
        let payload = write_payload(key, &tag, 0);
        let _ = key_of(&payload);
        match self.nodes[node_idx].shards[sidx].propose(Timestamp(self.now), gid, payload.clone()) {
            Ok(id) => {
                self.nodes[node_idx].inflight_writes.insert((gid, id), payload.clone());
                self.oracle.write_invoked(gid, payload);
                self.drain_shard(node_idx, sidx);
            }
            Err(MultiError::GroupBusy(_) | MultiError::ShardBusy | MultiError::GroupMerging(_)) => {}
            Err(_) => {}
        }
    }
}
