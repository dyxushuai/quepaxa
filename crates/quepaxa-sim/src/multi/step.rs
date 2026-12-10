//! Event dispatch, action draining, WAL persist, and fault/workload stepping for [`super::MultiSim`].

use quepaxa::{DropReason, Frame, NodeId, Slot, Timestamp, peek_header};
use quepaxa_multi::{
    BatchPersistId, GroupId, MultiAction, MultiError, OutboundBatch, PersistBatch, SnapshotRequest,
    shard_for, shard_for_group,
};

use super::{MultiEvent, MultiState, SnapshotDoneEvent};
use crate::multi_invariants::check_shard_invariants;
use crate::sim_core::{Clock, MS, chance};

impl MultiState {
    pub(crate) fn mark_touched(&mut self, node_idx: usize) {
        if node_idx < 64 {
            self.touched_nodes |= 1u64 << node_idx;
        }
    }

    pub(crate) fn drain_shard(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
        shard_idx: usize,
    ) -> Result<(), String> {
        if self.nodes[node_idx].crashed {
            return Ok(());
        }
        self.mark_touched(node_idx);
        let mut actions = Vec::new();
        loop {
            actions.clear();
            self.nodes[node_idx].shards[shard_idx].poll_actions(&mut actions);
            if actions.is_empty() {
                break;
            }
            for action in actions.drain(..) {
                self.on_action(clock, node_idx, shard_idx, action)?;
            }
        }
        self.schedule_shard_timer(clock, node_idx, shard_idx);
        Ok(())
    }

    pub(crate) fn schedule_shard_timer(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
        shard_idx: usize,
    ) {
        let node = &mut self.nodes[node_idx];
        if node.crashed {
            return;
        }
        let dl = node.shards[shard_idx].next_deadline();
        if let Some(Timestamp(at)) = dl {
            let clamped = Timestamp(at.max(clock.now));
            if node.timer_at[shard_idx] != Some(clamped) {
                node.timer_at[shard_idx] = Some(clamped);
                let generation = node.generation;
                clock.push(
                    clamped.0,
                    MultiEvent::Timer { node: node_idx, shard: shard_idx, generation, at: clamped.0 },
                );
            }
        } else {
            node.timer_at[shard_idx] = None;
        }
    }

    fn on_action(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
        shard_idx: usize,
        action: MultiAction,
    ) -> Result<(), String> {
        match action {
            MultiAction::Persist(pb) => self.on_persist_batch(clock, node_idx, shard_idx, pb),
            MultiAction::SendBatch(batch) => self.net_send_batch(clock, node_idx, batch),
            MultiAction::Commit { group, slot, entries } => {
                self.oracle
                    .record_commit(group, node_idx, slot, &entries)
                    .map_err(|e| format!("commit oracle violation on node {node_idx}: {e}"))?;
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
                self.request_snapshot(clock, node_idx, shard_idx, group, peer, through);
            }
            MultiAction::RecommendCompact { group, .. } => {
                self.on_recommend_compact(clock, node_idx, shard_idx, group)?;
            }
            MultiAction::UnknownGroupMessage { .. } => {
                self.report.unknown_group_msgs += 1;
            }
            MultiAction::GroupRetired { .. } => {
                self.report.groups_retired += 1;
            }
            MultiAction::SplitReady { parent, child, split_slot, .. } => {
                self.on_split_ready(clock, node_idx, parent, child, split_slot)?;
            }
            MultiAction::MergeDrainReady { source, target, .. } => {
                self.on_merge_drain_ready(clock, node_idx, source, target)?;
            }
            MultiAction::SplitAborted { .. }
            | MultiAction::MergeAborted { .. }
            | MultiAction::Reconfigured { .. } => {}
            _ => {}
        }
        Ok(())
    }

    fn on_persist_batch(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
        shard_idx: usize,
        pb: PersistBatch,
    ) {
        let batch_id = pb.id;
        let generation = self.nodes[node_idx].generation;
        for gp in &pb.groups {
            if gp.mode.is_replace()
                && let Some(snap) = self.nodes[node_idx].snapshots.get(&gp.group).cloned()
            {
                self.nodes[node_idx].pending_replace_snaps.insert((gp.group, gp.persist_id), snap);
            }
        }
        self.nodes[node_idx].pending_batches.insert((shard_idx, batch_id), pb);
        let fail = self.faults.on && chance(&mut self.rng, self.cfg.storage_fail_per_mille);
        let mut delay = 1 + self.rng.below(4);
        if self.faults.on && chance(&mut self.rng, self.cfg.ooo_persist_per_mille) {
            delay += 6 + self.rng.below(10);
        }
        clock.push(
            clock.now + delay * MS,
            MultiEvent::PersistDone { node: node_idx, shard: shard_idx, generation, batch_id, fail },
        );
    }

    fn net_send_batch(&mut self, clock: &mut Clock<MultiEvent>, from: usize, batch: OutboundBatch) {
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
            if !self.faults.link_open(clock.now, from, to)
                || (self.faults.on && chance(&mut self.rng, drop_rate))
            {
                continue;
            }
            let bytes = frame.into_bytes();
            let copies = if self.faults.on && chance(&mut self.rng, self.cfg.dup_per_mille) { 2 } else { 1 };
            for _ in 0..copies {
                let lat = 1 + self.rng.below(self.cfg.max_delay_ms.max(1) * MS);
                clock.push(clock.now + lat, MultiEvent::Deliver { to_node: to, bytes: bytes.clone() });
            }
        }
    }

    fn request_snapshot(
        &mut self,
        clock: &mut Clock<MultiEvent>,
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
            clock.push(
                clock.now + 5 * MS,
                MultiEvent::SnapshotDone(SnapshotDoneEvent {
                    node: node_idx,
                    shard: shard_idx,
                    generation,
                    group,
                    permit_id: permit.id,
                    snap,
                }),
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
            if gp.mode.is_replace()
                && let Some(snap) = self.nodes[node].pending_replace_snaps.remove(&(gp.group, gp.persist_id))
            {
                self.nodes[node].wal_snap.insert(gp.group, snap);
            }
            let has_records = !gp.records.is_empty();
            let wal = self.nodes[node].wal.entry(gp.group).or_default();
            if gp.mode.is_replace() {
                wal.clear();
            }
            wal.extend(gp.records.into_iter().map(Frame::into_bytes));
            if has_records || !wal.is_empty() {
                self.nodes[node].has_persisted_group.insert(gp.group);
            }
        }
    }

    fn try_complete_persist(
        &mut self,
        now: u64,
        node: usize,
        shard: usize,
        pb: PersistBatch,
    ) -> Result<bool, String> {
        let batch_id = pb.id;
        self.mark_touched(node);
        match self.nodes[node].shards[shard].handle_persisted(Timestamp(now), batch_id) {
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
                self.report.ooo_persist_probed += 1;
                self.nodes[node].buffered_persists.insert((shard, batch_id), pb);
                Ok(false)
            }
            Err(e) => Err(format!("handle_persisted: {e}")),
        }
    }

    fn drain_buffered_persists(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node: usize,
        shard: usize,
    ) -> Result<(), String> {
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
                if self.try_complete_persist(clock.now, node, shard, pb)? {
                    self.drain_shard(clock, node, shard)?;
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn dispatch(&mut self, clock: &mut Clock<MultiEvent>, ev: MultiEvent) -> Result<(), String> {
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
                    .handle_message(Timestamp(clock.now), bytes)
                    .map_err(|e| format!("handle_message node {to_node} shard {shard_idx}: {e}"))?;
                self.drain_shard(clock, to_node, shard_idx)?;
            }
            MultiEvent::PersistDone { node, shard, generation, batch_id, fail } => {
                if self.nodes[node].crashed || self.nodes[node].generation != generation {
                    return Ok(());
                }
                let Some(pb) = self.nodes[node].pending_batches.remove(&(shard, batch_id)) else {
                    return Ok(());
                };
                if fail {
                    self.report.storage_failures += 1;
                    for gp in &pb.groups {
                        self.nodes[node].pending_replace_snaps.remove(&(gp.group, gp.persist_id));
                    }
                    self.nodes[node].shards[shard]
                        .handle_storage_failed(Timestamp(clock.now), batch_id)
                        .map_err(|e| format!("handle_storage_failed: {e}"))?;
                    self.drain_shard(clock, node, shard)?;
                    self.drain_buffered_persists(clock, node, shard)?;
                } else if self.try_complete_persist(clock.now, node, shard, pb)? {
                    self.drain_shard(clock, node, shard)?;
                    self.drain_buffered_persists(clock, node, shard)?;
                }
            }
            MultiEvent::Timer { node, shard, generation, at } => {
                if self.nodes[node].crashed
                    || self.nodes[node].generation != generation
                    || self.nodes[node].timer_at[shard] != Some(Timestamp(at))
                {
                    return Ok(());
                }
                self.nodes[node].timer_at[shard] = None;
                self.report.timer_wakeups += 1;
                self.nodes[node].shards[shard]
                    .handle_timeout(Timestamp(clock.now))
                    .map_err(|e| format!("handle_timeout: {e}"))?;
                self.drain_shard(clock, node, shard)?;
            }
            MultiEvent::SnapshotDone(done) => self.handle_snapshot_done(clock, done)?,
            MultiEvent::Restart { node } => self.restart_node(clock, node)?,
            MultiEvent::Blackout { targets } => {
                if self.faults.on {
                    self.blackout(clock, &targets);
                }
            }
            MultiEvent::Tick => {
                if self.faults.on {
                    self.on_tick(clock)?;
                    clock.push(clock.now + self.cfg.tick_ms * MS, MultiEvent::Tick);
                }
            }
        }
        let mut mask = core::mem::take(&mut self.touched_nodes);
        while mask != 0 {
            let nidx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if !self.nodes[nidx].crashed {
                for s in &self.nodes[nidx].shards {
                    check_shard_invariants(s).map_err(|e| format!("node {nidx}: {e}"))?;
                }
            }
        }
        Ok(())
    }

    fn handle_snapshot_done(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        ev: SnapshotDoneEvent,
    ) -> Result<(), String> {
        let SnapshotDoneEvent { node, shard, generation, group, permit_id, snap } = ev;
        if self.nodes[node].crashed || self.nodes[node].generation != generation {
            return Ok(());
        }
        let woken = self.nodes[node].snapshot_budget.release(permit_id);
        for permit in woken {
            let sidx = shard_for_group(permit.group, self.cfg.shards_per_node);
            if let Some(woken_snap) =
                self.nodes.get(permit.peer.0 as usize).and_then(|n| n.snapshots.get(&permit.group)).cloned()
            {
                clock.push(
                    clock.now + 5 * MS,
                    MultiEvent::SnapshotDone(SnapshotDoneEvent {
                        node,
                        shard: sidx,
                        generation,
                        group: permit.group,
                        permit_id: permit.id,
                        snap: woken_snap,
                    }),
                );
            }
        }
        if self.nodes[node].shards[shard].contains_group(group) {
            let adopted = self.nodes[node].shards[shard]
                .install_snapshot(Timestamp(clock.now), group, snap.through, snap.core.clone())
                .map_err(|e| format!("install_snapshot: {e}"))?;
            if adopted {
                self.nodes[node].snapshots.insert(group, snap.clone());
                self.report.snapshots_installed += 1;
                self.oracle.snapshot_installed(group, node, snap.through, snap.state);
            }
            self.drain_shard(clock, node, shard)?;
        }
        Ok(())
    }
}
