//! Crash/restart, compaction, snapshot transfer, and Split/Merge lifecycle orchestration for [`super::MultiSim`].

use std::collections::BTreeMap;

use bytes::Bytes;
use quepaxa::{Frame, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupPriority, MultiError, MultiShard, SplitInit, balanced_leader_order, shard_for_group,
};

use super::{GroupSnap, MultiEvent, MultiState, SimNode, SplitScript};
use crate::disk;
use crate::kv::write_payload;
use crate::sim_core::{Clock, Faults, MS, chance};

impl MultiState {
    pub(crate) fn on_recommend_compact(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
        shard_idx: usize,
        group: GroupId,
    ) -> Result<(), String> {
        self.report.compact_recommendations += 1;
        if !self.cfg.enable_compaction || self.nodes[node_idx].crashed {
            return Ok(());
        }
        let Some((through, core)) = self.nodes[node_idx].shards[shard_idx].group_core_state(group) else {
            return Ok(());
        };
        if self.nodes[node_idx].snapshots.get(&group).is_some_and(|s| s.through >= through) {
            return Ok(());
        }
        let state = self.oracle.deterministic_state_through(group, through);
        let snap = GroupSnap { through, core: core.clone(), state };
        self.nodes[node_idx].snapshots.insert(group, snap);
        self.nodes[node_idx].shards[shard_idx]
            .compact_group(Timestamp(clock.now), group, through, core)
            .map_err(|e| format!("compact_group node {node_idx} group {}: {e}", group.0))
    }

    pub(crate) fn on_split_ready(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
        parent: GroupId,
        child: GroupId,
        split_slot: Slot,
    ) -> Result<(), String> {
        self.nodes[node_idx].pending_splits.retain(|&(g, _), &mut c| !(g == parent && c == child));
        let SplitScript::Splitting { child: expected } = self.split_script else {
            return Ok(());
        };
        if expected != child {
            return Ok(());
        }
        let Some(members) = self.group_members.get(&parent).cloned() else {
            return Ok(());
        };
        self.split_script = SplitScript::SplitDone { child };
        let order = balanced_leader_order(child, &members);
        self.group_members.insert(child, members.clone());
        self.oracle.ensure_group(child);
        self.oracle
            .seed_split_child_all(parent, child, node_idx, split_slot)
            .expect("split child baseline must match agreed parent state");
        let c_shard = shard_for_group(child, self.cfg.shards_per_node);

        let p_shard = shard_for_group(parent, self.cfg.shards_per_node);
        for nidx in 0..self.nodes.len() {
            let spec = self.build_group_spec(child, nidx, &members, &order, GroupPriority::Normal);
            self.nodes[nidx].live_specs.insert(child, spec.clone());
            self.nodes[nidx].wal.entry(child).or_default();

            if !self.nodes[nidx].crashed {
                let res = if nidx == node_idx {
                    self.nodes[nidx].shards[p_shard].take_split_marker(parent, child).and_then(|marker| {
                        self.nodes[nidx].shards[c_shard].complete_split_with_marker(
                            Timestamp(clock.now),
                            &marker,
                            spec,
                            SplitInit::Fresh,
                        )
                    })
                } else {
                    self.nodes[nidx].shards[c_shard].complete_split_follower(
                        Timestamp(clock.now),
                        spec,
                        SplitInit::Fresh,
                    )
                };
                if res.is_ok() {
                    self.report.splits_completed += 1;
                    self.drain_shard(clock, nidx, c_shard)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn on_merge_drain_ready(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
        source: GroupId,
        target: GroupId,
    ) -> Result<(), String> {
        let sidx = shard_for_group(source, self.cfg.shards_per_node);
        if self.split_script == SplitScript::Merging {
            self.split_script = SplitScript::Done;
            let state = self.oracle.node_state(source, node_idx).unwrap_or_default();
            let t_shard = shard_for_group(target, self.cfg.shards_per_node);
            if !self.nodes[node_idx].crashed && self.nodes[node_idx].shards[t_shard].contains_group(target) {
                for (k, val) in state {
                    self.next_tag += 1;
                    let key_num = u64::from(k.saturating_sub(b'0'));
                    let payload = write_payload(key_num, &format!("merge:{}", self.next_tag), val.len());
                    if let Ok(id) = self.nodes[node_idx].shards[t_shard].propose(
                        Timestamp(clock.now),
                        target,
                        payload.clone(),
                    ) {
                        self.nodes[node_idx].inflight_writes.insert((target, id), payload.clone());
                        self.oracle.write_invoked(target, payload);
                    }
                }
                self.drain_shard(clock, node_idx, t_shard)?;
            }
        }
        if !self.nodes[node_idx].crashed
            && self.nodes[node_idx].shards[sidx].contains_group(source)
            && self.nodes[node_idx].shards[sidx].complete_merge_remove(source).is_ok()
        {
            self.nodes[node_idx].live_specs.remove(&source);
            self.nodes[node_idx].tombstoned.insert(source);
            self.oracle.abandon_group_node(source, node_idx);
            self.report.merges_completed += 1;
            self.drain_shard(clock, node_idx, sidx)?;
        }
        Ok(())
    }

    pub(crate) fn step_split_merge(&mut self, clock: &mut Clock<MultiEvent>) -> Result<(), String> {
        if !self.cfg.enable_split_merge {
            return Ok(());
        }
        let parent = GroupId(2);
        let child = GroupId(1000);
        match self.split_script {
            SplitScript::Idle if self.group_members.contains_key(&parent) && !self.nodes[0].crashed => {
                let p_shard = shard_for_group(parent, self.cfg.shards_per_node);
                if self.nodes[0].shards[p_shard].contains_group(parent)
                    && let Ok(bid) = self.nodes[0].shards[p_shard].begin_split(
                        Timestamp(clock.now),
                        parent,
                        child,
                        Bytes::from_static(b"SPLIT:1000"),
                    )
                {
                    self.nodes[0].pending_splits.insert((parent, bid), child);
                    self.split_script = SplitScript::Splitting { child };
                    self.drain_shard(clock, 0, p_shard)?;
                }
            }
            SplitScript::SplitDone { child } if clock.now >= (self.cfg.fault_phase_ms * MS) / 2 => {
                let target = GroupId(1);
                let c_shard = shard_for_group(child, self.cfg.shards_per_node);
                let mut started = false;
                for nidx in 0..self.nodes.len() {
                    if !self.nodes[nidx].crashed
                        && self.nodes[nidx].shards[c_shard].contains_group(child)
                        && self.nodes[nidx].shards[c_shard]
                            .begin_merge_drain(Timestamp(clock.now), child, target)
                            .is_ok()
                    {
                        started = true;
                        self.drain_shard(clock, nidx, c_shard)?;
                    }
                }
                if started {
                    self.split_script = SplitScript::Merging;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn crash_node(&mut self, clock: &mut Clock<MultiEvent>, node_idx: usize) {
        self.crash_node_inner(clock, node_idx, false);
    }

    pub(crate) fn blackout(&mut self, clock: &mut Clock<MultiEvent>, targets: &[usize]) {
        let victims = Faults::blackout_victims(self.nodes.len(), targets, |i| !self.nodes[i].crashed);
        if victims.is_empty() {
            return;
        }
        self.report.blackouts += 1;
        for i in victims {
            self.crash_node_inner(clock, i, true);
        }
    }

    fn crash_node_inner(&mut self, clock: &mut Clock<MultiEvent>, node_idx: usize, allow_majority: bool) {
        if self.nodes[node_idx].crashed {
            return;
        }
        let crashed_voters = self.nodes.iter().take(self.cfg.nodes).filter(|n| n.crashed).count();
        if !allow_majority && node_idx < self.cfg.nodes && crashed_voters * 2 + 2 >= self.cfg.nodes {
            return;
        }
        self.nodes[node_idx].buffered_persists.clear();
        let pending = std::mem::take(&mut self.nodes[node_idx].pending_batches);
        let mut halted_groups = std::collections::BTreeSet::new();
        for pb in pending.into_values() {
            for gp in pb.groups {
                if self.nodes[node_idx].tombstoned.contains(&gp.group) {
                    continue;
                }
                if gp.mode.is_replace() {
                    let snap = self.nodes[node_idx].pending_replace_snaps.remove(&(gp.group, gp.persist_id));
                    if self.rng.below(2) == 0 {
                        halted_groups.remove(&gp.group);
                        self.nodes[node_idx].torn_tails.remove(&gp.group);
                        self.nodes[node_idx]
                            .wal
                            .insert(gp.group, gp.records.into_iter().map(Frame::into_bytes).collect());
                        if self.nodes[node_idx].wal.get(&gp.group).is_some_and(|w| !w.is_empty()) {
                            self.nodes[node_idx].has_persisted_group.insert(gp.group);
                        }
                        if let Some(s) = snap {
                            self.nodes[node_idx].wal_snap.insert(gp.group, s);
                        }
                    }
                } else {
                    if halted_groups.contains(&gp.group) {
                        continue;
                    }
                    let keep = self.rng.below(gp.records.len() as u64 + 1) as usize;
                    if keep < gp.records.len() {
                        halted_groups.insert(gp.group);
                    }
                    let torn_candidate = (keep < gp.records.len()
                        && chance(&mut self.rng, self.cfg.torn_tail_per_mille))
                    .then(|| gp.records[keep].to_bytes());
                    let node = &mut self.nodes[node_idx];
                    let wal = node.wal.entry(gp.group).or_default();
                    wal.extend(gp.records.into_iter().take(keep).map(Frame::into_bytes));
                    if !wal.is_empty() {
                        node.has_persisted_group.insert(gp.group);
                    }
                    if let Some(torn_bytes) = torn_candidate {
                        let torn = disk::tear(&mut self.rng, wal, &torn_bytes);
                        self.nodes[node_idx].torn_tails.insert(gp.group, torn);
                    }
                }
            }
        }
        let n = &mut self.nodes[node_idx];
        n.crashed = true;
        n.generation += 1;
        n.timer_at.fill(None);
        n.inflight_writes.clear();
        n.pending_splits.clear();
        n.pending_replace_snaps.clear();
        self.oracle.node_restarted(node_idx);
        self.report.crashes += 1;
        let down = 30 * MS + self.rng.below(150 * MS);
        clock.push(clock.now + down, MultiEvent::Restart { node: node_idx });
    }

    pub(crate) fn restart_node(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        node_idx: usize,
    ) -> Result<(), String> {
        if !self.nodes[node_idx].crashed {
            return Ok(());
        }
        let mut new_shards: Vec<MultiShard> = (0..self.cfg.shards_per_node)
            .map(|s| MultiShard::new(Self::shard_cfg(&self.cfg, s)).expect("valid MultiShardConfig"))
            .collect();
        let specs: BTreeMap<GroupId, _> = self.nodes[node_idx].live_specs.clone();
        let wal = self.nodes[node_idx].wal.clone();
        let wal_snap = self.nodes[node_idx].wal_snap.clone();
        let all_snaps = self.nodes[node_idx].snapshots.clone();
        let has_persisted = self.nodes[node_idx].has_persisted_group.clone();
        let mut torn_tails = std::mem::take(&mut self.nodes[node_idx].torn_tails);

        for (gid, mut spec) in specs {
            for chunk in spec.config.seed.as_chunks_mut::<8>().0 {
                chunk.copy_from_slice(&self.rng.next_u64().to_le_bytes());
            }
            if let Some(ws) = wal_snap.get(&gid) {
                self.oracle.snapshot_installed(gid, node_idx, ws.through, ws.state.clone());
            }
            let sidx = shard_for_group(gid, self.cfg.shards_per_node);
            let records = wal.get(&gid).cloned().unwrap_or_default();
            if let Some(torn) = torn_tails.remove(&gid) {
                torn.verify_with(
                    &spec.config,
                    &records,
                    Timestamp(clock.now),
                    |recs| new_shards[sidx].recover_group(Timestamp(clock.now), spec.clone(), recs),
                    |e, expected_idx| {
                        matches!(e, MultiError::Replica(quepaxa::Error::CorruptRecord { index }) if *index == expected_idx)
                    },
                )
                .map_err(|e| format!("node {node_idx} group {}: {e}", gid.0))?;
                self.report.torn_tails_recovered += 1;
            }
            if !has_persisted.contains(&gid) && records.is_empty() {
                new_shards[sidx]
                    .create_group(Timestamp(clock.now), spec)
                    .map_err(|e| format!("create_group node {node_idx} group {}: {e}", gid.0))?;
            } else {
                if records.is_empty() {
                    return Err(format!(
                        "amnesia on node {node_idx} group {}: durable WAL is empty after prior persist",
                        gid.0
                    ));
                }
                new_shards[sidx]
                    .recover_group(Timestamp(clock.now), spec, records)
                    .map_err(|e| format!("recover_group node {node_idx} group {}: {e}", gid.0))?;
            }
        }

        let n: &mut SimNode = &mut self.nodes[node_idx];
        n.shards = new_shards;
        n.crashed = false;
        n.generation += 1;
        n.timer_at.fill(None);

        let shard_count = self.cfg.shards_per_node;
        for sidx in 0..shard_count {
            self.drain_shard(clock, node_idx, sidx)?;
        }
        for (gid, snap) in all_snaps {
            let sidx = shard_for_group(gid, shard_count);
            if self.nodes[node_idx].shards[sidx].contains_group(gid) {
                let adopted = self.nodes[node_idx].shards[sidx]
                    .install_snapshot(Timestamp(clock.now), gid, snap.through, snap.core)
                    .map_err(|e| format!("restart install_snapshot: {e}"))?;
                if adopted {
                    self.report.snapshots_installed += 1;
                    self.oracle.snapshot_installed(gid, node_idx, snap.through, snap.state);
                }
                self.drain_shard(clock, node_idx, sidx)?;
            }
        }
        Ok(())
    }

    pub(crate) fn heal_and_stop_faults(
        &mut self,
        at: u64,
        clock: &mut Clock<MultiEvent>,
    ) -> Result<(), String> {
        clock.now = clock.now.max(at);
        self.faults.heal();
        for i in 0..self.nodes.len() {
            if self.nodes[i].crashed {
                self.restart_node(clock, i)?;
            }
        }
        Ok(())
    }
}
