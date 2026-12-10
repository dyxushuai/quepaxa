//! Crash/restart, compaction, snapshot transfer, and Split/Merge lifecycle orchestration for [`MultiSim`].

use std::collections::BTreeMap;

use bytes::Bytes;
use quepaxa::{Config, Frame, NodeId, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupPriority, GroupRole, GroupSpec, MultiError, MultiShard, SplitInit, balanced_leader_order,
    shard_for_group,
};

use super::{GroupSnap, MS, MultiEvent, MultiSim, SimNode};
use crate::kv::write_payload;

impl MultiSim {
    pub(crate) fn on_recommend_compact(&mut self, node_idx: usize, shard_idx: usize, group: GroupId) {
        self.compact_recommendations += 1;
        if !self.cfg.enable_compaction || self.nodes[node_idx].crashed {
            return;
        }
        let Some((through, core)) = self.nodes[node_idx].shards[shard_idx].group_core_state(group) else {
            return;
        };
        if self.nodes[node_idx].snapshots.get(&group).is_some_and(|s| s.through >= through) {
            return;
        }
        let state = self.oracle.deterministic_state_through(group, through);
        let snap = GroupSnap { through, core: core.clone(), state };
        self.nodes[node_idx].snapshots.insert(group, snap);
        let _ =
            self.nodes[node_idx].shards[shard_idx].compact_group(Timestamp(self.now), group, through, core);
    }

    pub(crate) fn on_split_ready(
        &mut self,
        node_idx: usize,
        parent: GroupId,
        child: GroupId,
        split_slot: Slot,
    ) {
        self.nodes[node_idx].pending_splits.retain(|&(g, _), &mut c| !(g == parent && c == child));
        if self.c_split_phase != 1 || self.split_child != Some(child) {
            return;
        }
        let Some(members) = self.group_members.get(&parent).cloned() else {
            return;
        };
        self.c_split_phase = 2;
        let order = balanced_leader_order(child, &members);
        self.group_members.insert(child, members.clone());
        self.oracle.ensure_group(child);
        self.oracle
            .seed_split_child_all(parent, child, node_idx, split_slot)
            .expect("split child baseline must match agreed parent state");
        let c_shard = shard_for_group(child, self.cfg.shards_per_node);

        for nidx in 0..self.nodes.len() {
            let mut seed = [0u8; 32];
            for chunk in seed.as_chunks_mut::<8>().0 {
                chunk.copy_from_slice(&self.rng.next_u64().to_le_bytes());
            }
            let mut rcfg = Config::new(child.to_cluster_id(), NodeId(nidx as u32), members.clone(), seed);
            rcfg.leader_order = order.clone();
            rcfg.max_batch_bytes = 4096;
            rcfg.max_message_bytes = 2 * 4096 + 1024;
            rcfg.probe_peer_rtt = false;
            let role = if nidx < self.cfg.nodes {
                GroupRole::Voter
            } else {
                rcfg.follow_interval = rcfg.retransmit_interval;
                GroupRole::Observer
            };
            let mut spec = GroupSpec::new(child, rcfg);
            spec.role = role;
            spec.priority = GroupPriority::Normal;
            self.nodes[nidx].live_specs.insert(child, spec.clone());
            self.nodes[nidx].wal.entry(child).or_default();

            if !self.nodes[nidx].crashed {
                let p_opt = (shard_for_group(parent, self.cfg.shards_per_node) == c_shard
                    && self.nodes[nidx].shards[c_shard].contains_group(parent))
                .then_some(parent);
                if self.nodes[nidx].shards[c_shard]
                    .complete_split(Timestamp(self.now), p_opt, spec, SplitInit::Fresh)
                    .is_ok()
                {
                    self.splits_completed += 1;
                    self.drain_shard(nidx, c_shard);
                }
            }
        }
    }

    pub(crate) fn on_merge_drain_ready(&mut self, node_idx: usize, source: GroupId, target: GroupId) {
        let sidx = shard_for_group(source, self.cfg.shards_per_node);
        if self.c_split_phase == 3 {
            self.c_split_phase = 4;
            let state = self.oracle.node_state(source, node_idx).unwrap_or_default();
            let t_shard = shard_for_group(target, self.cfg.shards_per_node);
            if !self.nodes[node_idx].crashed && self.nodes[node_idx].shards[t_shard].contains_group(target) {
                for (k, val) in state {
                    self.next_tag += 1;
                    let key_num = u64::from(k.saturating_sub(b'0'));
                    let payload = write_payload(key_num, &format!("merge:{}", self.next_tag), val.len());
                    if let Ok(id) = self.nodes[node_idx].shards[t_shard].propose(
                        Timestamp(self.now),
                        target,
                        payload.clone(),
                    ) {
                        self.nodes[node_idx].inflight_writes.insert((target, id), payload.clone());
                        self.oracle.write_invoked(target, payload);
                    }
                }
                self.drain_shard(node_idx, t_shard);
            }
        }
        if !self.nodes[node_idx].crashed
            && self.nodes[node_idx].shards[sidx].contains_group(source)
            && self.nodes[node_idx].shards[sidx].complete_merge_remove(source).is_ok()
        {
            self.nodes[node_idx].live_specs.remove(&source);
            self.nodes[node_idx].tombstoned.insert(source);
            self.oracle.abandon_group_node(source, node_idx);
            self.merges_completed += 1;
            self.drain_shard(node_idx, sidx);
        }
    }

    pub(crate) fn step_split_merge(&mut self) {
        if !self.cfg.enable_split_merge {
            return;
        }
        let parent = GroupId(2);
        let child = GroupId(1000);
        if self.c_split_phase == 0 && self.group_members.contains_key(&parent) && !self.nodes[0].crashed {
            let p_shard = shard_for_group(parent, self.cfg.shards_per_node);
            if self.nodes[0].shards[p_shard].contains_group(parent)
                && let Ok(bid) = self.nodes[0].shards[p_shard].begin_split(
                    Timestamp(self.now),
                    parent,
                    child,
                    Bytes::from_static(b"SPLIT:1000"),
                )
            {
                self.nodes[0].pending_splits.insert((parent, bid), child);
                self.c_split_phase = 1;
                self.split_child = Some(child);
                self.drain_shard(0, p_shard);
            }
        } else if self.c_split_phase == 2 && self.now >= (self.cfg.fault_phase_ms * MS) / 2 {
            let target = GroupId(1);
            let c_shard = shard_for_group(child, self.cfg.shards_per_node);
            let mut started = false;
            for nidx in 0..self.nodes.len() {
                if !self.nodes[nidx].crashed
                    && self.nodes[nidx].shards[c_shard].contains_group(child)
                    && self.nodes[nidx].shards[c_shard]
                        .begin_merge_drain(Timestamp(self.now), child, target)
                        .is_ok()
                {
                    started = true;
                    self.drain_shard(nidx, c_shard);
                }
            }
            if started {
                self.c_split_phase = 3;
            }
        }
    }

    pub(crate) fn crash_node(&mut self, node_idx: usize) {
        self.crash_node_inner(node_idx, false);
    }

    pub(crate) fn blackout(&mut self, targets: &[usize]) {
        let victims: Vec<usize> = if targets.is_empty() {
            (0..self.nodes.len()).filter(|&i| !self.nodes[i].crashed).collect()
        } else {
            targets.iter().copied().filter(|&i| i < self.nodes.len() && !self.nodes[i].crashed).collect()
        };
        if victims.is_empty() {
            return;
        }
        self.blackouts += 1;
        for i in victims {
            self.crash_node_inner(i, true);
        }
    }

    fn crash_node_inner(&mut self, node_idx: usize, allow_majority: bool) {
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
                if gp.replace {
                    let snap = self.nodes[node_idx].pending_replace_snaps.remove(&(gp.group, gp.persist_id));
                    if self.rng.below(2) == 0 {
                        halted_groups.remove(&gp.group);
                        self.nodes[node_idx].torn_tail_streams.remove(&gp.group);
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
                        && self.cfg.torn_tail_per_mille > 0
                        && self.chance(self.cfg.torn_tail_per_mille))
                    .then(|| gp.records[keep].to_bytes());
                    let node = &mut self.nodes[node_idx];
                    let wal = node.wal.entry(gp.group).or_default();
                    wal.extend(gp.records.into_iter().take(keep).map(Frame::into_bytes));
                    let wal_nonempty = !wal.is_empty();
                    let prefix = torn_candidate.as_ref().map(|_| wal.clone());
                    if wal_nonempty {
                        node.has_persisted_group.insert(gp.group);
                    }
                    if let (Some(torn_bytes), Some(prefix)) = (torn_candidate, prefix) {
                        let (stream, bad_tail) = if self.rng.below(2) == 0 && torn_bytes.len() > 1 {
                            let cut_bytes = 1 + self.rng.below((torn_bytes.len() - 1) as u64) as usize;
                            (
                                crate::disk::encode_with_torn_tail(&prefix, &torn_bytes, 4 + cut_bytes),
                                torn_bytes.slice(..cut_bytes),
                            )
                        } else {
                            let pos = self.rng.below(torn_bytes.len() as u64) as usize;
                            let mut bad = torn_bytes.to_vec();
                            bad[pos] ^= 0x5A;
                            let bad = Bytes::from(bad);
                            (crate::disk::encode_with_torn_tail(&prefix, &bad, 4 + bad.len()), bad)
                        };
                        self.nodes[node_idx].torn_tail_streams.insert(gp.group, (stream, bad_tail));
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
        self.crashes += 1;
        let down = 30 * MS + self.rng.below(150 * MS);
        self.push(self.now + down, MultiEvent::Restart { node: node_idx });
    }

    pub(crate) fn restart_node(&mut self, node_idx: usize) -> Result<(), String> {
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
        let torn_streams = std::mem::take(&mut self.nodes[node_idx].torn_tail_streams);

        for (gid, mut spec) in specs {
            for chunk in spec.config.seed.as_chunks_mut::<8>().0 {
                chunk.copy_from_slice(&self.rng.next_u64().to_le_bytes());
            }
            if let Some(ws) = wal_snap.get(&gid) {
                self.oracle.snapshot_installed(gid, node_idx, ws.through, ws.state.clone());
            }
            let sidx = shard_for_group(gid, self.cfg.shards_per_node);
            let mut records = wal.get(&gid).cloned().unwrap_or_default();
            if let Some((stream, bad_tail)) = torn_streams.get(&gid) {
                let mut unstripped = records.clone();
                unstripped.push(bad_tail.clone());
                match new_shards[sidx].recover_group(Timestamp(self.now), spec.clone(), unstripped) {
                    Err(MultiError::Replica(quepaxa::Error::CorruptRecord { index }))
                        if index == records.len() => {}
                    other => {
                        return Err(format!(
                            "node {node_idx} group {}: expected CorruptRecord at {}, got {other:?}",
                            gid.0,
                            records.len()
                        ));
                    }
                }
                let recovered = crate::disk::recover_byte_log(&spec.config, stream, Timestamp(self.now))
                    .map_err(|e| format!("torn tail recovery node {node_idx} group {}: {e}", gid.0))?;
                if recovered != records {
                    return Err(format!(
                        "node {node_idx} group {}: torn tail recovery prefix mismatch",
                        gid.0
                    ));
                }
                records = recovered;
                self.torn_tails_recovered += 1;
            }
            if !has_persisted.contains(&gid) && records.is_empty() {
                new_shards[sidx]
                    .create_group(Timestamp(self.now), spec)
                    .map_err(|e| format!("create_group node {node_idx} group {}: {e}", gid.0))?;
            } else {
                if records.is_empty() {
                    return Err(format!(
                        "amnesia on node {node_idx} group {}: durable WAL is empty after prior persist",
                        gid.0
                    ));
                }
                new_shards[sidx]
                    .recover_group(Timestamp(self.now), spec, records)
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
            self.drain_shard(node_idx, sidx);
        }
        for (gid, snap) in all_snaps {
            let sidx = shard_for_group(gid, shard_count);
            if self.nodes[node_idx].shards[sidx].contains_group(gid) {
                let adopted = self.nodes[node_idx].shards[sidx]
                    .install_snapshot(Timestamp(self.now), gid, snap.through, snap.core)
                    .map_err(|e| format!("restart install_snapshot: {e}"))?;
                if adopted {
                    self.snapshots_installed += 1;
                    self.oracle.snapshot_installed(gid, node_idx, snap.through, snap.state);
                }
                self.drain_shard(node_idx, sidx);
            }
        }
        Ok(())
    }

    pub(crate) fn heal_and_stop_faults(&mut self, at: u64) -> Result<(), String> {
        self.now = self.now.max(at);
        self.faults_on = false;
        self.cut.clear();
        self.directed_cut.clear();
        for i in 0..self.nodes.len() {
            if self.nodes[i].crashed {
                self.restart_node(i)?;
            }
        }
        Ok(())
    }
}
