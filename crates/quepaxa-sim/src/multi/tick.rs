//! Tick fault injection and workload generation for [`super::MultiSim`].

use bytes::Bytes;
use quepaxa::{NodeId, Timestamp};
use quepaxa_multi::{GroupId, MultiError, shard_for_group};

use super::{MultiEvent, MultiState};
use crate::kv::{KEYS, write_payload};
use crate::sim_core::{Clock, Faults, MS, chance};

impl MultiState {
    pub(crate) fn on_tick(&mut self, clock: &mut Clock<MultiEvent>) -> Result<(), String> {
        if chance(&mut self.rng, self.cfg.partition_per_mille) && self.cfg.absent_node.is_none() {
            if self.faults.cut.is_empty() {
                let victim = self.rng.below(self.nodes.len() as u64) as usize;
                self.faults.cut.insert(victim);
            } else {
                self.faults.cut.clear();
            }
        }
        if self.nodes.len() > 1 && chance(&mut self.rng, self.cfg.asymmetric_partition_per_mille) {
            if self.faults.directed_cut.is_empty() {
                let from = self.rng.below(self.nodes.len() as u64) as usize;
                let mut to = self.rng.below(self.nodes.len() as u64) as usize;
                while to == from {
                    to = self.rng.below(self.nodes.len() as u64) as usize;
                }
                self.faults.directed_cut.insert((from, to));
            } else {
                self.faults.directed_cut.clear();
            }
        }
        if chance(&mut self.rng, self.cfg.blackout_per_mille) {
            let targets = Faults::pick_blackout_targets(&mut self.rng, (0..self.cfg.nodes).collect());
            self.blackout(clock, &targets);
        } else if chance(&mut self.rng, self.cfg.crash_per_mille) {
            let victim = self.rng.below(self.nodes.len() as u64) as usize;
            if self.cfg.absent_node != Some(victim) {
                self.crash_node(clock, victim);
            }
        }
        if self.cfg.inject_junk_packets {
            let to = self.rng.below(self.nodes.len() as u64) as usize;
            if !self.nodes[to].crashed {
                self.nodes[to].shards[0]
                    .handle_message(Timestamp(clock.now), Bytes::from_static(b"bad-pkt"))
                    .map_err(|e| format!("malformed handle_message: {e}"))?;
                self.drain_shard(clock, to, 0)?;
            }
        }

        self.step_split_merge(clock)?;

        let gids: Vec<GroupId> = self.group_members.keys().copied().collect();
        if gids.is_empty() {
            return Ok(());
        }

        let gid = gids[self.rng.below(gids.len() as u64) as usize];
        self.propose_one(clock, gid)?;
        if let Some(hot) = self.cfg.hot_group
            && self.group_members.contains_key(&hot)
        {
            for _ in 0..4 {
                self.propose_one(clock, hot)?;
            }
        }

        let r_gid = gids[self.rng.below(gids.len() as u64) as usize];
        let node_idx = self.rng.below(self.nodes.len() as u64) as usize;
        let sidx = shard_for_group(r_gid, self.cfg.shards_per_node);
        if !self.nodes[node_idx].crashed
            && self.nodes[node_idx].shards[sidx].contains_group(r_gid)
            && let Ok(id) = self.nodes[node_idx].shards[sidx].read_barrier(Timestamp(clock.now), r_gid)
        {
            let key = b'0' + (self.rng.below(KEYS) as u8);
            self.oracle.read_invoked(r_gid, node_idx, id, key);
            self.drain_shard(clock, node_idx, sidx)?;
        }

        if self.cfg.enable_window_rebalance {
            for node_idx in 0..self.nodes.len() {
                if self.nodes[node_idx].crashed {
                    continue;
                }
                self.mark_touched(node_idx);
                let peer = NodeId(((node_idx + 1) % self.nodes.len()) as u32);
                let rtt = (2 + self.rng.below(20)) * MS;
                for sidx in 0..self.cfg.shards_per_node {
                    self.nodes[node_idx].shards[sidx].note_peer_rtt(Timestamp(clock.now), peer, rtt);
                    self.nodes[node_idx].shards[sidx].rebalance_in_flight_slots(16);
                }
            }
        }
        Ok(())
    }

    fn propose_one(&mut self, clock: &mut Clock<MultiEvent>, gid: GroupId) -> Result<(), String> {
        let Some(members) = self.group_members.get(&gid) else {
            return Ok(());
        };
        if members.is_empty() {
            return Ok(());
        }
        let node_idx = members[self.rng.below(members.len() as u64) as usize].0 as usize;
        let sidx = shard_for_group(gid, self.cfg.shards_per_node);
        if self.nodes[node_idx].crashed || !self.nodes[node_idx].shards[sidx].contains_group(gid) {
            return Ok(());
        }
        let key = self.rng.below(KEYS);
        self.next_tag += 1;
        let tag = format!("{}:{node_idx}", self.next_tag);
        let payload = write_payload(key, &tag, 0);
        match self.nodes[node_idx].shards[sidx].propose(Timestamp(clock.now), gid, payload.clone()) {
            Ok(id) => {
                self.nodes[node_idx].inflight_writes.insert((gid, id), payload.clone());
                self.oracle.write_invoked(gid, payload);
                self.drain_shard(clock, node_idx, sidx)?;
            }
            Err(
                MultiError::GroupBusy(_)
                | MultiError::ShardBusy
                | MultiError::GroupMerging(_)
                | MultiError::Fenced
                | MultiError::Replica(quepaxa::Error::Busy),
            ) => {}
            Err(e) => return Err(format!("propose node {node_idx} group {}: {e}", gid.0)),
        }
        Ok(())
    }
}
