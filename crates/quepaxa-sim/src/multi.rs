//! Multi-group deterministic simulator (`MultiSim`) over `quepaxa_multi::MultiShard` (`FR-M16`).

mod config;
mod lifecycle;
mod step;
mod tick;

pub use config::{MultiSimConfig, MultiSimReport};

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bytes::Bytes;
use quepaxa::{Config, NodeId, ProposalId, Slot, Timestamp};
use quepaxa_multi::{
    BatchPersistId, GroupId, GroupPriority, GroupRole, GroupSpec, MultiShard, MultiShardConfig, PersistBatch,
    ShardId, SnapshotBudget, SnapshotPermitId, balanced_leader_order, shard_for_group,
};

use crate::disk::TornTail;
use crate::kv::State;
use crate::multi_invariants::{MultiGroupOracle, check_shard_invariants};
use crate::rng::SplitMix64;
use crate::sim_core::{Clock, Faults, MS};

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SnapshotDoneEvent {
    pub(crate) node: usize,
    pub(crate) shard: usize,
    pub(crate) generation: u64,
    pub(crate) group: GroupId,
    pub(crate) permit_id: SnapshotPermitId,
    pub(crate) snap: GroupSnap,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum MultiEvent {
    Deliver { to_node: usize, bytes: Bytes },
    PersistDone { node: usize, shard: usize, generation: u64, batch_id: BatchPersistId, fail: bool },
    Timer { node: usize, shard: usize, generation: u64, at: u64 },
    SnapshotDone(SnapshotDoneEvent),
    Restart { node: usize },
    Blackout { targets: Vec<usize> },
    Tick,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct GroupSnap {
    pub(crate) through: Slot,
    pub(crate) core: Bytes,
    pub(crate) state: State,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum SplitScript {
    #[default]
    Idle,
    Splitting {
        child: GroupId,
    },
    SplitDone {
        child: GroupId,
    },
    Merging,
    Done,
}

pub(crate) struct SimNode {
    pub(crate) shards: Vec<MultiShard>,
    pub(crate) generation: u64,
    pub(crate) crashed: bool,
    pub(crate) wal: BTreeMap<GroupId, Vec<Bytes>>,
    /// Snapshot watermark atomically reflected in `wal` via a landed `replace: true` checkpoint.
    pub(crate) wal_snap: BTreeMap<GroupId, GroupSnap>,
    pub(crate) live_specs: BTreeMap<GroupId, GroupSpec>,
    pub(crate) tombstoned: BTreeSet<GroupId>,
    pub(crate) pending_batches: BTreeMap<(usize, BatchPersistId), PersistBatch>,
    pub(crate) buffered_persists: BTreeMap<(usize, BatchPersistId), PersistBatch>,
    pub(crate) has_persisted_group: BTreeSet<GroupId>,
    pub(crate) torn_tails: BTreeMap<GroupId, TornTail>,
    pub(crate) timer_at: Vec<Option<Timestamp>>,
    pub(crate) snapshots: BTreeMap<GroupId, GroupSnap>,
    pub(crate) snapshot_budget: SnapshotBudget,
    /// Tracks `(GroupId, ProposalId) -> write payload` for local writes awaiting `Committed`.
    pub(crate) inflight_writes: HashMap<(GroupId, ProposalId), Bytes>,
    /// Tracks `(GroupId, ProposalId) -> target group` for split barriers.
    pub(crate) pending_splits: HashMap<(GroupId, ProposalId), GroupId>,
    /// Tracks in-flight `PersistBatch`es whose records carried `replace: true` and their snapshot.
    pub(crate) pending_replace_snaps: BTreeMap<(GroupId, quepaxa::PersistId), GroupSnap>,
}

pub(crate) struct MultiState {
    pub(crate) cfg: MultiSimConfig,
    pub(crate) rng: SplitMix64,
    pub(crate) next_tag: u64,
    pub(crate) nodes: Vec<SimNode>,
    pub(crate) faults: Faults,
    pub(crate) oracle: MultiGroupOracle,
    pub(crate) group_members: BTreeMap<GroupId, Vec<NodeId>>,
    pub(crate) split_script: SplitScript,
    pub(crate) touched_nodes: u64,
    pub(crate) report: MultiSimReport,
}

/// Deterministic multi-group simulator driving real [`MultiShard`] instances.
pub struct MultiSim {
    clock: Clock<MultiEvent>,
    st: MultiState,
}

impl std::fmt::Debug for MultiSim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiSim")
            .field("seed", &self.st.cfg.seed)
            .field("nodes", &self.st.nodes.len())
            .field("shards_per_node", &self.st.cfg.shards_per_node)
            .field("now", &self.clock.now)
            .finish_non_exhaustive()
    }
}

impl MultiSim {
    /// Initializes a deterministic multi-group simulation from `cfg`.
    ///
    /// # Panics
    ///
    /// Panics if `cfg.nodes == 0`, `cfg.shards_per_node == 0`, total nodes exceed 64,
    /// or initial group specs fail validation.
    #[must_use]
    pub fn new(cfg: MultiSimConfig) -> Self {
        assert!(cfg.nodes > 0, "MultiSimConfig::nodes must be positive");
        assert!(cfg.shards_per_node > 0, "MultiSimConfig::shards_per_node must be positive");
        let total_nodes = cfg.nodes + cfg.observer_nodes;
        assert!(total_nodes <= 64, "MultiSim supports at most 64 nodes (got {total_nodes})");
        let rng = SplitMix64::new(cfg.seed ^ 0x517c_c1b7_2722_0a95);
        let mut nodes = Vec::with_capacity(total_nodes);
        for _ in 0..total_nodes {
            let shards = (0..cfg.shards_per_node)
                .map(|s| MultiShard::new(MultiState::shard_cfg(&cfg, s)).expect("valid MultiShardConfig"))
                .collect();
            nodes.push(SimNode {
                shards,
                generation: 0,
                crashed: false,
                wal: BTreeMap::new(),
                wal_snap: BTreeMap::new(),
                live_specs: BTreeMap::new(),
                tombstoned: BTreeSet::new(),
                pending_batches: BTreeMap::new(),
                buffered_persists: BTreeMap::new(),
                has_persisted_group: BTreeSet::new(),
                torn_tails: BTreeMap::new(),
                timer_at: vec![None; cfg.shards_per_node],
                snapshots: BTreeMap::new(),
                snapshot_budget: SnapshotBudget::new(cfg.snapshot_budget),
                inflight_writes: HashMap::new(),
                pending_splits: HashMap::new(),
                pending_replace_snaps: BTreeMap::new(),
            });
        }

        let faults = Faults::new(cfg.directed_cuts.clone());
        let mut clock = Clock::new();
        let mut st = MultiState {
            rng,
            next_tag: 0,
            nodes,
            faults,
            oracle: MultiGroupOracle::new(total_nodes),
            group_members: BTreeMap::new(),
            split_script: SplitScript::Idle,
            touched_nodes: 0,
            report: MultiSimReport::default(),
            cfg,
        };

        let voting_members: Vec<NodeId> = (0..st.cfg.nodes).map(|i| NodeId(i as u32)).collect();
        for g in 1..=(st.cfg.groups as u64) {
            let gid = GroupId(g);
            let priority = if g == 1 { GroupPriority::High } else { GroupPriority::Normal };
            st.create_cluster_group(&mut clock, gid, &voting_members, priority);
        }
        if let Some(absent) = st.cfg.absent_node
            && absent < st.nodes.len()
        {
            st.faults.cut.insert(absent);
        }
        if st.cfg.fault_phase_ms > 0 {
            for (at, targets) in st.cfg.blackouts.clone() {
                clock.push(at * MS, MultiEvent::Blackout { targets });
            }
            clock.push(st.cfg.tick_ms * MS, MultiEvent::Tick);
        }
        Self { clock, st }
    }

    /// Creates `gid` across all voting and observer nodes with balanced `leader_order`.
    pub fn create_cluster_group(&mut self, gid: GroupId, members: &[NodeId], priority: GroupPriority) {
        self.st.create_cluster_group(&mut self.clock, gid, members, priority);
    }

    /// Returns a reference to `(node, shard_idx)`'s [`MultiShard`].
    #[must_use]
    pub fn shard(&self, node: usize, shard_idx: usize) -> &MultiShard {
        &self.st.nodes[node].shards[shard_idx]
    }

    /// Returns a mutable reference to `(node, shard_idx)`'s [`MultiShard`].
    pub fn shard_mut(&mut self, node: usize, shard_idx: usize) -> &mut MultiShard {
        &mut self.st.nodes[node].shards[shard_idx]
    }

    /// Executes the full simulation (fault phase + heal + settle phase) and validates invariants.
    ///
    /// # Errors
    ///
    /// Returns an invariant or liveness failure message if any safety or linearizability check fails.
    pub fn run(mut self) -> Result<MultiSimReport, String> {
        let fault_end = self.st.cfg.fault_phase_ms * MS;
        let settle_end = fault_end + self.st.cfg.settle_phase_ms * MS;

        self.clock.run_until(fault_end, false, &mut self.st, |clock, st, ev| {
            st.dispatch(clock, ev)?;
            Ok(false)
        })?;
        self.st.heal_and_stop_faults(fault_end, &mut self.clock)?;
        self.clock.run_until(settle_end, true, &mut self.st, |clock, st, ev| {
            st.dispatch(clock, ev)?;
            Ok(false)
        })?;

        self.st.oracle.check_all()?;
        self.st.check_all_shards()?;
        Ok(self.st.finish_report())
    }

    /// Runs only until all live shards converge to idle or `max_ms` elapses.
    ///
    /// # Errors
    ///
    /// Returns any invariant error encountered while settling.
    pub fn settle_until_idle(&mut self, max_ms: u64) -> Result<(), String> {
        self.st.faults.heal();
        let limit = self.clock.now + max_ms * MS;
        self.clock.run_until(limit, true, &mut self.st, |clock, st, ev| {
            st.dispatch(clock, ev)?;
            Ok(st.all_shards_idle())
        })?;
        self.st.oracle.check_all()
    }

    /// Advances virtual time by `duration_ms` without injecting traffic and returns timer wakeups fired.
    ///
    /// # Errors
    ///
    /// Returns any invariant violation triggered while checking idle shards.
    pub fn check_idle_window(&mut self, duration_ms: u64) -> Result<u64, String> {
        let before = self.st.report.timer_wakeups;
        let end = self.clock.now + duration_ms * MS;
        self.clock.run_until(end, true, &mut self.st, |clock, st, ev| {
            st.dispatch(clock, ev)?;
            Ok(false)
        })?;
        self.clock.now = self.clock.now.max(end);
        self.st.check_all_shards()?;
        Ok(self.st.report.timer_wakeups - before)
    }

    /// Whether every shard on every non-crashed node reports `is_idle() == true`.
    #[must_use]
    pub fn all_shards_idle(&self) -> bool {
        self.st.all_shards_idle()
    }
}

impl MultiState {
    pub(crate) fn shard_cfg(cfg: &MultiSimConfig, shard_idx: usize) -> MultiShardConfig {
        let mut sc = MultiShardConfig::new(ShardId(shard_idx as u32), cfg.shards_per_node);
        sc.max_ops_per_group_turn = cfg.max_ops_per_group_turn;
        sc.straggler_retained_slots = cfg.straggler_retained_slots;
        sc.straggler_cooldown_ns = 100 * MS;
        sc.max_observer_polls_per_tick = cfg.max_observer_polls_per_tick;
        sc.observer_poll_backoff_ns = 20 * MS;
        sc.snapshot_budget = cfg.snapshot_budget;
        sc
    }

    pub(crate) fn build_group_spec(
        &mut self,
        gid: GroupId,
        node_idx: usize,
        members: &[NodeId],
        order: &[NodeId],
        priority: GroupPriority,
    ) -> GroupSpec {
        let mut seed = [0u8; 32];
        for chunk in seed.as_chunks_mut::<8>().0 {
            chunk.copy_from_slice(&self.rng.next_u64().to_le_bytes());
        }
        let mut rcfg = Config::new(gid.to_cluster_id(), NodeId(node_idx as u32), members.to_vec(), seed);
        rcfg.leader_order = order.to_vec();
        rcfg.max_batch_bytes = 4096;
        rcfg.max_message_bytes = 2 * 4096 + 1024;
        let role = if node_idx < self.cfg.nodes {
            GroupRole::Voter
        } else {
            rcfg.follow_interval = Some(rcfg.retransmit_interval);
            GroupRole::Observer
        };
        let mut spec = GroupSpec::new(gid, rcfg);
        spec.role = role;
        spec.priority = priority;
        spec
    }

    pub(crate) fn create_cluster_group(
        &mut self,
        clock: &mut Clock<MultiEvent>,
        gid: GroupId,
        members: &[NodeId],
        priority: GroupPriority,
    ) {
        let order = balanced_leader_order(gid, members);
        self.group_members.insert(gid, members.to_vec());
        self.oracle.ensure_group(gid);
        let shard_idx = shard_for_group(gid, self.cfg.shards_per_node);

        for node_idx in 0..self.nodes.len() {
            let spec = self.build_group_spec(gid, node_idx, members, &order, priority);
            self.nodes[node_idx].live_specs.insert(gid, spec.clone());
            self.nodes[node_idx].wal.entry(gid).or_default();
            if !self.nodes[node_idx].crashed {
                self.nodes[node_idx].shards[shard_idx]
                    .create_group(Timestamp(clock.now), spec)
                    .expect("create_group");
                self.drain_shard(clock, node_idx, shard_idx).expect("drain after create_group");
            }
        }
    }

    pub(crate) fn all_shards_idle(&self) -> bool {
        self.nodes.iter().all(|n| !n.crashed && n.shards.iter().all(MultiShard::is_idle))
    }

    pub(crate) fn check_all_shards(&self) -> Result<(), String> {
        for (nidx, node) in self.nodes.iter().enumerate() {
            for shard in &node.shards {
                check_shard_invariants(shard).map_err(|e| format!("node {nidx}: {e}"))?;
            }
        }
        Ok(())
    }

    fn finish_report(mut self) -> MultiSimReport {
        let mut shard_fps = Vec::new();
        let mut metrics_fps = Vec::new();
        let mut persist_batches = 0u64;
        let mut persist_groups = 0u64;
        let mut malformed = 0u64;
        let mut tombstone = 0u64;
        let mut fp = 0xcbf2_9ce4_8422_2325_u64;

        for node in &self.nodes {
            for shard in &node.shards {
                let sfp = shard.fingerprint();
                let mfp = shard.metrics().fingerprint();
                shard_fps.push(sfp);
                metrics_fps.push(mfp);
                fp = fp.wrapping_mul(0x0100_0000_01b3) ^ sfp;
                fp = fp.wrapping_mul(0x0100_0000_01b3) ^ mfp;
                persist_batches += shard.metrics().persist_batches;
                persist_groups += shard.metrics().persist_groups_coalesced;
                malformed += shard.metrics().malformed_packets;
                tombstone += shard.metrics().tombstone_drops;
            }
        }

        self.report.fingerprint = fp;
        self.report.shard_fingerprints = shard_fps;
        self.report.metrics_fingerprints = metrics_fps;
        self.report.commits_total = self.oracle.total_committed_slots();
        self.report.reads_total = self.oracle.total_reads();
        self.report.persist_batches = persist_batches;
        self.report.persist_groups_coalesced = persist_groups;
        self.report.malformed_dropped = malformed;
        self.report.tombstone_drops = tombstone;
        self.report
    }
}
