//! Multi-group deterministic simulator (`MultiSim`) over `quepaxa_multi::MultiShard` (`FR-M16`).

mod config;
mod lifecycle;
mod step;

pub use config::{MultiSimConfig, MultiSimReport};

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};

use bytes::Bytes;
use quepaxa::{Config, NodeId, ProposalId, Slot, Timestamp};
use quepaxa_multi::{
    BatchPersistId, GroupId, GroupPriority, GroupRole, GroupSpec, MultiShard, MultiShardConfig, PersistBatch,
    ShardId, SnapshotBudget, SnapshotPermitId, balanced_leader_order, shard_for_group,
};

use crate::kv::State;
use crate::multi_invariants::{MultiGroupOracle, check_shard_invariants};
use crate::rng::SplitMix64;

pub(crate) const MS: u64 = 1_000_000;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum MultiEvent {
    Deliver {
        to_node: usize,
        bytes: Bytes,
    },
    PersistDone {
        node: usize,
        shard: usize,
        generation: u64,
        batch_id: BatchPersistId,
        fail: bool,
    },
    Timer {
        node: usize,
        shard: usize,
        generation: u64,
        at: u64,
    },
    SnapshotDone {
        node: usize,
        shard: usize,
        generation: u64,
        group: GroupId,
        permit_id: SnapshotPermitId,
        through: Slot,
        core: Bytes,
        state: State,
    },
    Restart {
        node: usize,
    },
    Blackout {
        targets: Vec<usize>,
    },
    Tick,
}

#[derive(Clone)]
pub(crate) struct GroupSnap {
    pub(crate) through: Slot,
    pub(crate) core: Bytes,
    pub(crate) state: State,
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
    pub(crate) torn_tail_streams: BTreeMap<GroupId, (Vec<u8>, Bytes)>,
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

/// Deterministic multi-group simulator driving real [`MultiShard`] instances.
pub struct MultiSim {
    pub(crate) cfg: MultiSimConfig,
    pub(crate) rng: SplitMix64,
    pub(crate) now: u64,
    pub(crate) seq: u64,
    pub(crate) next_tag: u64,
    pub(crate) queue: BinaryHeap<Reverse<(u64, u64, MultiEvent)>>,
    pub(crate) nodes: Vec<SimNode>,
    pub(crate) cut: BTreeSet<usize>,
    pub(crate) directed_cut: BTreeSet<(usize, usize)>,
    pub(crate) faults_on: bool,
    pub(crate) oracle: MultiGroupOracle,
    pub(crate) group_members: BTreeMap<GroupId, Vec<NodeId>>,
    pub(crate) c_split_phase: u8,
    pub(crate) split_child: Option<GroupId>,
    pub(crate) compact_recommendations: u64,
    pub(crate) snapshots_installed: u64,
    pub(crate) splits_completed: u64,
    pub(crate) merges_completed: u64,
    pub(crate) groups_retired: u64,
    pub(crate) timer_wakeups: u64,
    pub(crate) crashes: u64,
    pub(crate) storage_failures: u64,
    pub(crate) unknown_group_msgs: u64,
    pub(crate) ooo_persist_probed: u64,
    pub(crate) blackouts: u64,
    pub(crate) torn_tails_recovered: u64,
}

impl std::fmt::Debug for MultiSim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiSim")
            .field("seed", &self.cfg.seed)
            .field("nodes", &self.nodes.len())
            .field("shards_per_node", &self.cfg.shards_per_node)
            .field("now", &self.now)
            .finish_non_exhaustive()
    }
}

impl MultiSim {
    /// Initializes a deterministic multi-group simulation from `cfg`.
    ///
    /// # Panics
    ///
    /// Panics if `cfg.nodes == 0` or `cfg.shards_per_node == 0` or initial group specs fail validation.
    #[must_use]
    pub fn new(cfg: MultiSimConfig) -> Self {
        assert!(cfg.nodes > 0, "MultiSimConfig::nodes must be positive");
        assert!(cfg.shards_per_node > 0, "MultiSimConfig::shards_per_node must be positive");
        let total_nodes = cfg.nodes + cfg.observer_nodes;
        let rng = SplitMix64::new(cfg.seed ^ 0x517c_c1b7_2722_0a95);
        let mut nodes = Vec::with_capacity(total_nodes);
        for _ in 0..total_nodes {
            let shards = (0..cfg.shards_per_node)
                .map(|s| MultiShard::new(Self::shard_cfg(&cfg, s)).expect("valid MultiShardConfig"))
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
                torn_tail_streams: BTreeMap::new(),
                timer_at: vec![None; cfg.shards_per_node],
                snapshots: BTreeMap::new(),
                snapshot_budget: SnapshotBudget::new(cfg.snapshot_budget),
                inflight_writes: HashMap::new(),
                pending_splits: HashMap::new(),
                pending_replace_snaps: BTreeMap::new(),
            });
        }

        let mut sim = Self {
            rng,
            now: 0,
            seq: 0,
            next_tag: 0,
            queue: BinaryHeap::new(),
            nodes,
            cut: BTreeSet::new(),
            directed_cut: BTreeSet::new(),
            faults_on: true,
            oracle: MultiGroupOracle::new(total_nodes),
            group_members: BTreeMap::new(),
            c_split_phase: 0,
            split_child: None,
            compact_recommendations: 0,
            snapshots_installed: 0,
            splits_completed: 0,
            merges_completed: 0,
            groups_retired: 0,
            timer_wakeups: 0,
            crashes: 0,
            storage_failures: 0,
            unknown_group_msgs: 0,
            ooo_persist_probed: 0,
            blackouts: 0,
            torn_tails_recovered: 0,
            cfg,
        };

        let voting_members: Vec<NodeId> = (0..sim.cfg.nodes).map(|i| NodeId(i as u32)).collect();
        for g in 1..=(sim.cfg.groups as u64) {
            let gid = GroupId(g);
            let priority = if g == 1 { GroupPriority::High } else { GroupPriority::Normal };
            sim.create_cluster_group(gid, &voting_members, priority);
        }
        if let Some(absent) = sim.cfg.absent_node
            && absent < sim.nodes.len()
        {
            sim.cut.insert(absent);
        }
        if sim.cfg.fault_phase_ms > 0 {
            for (at, targets) in sim.cfg.blackouts.clone() {
                sim.push(at * MS, MultiEvent::Blackout { targets });
            }
            sim.push(sim.cfg.tick_ms * MS, MultiEvent::Tick);
        }
        sim
    }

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

    /// Creates `gid` across all voting and observer nodes with balanced `leader_order`.
    pub fn create_cluster_group(&mut self, gid: GroupId, members: &[NodeId], priority: GroupPriority) {
        let order = balanced_leader_order(gid, members);
        self.group_members.insert(gid, members.to_vec());
        self.oracle.ensure_group(gid);
        let shard_idx = shard_for_group(gid, self.cfg.shards_per_node);

        for node_idx in 0..self.nodes.len() {
            let mut seed = [0u8; 32];
            for chunk in seed.as_chunks_mut::<8>().0 {
                chunk.copy_from_slice(&self.rng.next_u64().to_le_bytes());
            }
            let mut rcfg = Config::new(gid.to_cluster_id(), NodeId(node_idx as u32), members.to_vec(), seed);
            rcfg.leader_order = order.clone();
            rcfg.max_batch_bytes = 4096;
            rcfg.max_message_bytes = 2 * 4096 + 1024;
            rcfg.probe_peer_rtt = false;
            let role = if node_idx < self.cfg.nodes {
                GroupRole::Voter
            } else {
                rcfg.follow_interval = rcfg.retransmit_interval;
                GroupRole::Observer
            };
            let mut spec = GroupSpec::new(gid, rcfg);
            spec.role = role;
            spec.priority = priority;
            self.nodes[node_idx].live_specs.insert(gid, spec.clone());
            self.nodes[node_idx].wal.entry(gid).or_default();
            if !self.nodes[node_idx].crashed {
                self.nodes[node_idx].shards[shard_idx]
                    .create_group(Timestamp(self.now), spec)
                    .expect("create_group");
                self.drain_shard(node_idx, shard_idx);
            }
        }
    }

    /// Returns a reference to `(node, shard_idx)`'s [`MultiShard`].
    #[must_use]
    pub fn shard(&self, node: usize, shard_idx: usize) -> &MultiShard {
        &self.nodes[node].shards[shard_idx]
    }

    /// Returns a mutable reference to `(node, shard_idx)`'s [`MultiShard`].
    pub fn shard_mut(&mut self, node: usize, shard_idx: usize) -> &mut MultiShard {
        &mut self.nodes[node].shards[shard_idx]
    }

    /// Executes the full simulation (fault phase + heal + settle phase) and validates invariants.
    ///
    /// # Errors
    ///
    /// Returns an invariant or liveness failure message if any safety or linearizability check fails.
    pub fn run(mut self) -> Result<MultiSimReport, String> {
        let fault_end = self.cfg.fault_phase_ms * MS;
        let settle_end = fault_end + self.cfg.settle_phase_ms * MS;

        while let Some(&Reverse((at, _, _))) = self.queue.peek() {
            if at >= fault_end && self.faults_on {
                self.heal_and_stop_faults(fault_end)?;
            }
            if at > settle_end {
                break;
            }
            let Reverse((at, _, ev)) = self.queue.pop().expect("peeked");
            self.now = self.now.max(at);
            self.dispatch(ev)?;
        }

        if self.faults_on {
            self.heal_and_stop_faults(fault_end)?;
            while let Some(&Reverse((at, _, _))) = self.queue.peek() {
                if at > settle_end {
                    break;
                }
                let Reverse((at, _, ev)) = self.queue.pop().expect("peeked");
                self.now = self.now.max(at);
                self.dispatch(ev)?;
            }
        }

        self.oracle.check_all()?;
        for node in &self.nodes {
            for shard in &node.shards {
                check_shard_invariants(shard)?;
            }
        }
        Ok(self.build_report())
    }

    /// Runs only until all live shards converge to idle or `max_ms` elapses.
    ///
    /// # Errors
    ///
    /// Returns any invariant error encountered while settling.
    pub fn settle_until_idle(&mut self, max_ms: u64) -> Result<(), String> {
        self.faults_on = false;
        self.cut.clear();
        self.directed_cut.clear();
        let limit = self.now + max_ms * MS;
        while let Some(&Reverse((at, _, _))) = self.queue.peek() {
            if at > limit {
                break;
            }
            let Reverse((at, _, ev)) = self.queue.pop().expect("peeked");
            self.now = self.now.max(at);
            self.dispatch(ev)?;
            if self.all_shards_idle() {
                break;
            }
        }
        self.oracle.check_all()
    }

    /// Advances virtual time by `duration_ms` without injecting traffic and returns timer wakeups fired.
    ///
    /// # Errors
    ///
    /// Returns any invariant violation triggered while checking idle shards.
    pub fn check_idle_window(&mut self, duration_ms: u64) -> Result<u64, String> {
        let before = self.timer_wakeups;
        let end = self.now + duration_ms * MS;
        while let Some(&Reverse((at, _, _))) = self.queue.peek() {
            if at > end {
                break;
            }
            let Reverse((at, _, ev)) = self.queue.pop().expect("peeked");
            self.now = self.now.max(at);
            self.dispatch(ev)?;
        }
        self.now = self.now.max(end);
        for node in &self.nodes {
            for shard in &node.shards {
                check_shard_invariants(shard)?;
            }
        }
        Ok(self.timer_wakeups - before)
    }

    /// Whether every shard on every non-crashed node reports `is_idle() == true`.
    #[must_use]
    pub fn all_shards_idle(&self) -> bool {
        self.nodes.iter().all(|n| !n.crashed && n.shards.iter().all(MultiShard::is_idle))
    }

    fn build_report(&self) -> MultiSimReport {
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

        MultiSimReport {
            fingerprint: fp,
            shard_fingerprints: shard_fps,
            metrics_fingerprints: metrics_fps,
            commits_total: self.oracle.total_committed_slots(),
            reads_total: self.oracle.total_reads(),
            persist_batches,
            persist_groups_coalesced: persist_groups,
            malformed_dropped: malformed,
            tombstone_drops: tombstone,
            unknown_group_msgs: self.unknown_group_msgs,
            compact_recommendations: self.compact_recommendations,
            snapshots_installed: self.snapshots_installed,
            splits_completed: self.splits_completed,
            merges_completed: self.merges_completed,
            groups_retired: self.groups_retired,
            timer_wakeups: self.timer_wakeups,
            crashes: self.crashes,
            storage_failures: self.storage_failures,
            ooo_persist_probed: self.ooo_persist_probed,
            blackouts: self.blackouts,
            torn_tails_recovered: self.torn_tails_recovered,
        }
    }
}
