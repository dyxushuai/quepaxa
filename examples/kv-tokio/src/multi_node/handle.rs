//! Multi-node configuration, worker pool handle, and per-group config derivation.

use std::collections::BTreeMap;
use std::path::PathBuf;

use quepaxa::{Config, NodeId};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiError, SnapshotBudgetConfig, balanced_leader_order, shard_for_group,
};
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::client::{Cmd, Reply};
use crate::multi_apply::KeyRange;
use crate::sync::{Arc, Mutex, thread};
use crate::wal::{WalConfig, WalEngine};

use super::{CtrlMailbox, IoOffloader, ShardEv};

/// Configuration for starting a multi-shard node (`S` exclusive `MultiShard` worker threads).
#[derive(Debug, Clone)]
pub struct MultiNodeConfig {
    /// Number of exclusive shard worker threads (`>= 1`).
    pub num_shards: usize,
    /// Number of initial consensus groups (`GroupId(1..=N)`) created on a fresh data directory.
    pub initial_groups: u64,
    /// Require explicit genesis (`--bootstrap`) on an empty WAL/data directory (K10).
    pub bootstrap: bool,
    /// Root data directory holding `wal-*.seg` and `groups/g-*/snapshot.bin`.
    pub data_dir: PathBuf,
    /// Template replica configuration (members, timers, random seed, placement flags).
    pub base_cfg: Config,
    /// Shared segmented WAL configuration.
    pub wal: WalConfig,
    /// Global neighbor snapshot concurrency & byte budget.
    pub snapshot_budget: SnapshotBudgetConfig,
    /// Total `in_flight_slots` budget allocated per shard on periodic rebalance.
    pub total_window_budget: u32,
    /// Optional override for per-shard `straggler_durable_bytes` compaction trigger.
    pub straggler_durable_bytes: Option<u64>,
    /// Optional override for per-shard `straggler_cooldown_ns` compaction cooldown.
    pub straggler_cooldown_ns: Option<u64>,
}

impl MultiNodeConfig {
    /// Builds a [`MultiNodeConfig`] rooted at `data_dir` using `base_cfg`.
    #[must_use]
    pub fn new(num_shards: usize, initial_groups: u64, data_dir: PathBuf, base_cfg: Config) -> Self {
        let wal = WalConfig::new(data_dir.join("wal"));
        Self {
            num_shards: num_shards.max(1),
            initial_groups,
            bootstrap: false,
            data_dir,
            base_cfg,
            wal,
            snapshot_budget: SnapshotBudgetConfig::default(),
            total_window_budget: 1024,
            straggler_durable_bytes: None,
            straggler_cooldown_ns: None,
        }
    }
}

/// Handle to a running multi-shard [`MultiNodeConfig`] worker pool.
pub struct MultiNodeHandle {
    pub(super) shard_txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    pub(super) ctrl_mailboxes: Arc<Vec<CtrlMailbox>>,
    pub(super) wal: WalEngine,
    pub(super) io_offload: Arc<IoOffloader>,
    pub(super) group_ranges: Arc<Mutex<BTreeMap<GroupId, KeyRange>>>,
    pub(super) workers: Mutex<Vec<thread::JoinHandle<()>>>,
    pub(super) total_window_budget: u32,
}

impl std::fmt::Debug for MultiNodeHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiNodeHandle")
            .field("num_shards", &self.shard_txs.len())
            .field("wal", &self.wal)
            .finish_non_exhaustive()
    }
}

impl Drop for MultiNodeHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl MultiNodeHandle {
    /// Number of shard worker threads.
    #[must_use]
    pub fn num_shards(&self) -> usize {
        self.shard_txs.len()
    }

    /// Builds a [`ShardRouter`](super::ShardRouter) targeting this pool's inbound shard channels.
    #[must_use]
    pub fn router(&self) -> super::ShardRouter {
        super::ShardRouter::new(self.shard_txs.as_ref().clone())
    }

    /// Returns the shared [`WalEngine`].
    #[must_use]
    pub fn wal(&self) -> &WalEngine {
        &self.wal
    }

    /// Dispatches a client command directly to `group`'s owning shard worker using `reply`.
    pub fn dispatch_client(&self, group: GroupId, cmd: Cmd, reply: oneshot::Sender<Reply>) {
        let idx = shard_for_group(group, self.shard_txs.len());
        if let Some(tx) = self.shard_txs.get(idx)
            && let Err(tmpsc::error::TrySendError::Full(ShardEv::Client { reply, .. })) =
                tx.try_send(ShardEv::Client { group, cmd, reply })
        {
            let _ = reply.send(Reply::Text("ERR busy".to_owned()));
        }
    }

    /// Submits a client command directly to `group`'s owning shard worker.
    pub fn submit_client(&self, group: GroupId, cmd: Cmd) -> oneshot::Receiver<Reply> {
        let (reply, rx) = oneshot::channel();
        self.dispatch_client(group, cmd, reply);
        rx
    }

    /// Dynamically creates `spec` on its owning shard.
    pub fn create_group(&self, spec: GroupSpec) -> oneshot::Receiver<Result<(), MultiError>> {
        let (reply, rx) = oneshot::channel();
        let idx = shard_for_group(spec.id, self.ctrl_mailboxes.len());
        if let Some(ctrl) = self.ctrl_mailboxes.get(idx) {
            ctrl.push(ShardEv::CreateGroup { spec, initial_kv: None, reply });
        }
        rx
    }

    /// Initiates an online apply-site split of `parent` into `child` at `split_key`.
    pub fn split_group(
        &self,
        parent: GroupId,
        child: GroupId,
        split_key: Vec<u8>,
        members: Vec<NodeId>,
    ) -> oneshot::Receiver<Result<(), MultiError>> {
        let (reply, rx) = oneshot::channel();
        let idx = shard_for_group(parent, self.ctrl_mailboxes.len());
        if let Some(ctrl) = self.ctrl_mailboxes.get(idx) {
            ctrl.push(ShardEv::SplitGroup { parent, child, split_key, members, reply });
        }
        rx
    }

    /// Initiates a three-phase merge drain from `source` into `target`.
    pub fn merge_group(&self, source: GroupId, target: GroupId) -> oneshot::Receiver<Result<(), MultiError>> {
        let (reply, rx) = oneshot::channel();
        let idx = shard_for_group(source, self.ctrl_mailboxes.len());
        if let Some(ctrl) = self.ctrl_mailboxes.get(idx) {
            ctrl.push(ShardEv::MergeGroup { source, target, reply });
        }
        rx
    }

    /// Fans out a shared physical peer RTT sample (`rtt_ns`) to all shards.
    pub fn inject_peer_rtt(&self, peer: NodeId, rtt_ns: u64) {
        for tx in self.shard_txs.iter() {
            let _ = tx.try_send(ShardEv::PeerRtt { peer, rtt_ns });
        }
    }

    /// Triggers `rebalance_in_flight_slots` across all shards using `total_window_budget`.
    pub fn rebalance_windows(&self) {
        for ctrl in self.ctrl_mailboxes.iter() {
            ctrl.push(ShardEv::RebalanceWindows { total_budget: self.total_window_budget });
        }
    }

    /// Returns whether all shards last observed `MultiShard::is_idle() == true`.
    #[must_use]
    pub fn all_idle(&self) -> bool {
        self.ctrl_mailboxes.iter().all(CtrlMailbox::is_idle)
    }

    /// Returns total `(bell_wakeups, timeout_wakeups)` summed across all shards.
    #[must_use]
    pub fn wakeup_counts(&self) -> (u64, u64) {
        self.ctrl_mailboxes.iter().fold((0, 0), |(w, t), c| {
            let (cw, ct) = c.wakeup_counts();
            (w + cw, t + ct)
        })
    }

    /// Returns total completed snapshot installs summed across all shards.
    #[must_use]
    pub fn snapshots_installed(&self) -> u64 {
        self.ctrl_mailboxes.iter().map(CtrlMailbox::snapshots_installed).sum()
    }

    /// Gracefully stops all shard workers and shuts down the shared [`WalEngine`].
    pub fn shutdown(&self) {
        for ctrl in self.ctrl_mailboxes.iter() {
            ctrl.trigger_shutdown();
        }
        let handles: Vec<_> = self.workers.lock().expect("workers lock poisoned").drain(..).collect();
        for h in handles {
            let _ = h.join();
        }
        self.io_offload.shutdown();
        self.wal.shutdown();
    }

    /// Routes `key` across active groups by split range or deterministic HRW (Rendezvous) hash (K13).
    pub fn route_key(&self, key: &[u8]) -> Result<GroupId, &'static str> {
        let ranges = self.group_ranges.lock().expect("group ranges lock poisoned");
        if ranges.is_empty() {
            return Err("no active groups");
        }
        if ranges.len() == 1 {
            return Ok(*ranges.keys().next().expect("non-empty"));
        }
        let has_split_bounds = ranges.values().any(|r| !r.start.is_empty() || r.end.is_some());
        if !has_split_bounds {
            return ranges
                .keys()
                .copied()
                .max_by_key(|&gid| (hrw_hash(gid, key), gid))
                .ok_or("no active groups");
        }
        let mut matched = ranges.iter().filter_map(|(&gid, r)| r.contains(key).then_some(gid));
        match (matched.next(), matched.next()) {
            (Some(gid), None) => Ok(gid),
            (None, _) => Err("no group covers key"),
            (Some(_), Some(_)) => Err("ambiguous key route across overlapping groups; use @<gid>"),
        }
    }

    pub(super) fn group_contains_range(&self, group: GroupId, key: &[u8], end: &[u8]) -> bool {
        let ranges = self.group_ranges.lock().expect("group ranges lock poisoned");
        let has_split_bounds = ranges.values().any(|r| !r.start.is_empty() || r.end.is_some());
        if !has_split_bounds {
            return true;
        }
        ranges.get(&group).is_some_and(|r| r.contains_delete_range(key, end))
    }

    /// Returns all currently active group ids on this node.
    #[must_use]
    pub fn active_groups(&self) -> Vec<GroupId> {
        self.group_ranges.lock().expect("group ranges lock poisoned").keys().copied().collect()
    }
}

fn hrw_hash(gid: GroupId, key: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    for b in gid.0.to_le_bytes().iter().chain(key) {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// Derives per-group replica [`Config`] with distinct seed and balanced `leader_order`.
#[must_use]
pub fn group_config_for(base: &Config, group: GroupId) -> Config {
    let mut seed = base.seed;
    let id_le = group.0.to_le_bytes();
    for (i, b) in seed.iter_mut().enumerate() {
        *b ^= id_le[i % 8];
    }
    let mut cfg = Config::new(group.to_cluster_id(), base.id, base.members.clone(), seed);
    cfg.leader_order = if base.leader_order.is_empty() {
        balanced_leader_order(group, &base.members)
    } else {
        base.leader_order.clone()
    };
    cfg.retransmit_interval = base.retransmit_interval;
    cfg.hedge_min = base.hedge_min;
    cfg.hedge_max = base.hedge_max;
    cfg.max_in_flight_slots = base.max_in_flight_slots;
    cfg.tune_in_flight_slots = base.tune_in_flight_slots;
    cfg.inline_batch_bytes = base.inline_batch_bytes;
    cfg.max_batch_bytes = base.max_batch_bytes;
    cfg.max_outstanding_proposals = base.max_outstanding_proposals;
    cfg.content_cache_bytes = base.content_cache_bytes;
    cfg.placement = base.placement.map(|mut p| {
        p.rtt_source = quepaxa::RttSource::Injected;
        p
    });
    cfg.follow_interval = base.follow_interval;
    cfg
}
