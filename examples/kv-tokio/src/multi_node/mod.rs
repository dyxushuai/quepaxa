//! Multi-core exclusive `MultiShard` worker pool, global snapshot budget coordinator,
//! shared node-level physical RTT prober, and multi-group CLI runner.

pub mod cli;
pub mod inbox;
pub mod lifecycle;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
pub mod worker;

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;

use bytes::Bytes;
use quepaxa::{Config, NodeId, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId, SnapshotBudget,
    SnapshotBudgetConfig, SnapshotPermit, SnapshotPermitId, SnapshotRequest, balanced_leader_order,
    shard_for_group,
};
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::client::{Cmd, Reply};
use crate::kv::{Entry, Kv};
use crate::multi_apply::MultiApplier;
use crate::peer_io::router::ShardRouter;
use crate::peer_io::{PeerFrame, Peers};
use crate::sync::{Arc, Mutex, thread};
use crate::wal::{WalConfig, WalEngine};
pub use cli::run_cli;
use inbox::{CtrlMailbox, WalMailbox};
use lifecycle::{RestoredGroupState, load_group_state};
use worker::ShardWorker;

const SHARD_CHANNEL_CAP: usize = 65_536;

/// Event delivered to one exclusive [`ShardWorker`].
#[derive(Debug)]
pub enum ShardEv {
    /// Inbound decoded peer frame routed directly by `cluster_id`.
    Peer { from: u32, frame: PeerFrame },
    /// Client write, read, stats, or membership command targeting `group`.
    Client { group: GroupId, cmd: Cmd, reply: oneshot::Sender<Reply> },
    /// Dynamically creates `spec` on its owning shard.
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
    CreateGroup {
        spec: GroupSpec,
        initial_kv: Option<(u64, Kv)>,
        reply: oneshot::Sender<Result<(), MultiError>>,
    },
    /// Installs a child group split onto another shard.
    CreateSplitChild { spec: GroupSpec, kv: Kv, reply: Option<oneshot::Sender<Result<(), MultiError>>> },
    /// Initiates an apply-site split on `parent`.
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
    SplitGroup {
        parent: GroupId,
        child: GroupId,
        split_key: Vec<u8>,
        members: Vec<NodeId>,
        reply: oneshot::Sender<Result<(), MultiError>>,
    },
    /// Initiates a three-phase merge drain from `source` into `target`.
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
    MergeGroup { source: GroupId, target: GroupId, reply: oneshot::Sender<Result<(), MultiError>> },
    /// Transfers exported KV entries onto `target`'s owning shard during merge.
    InstallMergedKv { target: GroupId, entries: Vec<(Vec<u8>, Entry)>, ack_shard: ShardId, source: GroupId },
    /// Completes source group removal after `InstallMergedKv` succeeds.
    CompleteMergeRemove { source: GroupId },
    /// Wakes the shard to drain its lossless [`WalMailbox`].
    WalReady,
    /// Shared node-level physical RTT measurement injected into all live replicas on this shard.
    PeerRtt { peer: NodeId, rtt_ns: u64 },
    /// Triggers shard-level `in_flight_slots` budget rebalancing.
    RebalanceWindows { total_budget: u32 },
    /// Wakes a waiting snapshot sender after [`SnapshotCoordinator`] grants `permit`.
    SnapshotPermitReady { permit: SnapshotPermit },
    /// Graceful worker shutdown signal.
    #[allow(dead_code, reason = "used by multi-group test harnesses")]
    Shutdown,
}

/// Shared global [`SnapshotBudget`] coordinating concurrent neighbor snapshot transfers across shards.
#[derive(Debug)]
pub struct SnapshotCoordinator {
    budget: Mutex<SnapshotBudget>,
}

impl SnapshotCoordinator {
    /// Creates a [`SnapshotCoordinator`] governed by `cfg`.
    #[must_use]
    pub fn new(cfg: SnapshotBudgetConfig) -> Self {
        Self { budget: Mutex::new(SnapshotBudget::new(cfg)) }
    }

    /// Attempts to acquire a [`SnapshotPermit`] immediately or queues the request in FIFO order.
    pub fn request(&self, req: SnapshotRequest) -> Option<SnapshotPermit> {
        self.budget.lock().expect("snapshot budget lock poisoned").request(req)
    }

    /// Releases `id` and notifies all newly admitted FIFO waiters on their owning shard channels.
    ///
    /// If a destination shard channel is full, closed, or out-of-range, the undelivered permit is
    /// immediately released back into the budget so no waiter slot is ever leaked.
    pub fn release_and_notify(&self, id: SnapshotPermitId, shard_txs: &[tmpsc::Sender<ShardEv>]) {
        let num_shards = shard_txs.len();
        let mut to_release = vec![id];
        while let Some(next_id) = to_release.pop() {
            let woken = self.budget.lock().expect("snapshot budget lock poisoned").release(next_id);
            for permit in woken {
                let idx = shard_for_group(permit.group, num_shards);
                let Some(tx) = shard_txs.get(idx) else {
                    to_release.push(permit.id);
                    continue;
                };
                if let Err(err) = tx.try_send(ShardEv::SnapshotPermitReady { permit }) {
                    let recovered = match err {
                        tmpsc::error::TrySendError::Full(ShardEv::SnapshotPermitReady { permit })
                        | tmpsc::error::TrySendError::Closed(ShardEv::SnapshotPermitReady { permit }) => {
                            permit
                        }
                        _ => continue,
                    };
                    to_release.push(recovered.id);
                }
            }
        }
    }

    /// Returns `(active_count, inflight_bytes, queued_len)`.
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
    #[must_use]
    pub fn stats(&self) -> (usize, u64, usize) {
        let g = self.budget.lock().expect("snapshot budget lock poisoned");
        (g.active_count(), g.inflight_bytes(), g.queued_len())
    }
}

/// Configuration for starting a multi-shard node (`S` exclusive `MultiShard` worker threads).
#[derive(Debug, Clone)]
pub struct MultiNodeConfig {
    /// Number of exclusive shard worker threads (`>= 1`).
    pub num_shards: usize,
    /// Number of initial consensus groups (`GroupId(1..=N)`) created on a fresh data directory.
    pub initial_groups: u64,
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
    shard_txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    ctrl_mailboxes: Arc<Vec<CtrlMailbox>>,
    wal: WalEngine,
    snap_coord: Arc<SnapshotCoordinator>,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
    total_window_budget: u32,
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

    /// Builds a [`ShardRouter`] targeting this pool's inbound shard channels.
    #[must_use]
    pub fn router(&self) -> ShardRouter {
        ShardRouter::new(self.shard_txs.as_ref().clone())
    }

    /// Returns the shared [`WalEngine`].
    #[must_use]
    pub fn wal(&self) -> &WalEngine {
        &self.wal
    }

    /// Returns the shared [`SnapshotCoordinator`].
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
    #[must_use]
    pub fn snapshot_coordinator(&self) -> &Arc<SnapshotCoordinator> {
        &self.snap_coord
    }

    /// Submits a client command directly to `group`'s owning shard worker.
    pub fn submit_client(&self, group: GroupId, cmd: Cmd) -> oneshot::Receiver<Reply> {
        let (reply, rx) = oneshot::channel();
        let idx = shard_for_group(group, self.shard_txs.len());
        if let Some(tx) = self.shard_txs.get(idx) {
            let _ = tx.try_send(ShardEv::Client { group, cmd, reply });
        }
        rx
    }

    /// Dynamically creates `spec` on its owning shard.
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
    pub fn create_group(&self, spec: GroupSpec) -> oneshot::Receiver<Result<(), MultiError>> {
        let (reply, rx) = oneshot::channel();
        let idx = shard_for_group(spec.id, self.ctrl_mailboxes.len());
        if let Some(ctrl) = self.ctrl_mailboxes.get(idx) {
            ctrl.push(ShardEv::CreateGroup { spec, initial_kv: None, reply });
        }
        rx
    }

    /// Initiates an online apply-site split of `parent` into `child` at `split_key`.
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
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
    #[allow(dead_code, reason = "exercised by M3.3 multi-group tests")]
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
        self.wal.shutdown();
    }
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
    cfg.placement = base.placement;
    cfg.placement_sustain = base.placement_sustain;
    cfg.placement_hold = base.placement_hold;
    cfg.follow_interval = base.follow_interval;
    cfg.probe_peer_rtt = false;
    cfg
}

/// Opens WAL + recovers existing groups (or initializes `initial_groups`) and spawns `S`
/// exclusive [`ShardWorker`] threads.
///
/// # Errors
///
/// Returns [`io::Error`] if WAL open/recovery or group initialization fails.
pub fn start_multi_node(cfg: MultiNodeConfig, peers: Arc<Peers>) -> io::Result<MultiNodeHandle> {
    let num_shards = cfg.num_shards.max(1);
    let mut txs = Vec::with_capacity(num_shards);
    let mut rxs = Vec::with_capacity(num_shards);
    let mut wal_mailboxes = Vec::with_capacity(num_shards);
    let mut ctrls = Vec::with_capacity(num_shards);
    for _ in 0..num_shards {
        let (tx, rx) = tmpsc::channel(SHARD_CHANNEL_CAP);
        txs.push(tx);
        rxs.push(rx);
        wal_mailboxes.push(WalMailbox::default());
        ctrls.push(CtrlMailbox::default());
    }
    let shard_txs = Arc::new(txs);
    let ctrl_mailboxes = Arc::new(ctrls);
    let cb_txs = shard_txs.clone();
    let cb_mailboxes = wal_mailboxes.clone();

    let (wal, recovery) = WalEngine::open(cfg.wal.clone(), move |shard_id, batch_id, ok| {
        let idx = shard_id.0 as usize;
        if let Some(mb) = cb_mailboxes.get(idx) {
            mb.push(batch_id, ok);
        }
        if let Some(tx) = cb_txs.get(idx) {
            let _ = tx.try_send(ShardEv::WalReady);
        }
    })?;

    let mut shards: Vec<MultiShard> = (0..num_shards)
        .map(|i| {
            let mut scfg = MultiShardConfig::new(ShardId(i as u32), num_shards);
            if let Some(b) = cfg.straggler_durable_bytes {
                scfg.straggler_durable_bytes = b;
            }
            if let Some(ns) = cfg.straggler_cooldown_ns {
                scfg.straggler_cooldown_ns = ns;
            }
            MultiShard::new(scfg)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("{e:?}")))?;
    let mut appliers: Vec<MultiApplier> = (0..num_shards).map(|_| MultiApplier::new()).collect();
    let mut own_snaps: Vec<BTreeMap<GroupId, (u64, Bytes)>> =
        (0..num_shards).map(|_| BTreeMap::new()).collect();

    for &tomb in &recovery.tombstones {
        let idx = shard_for_group(tomb, num_shards);
        shards[idx].tombstone_group(tomb);
    }

    if recovery.groups.is_empty() {
        for raw_id in 1..=cfg.initial_groups {
            let gid = GroupId(raw_id);
            if recovery.tombstones.contains(&gid) {
                continue;
            }
            let idx = shard_for_group(gid, num_shards);
            let gcfg = group_config_for(&cfg.base_cfg, gid);
            let me = gcfg.id;
            shards[idx]
                .create_group(Timestamp(0), GroupSpec::new(gid, gcfg))
                .map_err(|e| io::Error::other(format!("create_group {gid:?}: {e:?}")))?;
            appliers[idx].register_group(gid, me, None);
        }
    } else {
        for (gid, records) in recovery.groups {
            if recovery.tombstones.contains(&gid) {
                continue;
            }
            let idx = shard_for_group(gid, num_shards);
            let gcfg = group_config_for(&cfg.base_cfg, gid);
            let me = gcfg.id;
            let state = load_group_state(&cfg.data_dir, gid)?;
            shards[idx]
                .recover_group(Timestamp(0), GroupSpec::new(gid, gcfg), records)
                .map_err(|e| io::Error::other(format!("recover_group {gid:?}: {e:?}")))?;
            match state {
                Some(RestoredGroupState::Snapshot { through, core, kv, bytes }) => {
                    let _ = shards[idx]
                        .install_snapshot(Timestamp(0), gid, Slot(through), core)
                        .map_err(|e| io::Error::other(format!("install_snapshot {gid:?}: {e:?}")))?;
                    appliers[idx].register_group(gid, me, Some((through, kv)));
                    own_snaps[idx].insert(gid, (through, bytes));
                }
                Some(RestoredGroupState::FreshSeed { kv }) => {
                    appliers[idx].register_fresh_group(gid, me, kv);
                }
                None => appliers[idx].register_group(gid, me, None),
            }
            appliers[idx].seal_recovered_incarnations(gid);
        }
    }

    let snap_coord = Arc::new(SnapshotCoordinator::new(cfg.snapshot_budget));
    let mut handles = Vec::with_capacity(num_shards);
    for (idx, (((shard, applier), snaps), rx)) in
        shards.into_iter().zip(appliers).zip(own_snaps).zip(rxs).enumerate()
    {
        let ctrl = ctrl_mailboxes[idx].clone();
        let mut worker = ShardWorker::new(
            ShardId(idx as u32),
            num_shards,
            shard,
            applier,
            wal.clone(),
            wal_mailboxes[idx].clone(),
            peers.clone(),
            snap_coord.clone(),
            shard_txs.clone(),
            cfg.data_dir.clone(),
            cfg.base_cfg.clone(),
        );
        worker.set_ctrl_mailboxes(ctrl_mailboxes.clone());
        worker.seed_own_snapshots(snaps);
        handles.push(thread::spawn(move || worker.run_with_ctrl(rx, ctrl)));
    }

    Ok(MultiNodeHandle {
        shard_txs,
        ctrl_mailboxes,
        wal,
        snap_coord,
        workers: Mutex::new(handles),
        total_window_budget: cfg.total_window_budget,
    })
}
