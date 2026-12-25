//! Multi-core exclusive `MultiShard` worker pool, global snapshot budget coordinator,
//! shared node-level physical RTT prober, and multi-group CLI runner.

#[cfg(all(test, not(feature = "shuttle")))]
mod audit_tests;
pub mod cli;
pub mod handle;
pub mod inbox;
#[cfg(all(test, not(feature = "shuttle")))]
mod invariant_tests;
pub mod io_offload;
pub mod lifecycle;
#[cfg(all(test, not(feature = "shuttle")))]
mod lifecycle_tests;
mod merge;
mod merge_abort;
#[cfg(all(test, not(feature = "shuttle")))]
mod p0_audit_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod p1_merge_tests;
mod peer_handlers;
#[cfg(all(test, not(feature = "shuttle")))]
mod prop_tests;
mod recovery;
pub mod router;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
pub mod snapshot_coord;
#[cfg(all(test, not(feature = "shuttle")))]
mod wave4_regression_tests;
pub mod worker;

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use bytes::Bytes;
use quepaxa::{NodeId, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId, SnapshotPermit,
    balanced_leader_order, shard_for_group,
};
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::client::{Cmd, Reply};
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, KeyRange, MultiApplier};
use crate::peer_io::{PeerFrame, Peers};
use crate::sync::{Arc, Mutex, thread};
use crate::wal::WalEngine;
pub use cli::run_cli;
pub use handle::{MultiNodeConfig, MultiNodeHandle, group_config_for};
use inbox::{CtrlMailbox, WalMailbox};
use io_offload::{IoOffloader, remove_group_files, save_catchup_seed};
use recovery::{
    GenesisTracker, RestoredGroupState, complete_genesis_manifest, has_any_group_state, has_group_files,
    load_genesis_manifest, load_group_state, load_orphan_split_seeds, save_genesis_manifest,
};
pub use router::ShardRouter;
pub use snapshot_coord::SnapshotCoordinator;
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
    CreateGroup { spec: GroupSpec, reply: oneshot::Sender<Result<(), MultiError>> },
    /// Completes split child creation once its seed/meta have been durably written off-thread.
    SplitSeedSaved {
        now: Timestamp,
        spec: Box<GroupSpec>,
        kv: Kv,
        meta: GroupMeta,
        marker: Option<quepaxa_multi::SplitMarker>,
        parent_group: GroupId,
        fence_parent_on_err: bool,
        ok: bool,
        reply: Option<oneshot::Sender<Result<(), MultiError>>>,
    },
    /// Clears `(parent, child)` from `parent`'s shard `in_flight_child_splits` after cross-shard split completion.
    ChildSplitSeedSaved { parent: GroupId, child: GroupId },
    /// Ensures a split child observed via a peer snapshot exists on its owning shard.
    EnsureSplitChild { parent: GroupId, child: GroupId, range: KeyRange, members: Vec<NodeId>, seed_kv: Kv },
    /// Initiates a replicated split on `parent`.
    SplitGroup {
        parent: GroupId,
        child: GroupId,
        split_key: Vec<u8>,
        members: Vec<NodeId>,
        reply: oneshot::Sender<Result<(), MultiError>>,
    },
    /// Initiates a three-phase merge drain from `source` into `target`.
    MergeGroup { source: GroupId, target: GroupId, reply: oneshot::Sender<Result<(), MultiError>> },
    /// Proposes replicated `Request::AbsorbChunk` onto `target`'s log during merge.
    ProposeAbsorb {
        target: GroupId,
        source: GroupId,
        attempt: u64,
        source_start: Vec<u8>,
        source_end: Option<Vec<u8>>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        ack_shard: ShardId,
    },
    /// Proposes replicated `Request::MergeAbort` onto `target`'s log before unfreezing `source`.
    ProposeMergeAbort { target: GroupId, source: GroupId, attempt: u64, err: MultiError, ack_shard: ShardId },
    /// Reports whether `Request::MergeAbort` fenced `(source, attempt)` on `target` or if `source` was absorbed.
    MergeAbortDecided {
        source: GroupId,
        target: GroupId,
        attempt: u64,
        err: MultiError,
        aborted: bool,
        absorbed: bool,
    },
    /// Retires and tombstones `source` on every replica once `Request::Absorb` commits on `target`.
    RetireAbsorbedSource { source: GroupId },
    /// Completes source group removal after `Request::Absorb` commits on `target`.
    CompleteMergeRemove { source: GroupId },
    /// Aborts merge on `source` if `Request::AbsorbChunk` failed/dropped on `target`.
    AbortMerge { source: GroupId, err: MultiError },
    /// Fences `group` on its owning shard (e.g. after cross-shard split seed save failure).
    FenceGroup { group: GroupId },
    /// Wakes the shard to drain its lossless [`WalMailbox`].
    WalReady,
    /// Shared node-level physical RTT measurement injected into all live replicas on this shard.
    PeerRtt { peer: NodeId, rtt_ns: u64 },
    /// Triggers shard-level `in_flight_slots` budget rebalancing.
    RebalanceWindows { total_budget: u32 },
    /// Wakes a waiting snapshot sender after [`SnapshotCoordinator`] grants `permit`.
    SnapshotPermitReady { permit: SnapshotPermit },
    /// Background disk save finished for local compaction snapshot.
    SnapshotSaved { group: GroupId, through: Slot, core: Bytes, bytes: Bytes, saved: Result<bool, String> },
    /// Background disk save finished for received peer snapshot.
    PeerSnapshotSaved {
        group: GroupId,
        through: Slot,
        core: Bytes,
        kv: Kv,
        meta: GroupMeta,
        bytes: Bytes,
        saved: Result<bool, String>,
    },
    /// Graceful worker shutdown signal.
    #[cfg(test)]
    Shutdown,
}

/// Opens WAL + recovers existing groups (or initializes `initial_groups`) and spawns `S`
/// exclusive [`ShardWorker`] threads.
///
/// # Errors
///
/// Returns [`io::Error`] if WAL open/recovery or group initialization fails.
pub fn start_multi_node(cfg: MultiNodeConfig, peers: Arc<Peers>) -> io::Result<MultiNodeHandle> {
    let pre_rec = crate::wal::format::recover_dir(&cfg.wal.dir)?;
    let has_disk_state = has_any_group_state(&cfg.data_dir);
    let has_durable = !pre_rec.groups.is_empty()
        || !pre_rec.tombstones.is_empty()
        || pre_rec.recovered_batches > 0
        || has_disk_state;
    if cfg.bootstrap && has_durable {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing --bootstrap on non-empty WAL/data directory",
        ));
    }
    if !cfg.bootstrap && !has_durable {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "empty WAL/data directory; pass --bootstrap to initialize a new cluster",
        ));
    }
    let manifest_initial_groups = if cfg.bootstrap {
        save_genesis_manifest(&cfg.data_dir, cfg.initial_groups)?;
        Some(cfg.initial_groups)
    } else {
        load_genesis_manifest(&cfg.data_dir)?
    };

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
    let cb_ctrls = ctrl_mailboxes.clone();
    let cb_mailboxes = wal_mailboxes.clone();

    let (wal, recovery) =
        WalEngine::open_recovered(cfg.wal.clone(), pre_rec, move |shard_id, batch_id, ok| {
            let idx = shard_id.0 as usize;
            if let Some(mb) = cb_mailboxes.get(idx) {
                mb.push(batch_id, ok);
            }
            if let Some(ctrl) = cb_ctrls.get(idx) {
                ctrl.push(ShardEv::WalReady);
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

    let mut known_groups: BTreeSet<GroupId> = recovery.tombstones.clone();
    let mut recovered_wal_groups = BTreeSet::new();
    if recovery.groups.is_empty() && recovery.tombstones.is_empty() && !has_disk_state {
        for raw_id in 1..=cfg.initial_groups {
            create_initial_group(
                &cfg,
                GroupId(raw_id),
                num_shards,
                &mut shards,
                &mut appliers,
                &mut known_groups,
            )?;
        }
    } else {
        for (gid, records) in recovery.groups {
            if recovery.tombstones.contains(&gid) {
                continue;
            }
            recovered_wal_groups.insert(gid);
            known_groups.insert(gid);
            let idx = shard_for_group(gid, num_shards);
            let state = load_group_state(&cfg.data_dir, gid)?;
            let custom_members = state.as_ref().map(|s| s.meta().members.clone()).unwrap_or_default();
            let gcfg = group_config_with_members(&cfg.base_cfg, gid, custom_members);
            let me = gcfg.id;
            shards[idx]
                .recover_group(Timestamp(0), GroupSpec::new(gid, gcfg), records)
                .map_err(|e| io::Error::other(format!("recover_group {gid:?}: {e:?}")))?;
            match state {
                Some(RestoredGroupState::Snapshot { through, core, kv, meta, bytes }) => {
                    let _ = shards[idx]
                        .install_snapshot(Timestamp(0), gid, Slot(through), core)
                        .map_err(|e| io::Error::other(format!("install_snapshot {gid:?}: {e:?}")))?;
                    appliers[idx].register_group_with_meta(gid, me, Some((through, kv)), meta);
                    own_snaps[idx].insert(gid, (through, bytes));
                }
                Some(RestoredGroupState::FreshSeed { kv, meta }) => {
                    appliers[idx].register_fresh_group_with_meta(gid, me, kv, meta);
                }
                None => appliers[idx].register_group_with_meta(gid, me, None, GroupMeta::default()),
            }
            let live_incarnation = shards[idx].group_incarnation(gid).unwrap_or(2);
            appliers[idx].seal_recovered_incarnations(gid, live_incarnation);
        }
        let orphan_seeds =
            load_orphan_split_seeds(&cfg.data_dir, &recovered_wal_groups, &recovery.tombstones)?;
        if recovered_wal_groups.is_empty()
            && recovery.tombstones.is_empty()
            && has_disk_state
            && (manifest_initial_groups.is_none()
                || has_group_files(&cfg.data_dir)
                || !orphan_seeds.is_empty())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "data dir has persisted group state but WAL is empty",
            ));
        }
        for seed in orphan_seeds {
            let gid = seed.group;
            known_groups.insert(gid);
            let idx = shard_for_group(gid, num_shards);
            let gcfg = group_config_with_members(&cfg.base_cfg, gid, seed.meta.members.clone());
            let me = gcfg.id;
            shards[idx]
                .create_group(Timestamp(0), GroupSpec::new(gid, gcfg))
                .map_err(|e| io::Error::other(format!("recover_split_seed {gid:?}: {e:?}")))?;
            appliers[idx].register_fresh_group_with_meta(gid, me, seed.kv, seed.meta);
            let live_incarnation = shards[idx].group_incarnation(gid).unwrap_or(2);
            appliers[idx].seal_recovered_incarnations(gid, live_incarnation);
        }
        if let Some(initial_groups) = manifest_initial_groups {
            for raw_id in 1..=initial_groups {
                let gid = GroupId(raw_id);
                if !known_groups.contains(&gid) {
                    create_initial_group(
                        &cfg,
                        gid,
                        num_shards,
                        &mut shards,
                        &mut appliers,
                        &mut known_groups,
                    )?;
                }
            }
        }
        reconcile_recovered_lifecycles(
            &cfg,
            &wal,
            num_shards,
            &mut shards,
            &mut appliers,
            &mut own_snaps,
            &mut known_groups,
        )?;
    }

    let genesis_tracker = if let Some(initial_groups) = manifest_initial_groups {
        let pending_genesis: BTreeSet<GroupId> = (1..=initial_groups)
            .map(GroupId)
            .filter(|g| !recovered_wal_groups.contains(g) && !recovery.tombstones.contains(g))
            .collect();
        if pending_genesis.is_empty() {
            complete_genesis_manifest(&cfg.data_dir, initial_groups)?;
            None
        } else {
            Some(Arc::new(GenesisTracker::new(initial_groups, pending_genesis)))
        }
    } else {
        None
    };

    let mut initial_ranges = BTreeMap::new();
    let mut initial_frozen = BTreeSet::new();
    for a in &appliers {
        for (gid, range) in a.group_ranges() {
            initial_ranges.insert(gid, range);
        }
        for gid in a.frozen_groups() {
            initial_frozen.insert(gid);
        }
    }
    let group_ranges = Arc::new(Mutex::new(initial_ranges));
    let frozen_groups = Arc::new(Mutex::new(initial_frozen));
    let shared_known_groups = Arc::new(Mutex::new(known_groups));
    let io_offload =
        Arc::new(IoOffloader::new(cfg.data_dir.clone(), ctrl_mailboxes.clone(), shard_txs.clone()));
    for snaps in &own_snaps {
        for (&gid, &(through, _)) in snaps {
            io_offload.seed_snapshot(gid, through);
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
        worker.set_io_offload(io_offload.clone());
        worker.set_group_ranges(group_ranges.clone());
        worker.set_frozen_groups(frozen_groups.clone());
        worker.seed_own_snapshots(snaps);
        worker.set_known_groups(shared_known_groups.clone());
        if let Some(gt) = &genesis_tracker {
            worker.set_genesis_tracker(gt.clone());
        }
        handles.push(thread::spawn(move || worker.run_with_ctrl(rx, ctrl)));
    }

    Ok(MultiNodeHandle {
        shard_txs,
        ctrl_mailboxes,
        wal,
        io_offload,
        group_ranges,
        workers: Mutex::new(handles),
        total_window_budget: cfg.total_window_budget,
    })
}

fn create_initial_group(
    cfg: &MultiNodeConfig,
    gid: GroupId,
    num_shards: usize,
    shards: &mut [MultiShard],
    appliers: &mut [MultiApplier],
    known_groups: &mut BTreeSet<GroupId>,
) -> io::Result<()> {
    let idx = shard_for_group(gid, num_shards);
    let gcfg = group_config_for(&cfg.base_cfg, gid);
    let me = gcfg.id;
    shards[idx]
        .create_group(Timestamp(0), GroupSpec::new(gid, gcfg))
        .map_err(|e| io::Error::other(format!("create_group {gid:?}: {e:?}")))?;
    appliers[idx].register_group(gid, me, None);
    known_groups.insert(gid);
    Ok(())
}

fn reconcile_recovered_lifecycles(
    cfg: &MultiNodeConfig,
    wal: &WalEngine,
    num_shards: usize,
    shards: &mut [MultiShard],
    appliers: &mut [MultiApplier],
    own_snaps: &mut [BTreeMap<GroupId, (u64, Bytes)>],
    known_groups: &mut BTreeSet<GroupId>,
) -> io::Result<()> {
    let metas: Vec<GroupMeta> =
        appliers.iter().flat_map(|a| a.group_metas().into_iter().map(|(_, m)| m)).collect();
    for meta in &metas {
        for &src_raw in meta.absorbed_sources.keys() {
            let src = GroupId(src_raw);
            let idx = shard_for_group(src, num_shards);
            if shards[idx].contains_group(src) || appliers[idx].contains_group(src) {
                let _ = shards[idx].remove_group(src);
                appliers[idx].remove_group(src);
                own_snaps[idx].remove(&src);
            } else {
                shards[idx].tombstone_group(src);
            }
            wal.mark_group_removed(src)?;
            remove_group_files(&cfg.data_dir, src);
            known_groups.insert(src);
        }
    }
    for meta in &metas {
        for (&child_raw, cs) in &meta.completed_splits {
            let child = GroupId(child_raw);
            if known_groups.contains(&child) {
                continue;
            }
            if !cs.members.is_empty() && !cs.members.contains(&cfg.base_cfg.id) {
                continue;
            }
            known_groups.insert(child);
            let idx = shard_for_group(child, num_shards);
            let effective_members =
                if cs.members.is_empty() { cfg.base_cfg.members.clone() } else { cs.members.clone() };
            let gcfg = group_config_with_members(&cfg.base_cfg, child, effective_members.clone());
            let me = gcfg.id;
            let child_meta =
                GroupMeta { range: cs.range.clone(), members: effective_members, ..Default::default() };
            save_catchup_seed(&cfg.data_dir, child, &cs.seed_kv, &child_meta)?;
            shards[idx]
                .create_group(Timestamp(0), GroupSpec::new(child, gcfg))
                .map_err(|e| io::Error::other(format!("reconcile_split_child {child:?}: {e:?}")))?;
            appliers[idx].register_fresh_group_with_meta(child, me, cs.seed_kv.clone(), child_meta);
        }
    }
    Ok(())
}

fn group_config_with_members(base: &quepaxa::Config, gid: GroupId, members: Vec<NodeId>) -> quepaxa::Config {
    let mut gcfg = group_config_for(base, gid);
    if !members.is_empty() {
        gcfg.leader_order = balanced_leader_order(gid, &members);
        gcfg.members = members;
    }
    gcfg
}
