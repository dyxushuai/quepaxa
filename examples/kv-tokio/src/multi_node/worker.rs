//! Exclusive per-shard worker loop owning one [`MultiShard`] and one [`MultiApplier`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use bytes::Bytes;
use quepaxa::{Config, ProposalId, Timestamp};
use quepaxa_multi::{BatchPersistId, GroupId, MultiAction, MultiError, MultiShard, ShardId};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::ShardEv;
use super::inbox::{CtrlMailbox, RecvStatus, SHARD_BATCH_CAP, ShardInbox, WalMailbox};
use super::io_offload::{IoJob, IoOffloader};
use super::lifecycle::PendingSplit;
use super::merge::PendingAbsorbStream;
use super::merge_abort::PendingTargetAbort;
use super::snapshot_coord::SnapshotCoordinator;
use crate::client::{Failure, Reply};
use crate::multi_apply::{KeyRange, MultiApplier};
use crate::ops::RangeReq;
use crate::peer_io::router::send_outbound_batch;
use crate::peer_io::{PeerFrame, Peers, SnapshotReassembler};
use crate::sync::{Arc, Mutex};
use crate::wal::WalEngine;

const SNAPSHOT_COOLDOWN: Duration = Duration::from_secs(2);

type PendingMergeFreezes = BTreeMap<GroupId, (ProposalId, GroupId, oneshot::Sender<Result<(), MultiError>>)>;
type PendingMergeUnfreezes =
    BTreeMap<GroupId, (ProposalId, MultiError, Option<oneshot::Sender<Result<(), MultiError>>>)>;
type PendingMergeAborts = BTreeMap<GroupId, (u64, Option<oneshot::Sender<Result<(), MultiError>>>)>;

/// Exclusive single-threaded worker driving one [`MultiShard`] partition.
pub struct ShardWorker {
    pub(super) shard_id: ShardId,
    pub(super) num_shards: usize,
    pub(super) shard: MultiShard,
    pub(super) applier: MultiApplier,
    pub(super) wal: WalEngine,
    pub(super) wal_mailbox: WalMailbox,
    pub(super) ctrl_mailboxes: Arc<Vec<CtrlMailbox>>,
    pub(super) io_offload: Arc<IoOffloader>,
    pub(super) group_ranges: Option<Arc<Mutex<BTreeMap<GroupId, KeyRange>>>>,
    pub(super) frozen_groups: Option<Arc<Mutex<BTreeSet<GroupId>>>>,
    pub(super) peers: Arc<Peers>,
    pub(super) snap_coord: Arc<SnapshotCoordinator>,
    pub(super) shard_txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    pub(super) base_cfg: Config,
    pub(super) start: Instant,
    pub(super) own_snapshots: BTreeMap<GroupId, (u64, Bytes)>,
    pub(super) snap_fetches: BTreeMap<GroupId, (u32, Instant)>,
    pub(super) incoming_snap_chunks: BTreeMap<GroupId, SnapshotReassembler>,
    pub(super) pending_reads: BTreeMap<(GroupId, ProposalId), (RangeReq, oneshot::Sender<Reply>)>,
    pub(super) pending_splits: BTreeMap<GroupId, PendingSplit>,
    pub(super) pending_merge_freezes: PendingMergeFreezes,
    pub(super) pending_merge_aborts: PendingMergeAborts,
    pub(super) pending_merge_unfreezes: PendingMergeUnfreezes,
    pub(super) pending_merges: BTreeMap<GroupId, oneshot::Sender<Result<(), MultiError>>>,
    pub(super) pending_absorbs: BTreeMap<(GroupId, ProposalId), PendingAbsorbStream>,
    pub(super) pending_target_aborts: BTreeMap<(GroupId, ProposalId), PendingTargetAbort>,
    pub(super) known_groups: Arc<Mutex<BTreeSet<GroupId>>>,
    pub(super) in_flight_child_splits: BTreeSet<(GroupId, GroupId)>,
    pub(super) compact_in_flight: BTreeSet<GroupId>,
    pub(super) snap_save_in_flight: BTreeSet<GroupId>,
    actions: Vec<MultiAction>,
    drain_buf: Vec<MultiAction>,
    wal_reports: Vec<(BatchPersistId, bool)>,
}

impl ShardWorker {
    /// Constructs a [`ShardWorker`] with pre-recovered [`MultiShard`] and [`MultiApplier`].
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit dependency injection for exclusive shard ownership"
    )]
    pub fn new(
        shard_id: ShardId,
        num_shards: usize,
        shard: MultiShard,
        applier: MultiApplier,
        wal: WalEngine,
        wal_mailbox: WalMailbox,
        peers: Arc<Peers>,
        snap_coord: Arc<SnapshotCoordinator>,
        shard_txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
        data_dir: PathBuf,
        base_cfg: Config,
    ) -> Self {
        let io_offload = Arc::new(IoOffloader::new(data_dir, Arc::new(Vec::new()), shard_txs.clone()));
        Self {
            shard_id,
            num_shards,
            shard,
            applier,
            wal,
            wal_mailbox,
            ctrl_mailboxes: Arc::new(Vec::new()),
            io_offload,
            group_ranges: None,
            frozen_groups: None,
            peers,
            snap_coord,
            shard_txs,
            base_cfg,
            start: Instant::now(),
            own_snapshots: BTreeMap::new(),
            snap_fetches: BTreeMap::new(),
            incoming_snap_chunks: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            pending_splits: BTreeMap::new(),
            pending_merge_freezes: BTreeMap::new(),
            pending_merge_aborts: BTreeMap::new(),
            pending_merge_unfreezes: BTreeMap::new(),
            pending_merges: BTreeMap::new(),
            pending_absorbs: BTreeMap::new(),
            pending_target_aborts: BTreeMap::new(),
            known_groups: Arc::new(Mutex::new(BTreeSet::new())),
            in_flight_child_splits: BTreeSet::new(),
            compact_in_flight: BTreeSet::new(),
            snap_save_in_flight: BTreeSet::new(),
            actions: Vec::with_capacity(128),
            drain_buf: Vec::with_capacity(128),
            wal_reports: Vec::with_capacity(64),
        }
    }

    pub(super) fn set_known_groups(&mut self, groups: Arc<Mutex<BTreeSet<GroupId>>>) {
        self.known_groups = groups;
    }

    pub(super) fn reserve_known_group(&self, gid: GroupId) -> bool {
        self.known_groups.lock().expect("known groups lock poisoned").insert(gid)
    }

    pub(super) fn insert_known_group(&self, gid: GroupId) {
        let _ = self.known_groups.lock().expect("known groups lock poisoned").insert(gid);
    }

    pub(super) fn release_known_group(&self, gid: GroupId) {
        self.known_groups.lock().expect("known groups lock poisoned").remove(&gid);
    }

    pub(super) fn set_ctrl_mailboxes(&mut self, ctrls: Arc<Vec<CtrlMailbox>>) {
        self.ctrl_mailboxes = ctrls;
    }

    pub(super) fn set_io_offload(&mut self, offload: Arc<IoOffloader>) {
        self.io_offload = offload;
    }

    pub(super) fn set_group_ranges(&mut self, ranges: Arc<Mutex<BTreeMap<GroupId, KeyRange>>>) {
        self.group_ranges = Some(ranges);
    }

    pub(super) fn set_frozen_groups(&mut self, frozen: Arc<Mutex<BTreeSet<GroupId>>>) {
        self.frozen_groups = Some(frozen);
    }

    pub(super) fn update_group_range(&self, group: GroupId, range: Option<KeyRange>) {
        if let Some(map) = &self.group_ranges {
            let mut g = map.lock().expect("group ranges lock poisoned");
            match range {
                Some(r) => {
                    g.insert(group, r);
                }
                None => {
                    g.remove(&group);
                }
            }
        }
    }

    pub(super) fn seed_own_snapshots(&mut self, snaps: BTreeMap<GroupId, (u64, Bytes)>) {
        self.own_snapshots = snaps;
    }

    pub(super) fn now(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_nanos() as u64)
    }

    /// Runs the exclusive shard loop until shutdown or channel close.
    #[cfg(test)]
    pub fn run(self, rx: tmpsc::Receiver<ShardEv>) {
        self.run_with_ctrl(rx, CtrlMailbox::default());
    }

    fn release_permits(&self, events: impl IntoIterator<Item = ShardEv>) {
        for ev in events {
            if let ShardEv::SnapshotPermitReady { permit } = ev {
                self.snap_coord.release_and_notify(permit.id, &self.shard_txs);
            }
        }
    }

    /// Runs the exclusive shard loop with a reliable [`CtrlMailbox`], releasing any queued
    /// snapshot permits before exiting.
    pub fn run_with_ctrl(mut self, rx: tmpsc::Receiver<ShardEv>, ctrl: CtrlMailbox) {
        let mut inbox = ShardInbox::with_ctrl(rx, ctrl.clone());
        let mut batch = Vec::with_capacity(SHARD_BATCH_CAP);
        self.drain_wal_and_actions();
        ctrl.set_idle(self.shard.is_idle());
        loop {
            let deadline = self.shard.next_deadline().map(|next| self.start + Duration::from_nanos(next.0));
            batch.clear();
            match inbox.recv(deadline, &mut batch) {
                RecvStatus::Events => {
                    self.drain_wal_completions();
                    #[cfg(not(test))]
                    self.dispatch_event_batch(&mut batch);
                    #[cfg(test)]
                    {
                        let mut stopping = false;
                        for ev in batch.drain(..) {
                            if !stopping && matches!(ev, ShardEv::Shutdown) {
                                stopping = true;
                                continue;
                            }
                            if stopping {
                                self.release_permits(std::iter::once(ev));
                                continue;
                            }
                            self.on_event(ev);
                        }
                        if stopping {
                            inbox.drain_remaining(&mut batch);
                            self.release_permits(batch.drain(..));
                            return;
                        }
                    }
                    self.drain_wal_and_actions();
                    ctrl.set_idle(self.shard.is_idle());
                }
                RecvStatus::Timeout => {
                    let _ = self.shard.handle_timeout(self.now());
                    self.drain_wal_and_actions();
                    ctrl.set_idle(self.shard.is_idle());
                }
                RecvStatus::Shutdown | RecvStatus::Closed => {
                    inbox.drain_remaining(&mut batch);
                    self.release_permits(batch.drain(..));
                    return;
                }
            }
        }
    }

    /// Processes a single event synchronously (also useful for deterministic step testing).
    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn step(&mut self, ev: ShardEv) {
        self.on_event(ev);
        self.drain_wal_and_actions();
    }

    pub(super) fn on_event(&mut self, ev: ShardEv) {
        let now = self.now();
        match ev {
            ShardEv::Peer { from, frame } => self.on_peer(now, from, frame),
            ShardEv::Client { group, cmd, reply } => self.on_client(now, group, cmd, reply),
            ShardEv::CreateGroup { spec, reply } => {
                let (gid, me) = (spec.id, spec.config.id);
                let res = self.shard.create_group(now, spec);
                if res.is_ok() {
                    self.insert_known_group(gid);
                    self.applier.register_group(gid, me, None);
                    self.update_group_range(gid, Some(KeyRange::default()));
                }
                let _ = reply.send(res);
            }
            ShardEv::SplitSeedSaved { now: ts, spec, kv, meta, marker, parent_group, ok, reply } => {
                self.handle_split_seed_saved(ts, *spec, kv, meta, marker, parent_group, ok, reply);
            }
            ShardEv::ChildSplitSeedSaved { parent, child } => {
                self.in_flight_child_splits.remove(&(parent, child));
            }
            ShardEv::EnsureSplitChild { child, range, members } => {
                self.handle_ensure_split_child(now, child, range, members);
            }
            ShardEv::SplitGroup { parent, child, split_key, members, reply } => {
                self.handle_split_group(now, parent, child, split_key, members, reply);
            }
            ShardEv::MergeGroup { source, target, reply } => {
                self.handle_merge_group(now, source, target, reply);
            }
            ShardEv::ProposeAbsorb {
                target,
                source,
                attempt,
                source_start,
                source_end,
                entries,
                ack_shard,
            } => {
                self.handle_propose_absorb(
                    now,
                    target,
                    source,
                    attempt,
                    source_start,
                    source_end,
                    entries,
                    ack_shard,
                );
            }
            ShardEv::ProposeMergeAbort { target, source, attempt, err, ack_shard } => {
                self.handle_propose_merge_abort(now, target, source, attempt, err, ack_shard);
            }
            ShardEv::MergeAbortDecided { source, target, attempt, err, aborted, absorbed } => {
                self.handle_merge_abort_decided(now, source, target, attempt, err, aborted, absorbed);
            }
            ShardEv::RetireAbsorbedSource { source } => self.handle_retire_absorbed_source(now, source),
            ShardEv::CompleteMergeRemove { source } => {
                if self.pending_merges.contains_key(&source) {
                    self.complete_merge_remove(now, source);
                }
            }
            ShardEv::AbortMerge { source, err } => self.abort_merge(now, source, err),
            ShardEv::FenceGroup { group } => drop(self.shard.fence_group(now, group)),
            ShardEv::WalReady => {}
            #[cfg(test)]
            ShardEv::Shutdown => {}
            ShardEv::PeerRtt { peer, rtt_ns } => self.shard.note_peer_rtt(now, peer, rtt_ns),
            ShardEv::RebalanceWindows { total_budget } => self.shard.rebalance_in_flight_slots(total_budget),
            ShardEv::SnapshotPermitReady { permit } => self.serve_snapshot_with_permit(permit),
            ShardEv::SnapshotSaved { group, through, core, bytes, saved } => {
                self.compact_in_flight.remove(&group);
                match saved {
                    Ok(true) if self.shard.compact_group(now, group, through, core).is_ok() => {
                        if self.own_snapshots.get(&group).is_none_or(|(prev, _)| through.0 >= *prev) {
                            self.own_snapshots.insert(group, (through.0, bytes));
                        }
                    }
                    Ok(_) => {}
                    Err(_) => drop(self.shard.fence_group(now, group)),
                }
            }
            ShardEv::PeerSnapshotSaved { group, through, core, kv, meta, bytes, saved } => {
                self.snap_save_in_flight.remove(&group);
                match saved {
                    Ok(true) => {
                        if self.shard.install_snapshot(now, group, through, core) == Ok(true) {
                            self.applier.install_snapshot(group, through.0, kv, meta.clone());
                            self.update_group_range(group, Some(meta.range.clone()));
                            self.set_group_frozen(group, meta.frozen_for_merge.is_some());
                            self.reconcile_snapshot_lifecycle(now, &meta);
                            self.snap_fetches.remove(&group);
                            if self.own_snapshots.get(&group).is_none_or(|(prev, _)| through.0 >= *prev) {
                                self.own_snapshots.insert(group, (through.0, bytes));
                            }
                            if let Some(ctrl) = self.ctrl_mailboxes.get(self.shard_id.0 as usize) {
                                ctrl.note_snapshot_installed();
                            }
                        }
                    }
                    Ok(false) => {}
                    Err(_) => drop(self.shard.fence_group(now, group)),
                }
            }
        }
    }

    fn drain_wal_completions(&mut self) {
        self.wal_reports.clear();
        self.wal_mailbox.drain_into(&mut self.wal_reports);
        if self.wal_reports.is_empty() {
            return;
        }
        let now = self.now();
        for (bid, ok) in self.wal_reports.drain(..) {
            if ok {
                if matches!(self.shard.handle_persisted(now, bid), Err(MultiError::OutOfOrderPersist { .. }))
                {
                    self.shard.fence_all(now);
                }
            } else {
                let _ = self.shard.handle_storage_failed(now, bid);
            }
        }
    }

    pub(super) fn drain_wal_and_actions(&mut self) {
        self.drain_wal_completions();

        loop {
            self.actions.clear();
            self.shard.poll_actions(&mut self.actions);
            if self.actions.is_empty() {
                break;
            }
            let mut buf = std::mem::take(&mut self.drain_buf);
            std::mem::swap(&mut self.actions, &mut buf);
            for action in buf.drain(..) {
                self.handle_action(action);
            }
            self.drain_buf = buf;
        }
    }

    fn handle_action(&mut self, action: MultiAction) {
        let now = self.now();
        match action {
            MultiAction::Persist(batch) => {
                let bid = batch.id;
                if self.wal.submit_batch(self.shard_id, batch).is_err() {
                    let _ = self.shard.handle_storage_failed(now, bid);
                }
            }
            MultiAction::SendBatch(ob) => send_outbound_batch(&self.peers, ob),
            MultiAction::Commit { group, slot, entries } => {
                let evs = self.applier.on_commit(group, slot.0, &entries);
                self.handle_commit_events(now, evs);
            }
            MultiAction::Committed { group, id, slot } => {
                self.applier.on_committed(group, id, slot.0);
                self.handle_merge_freeze_committed(now, group, id);
                self.handle_merge_unfreeze_committed(group, id);
                self.handle_target_abort_committed(now, group, id);
                self.handle_absorb_committed(now, group, id);
            }
            MultiAction::ReadReady { group, id, .. } => {
                if let Some((range, reply)) = self.pending_reads.remove(&(group, id)) {
                    let resp = self.applier.read(group, &range).unwrap_or(Reply::Failed(Failure::Fenced));
                    let _ = reply.send(resp);
                }
            }
            MultiAction::Dropped { group, id, reason } => {
                self.applier.on_dropped(group, id, reason);
                self.handle_merge_freeze_dropped(group, id, reason);
                self.handle_merge_unfreeze_dropped(group, id, reason);
                self.handle_target_abort_dropped(now, group, id);
                if let Some((_, reply)) = self.pending_reads.remove(&(group, id)) {
                    let _ = reply.send(Reply::Failed(Failure::Fenced));
                }
                self.handle_absorb_dropped(now, group, id);
            }
            MultiAction::RecommendCompact { group, through, .. } => {
                if !self.compact_in_flight.contains(&group)
                    && !self.pending_splits.contains_key(&group)
                    && !self.in_flight_child_splits.iter().any(|&(p, _)| p == group)
                    && let Some((expected_through, core)) = self.shard.group_core_state(group)
                    && expected_through == through
                    && let Some((kv, meta)) = self.applier.snapshot_kv_and_meta(group)
                {
                    self.compact_in_flight.insert(group);
                    self.io_offload.submit(IoJob::SaveCompactSnapshot {
                        shard_id: self.shard_id.0 as usize,
                        group,
                        through,
                        core,
                        kv,
                        meta,
                    });
                }
            }
            MultiAction::SnapshotNeeded { group, peer, through } => {
                let now_inst = Instant::now();
                if self
                    .snap_fetches
                    .get(&group)
                    .is_none_or(|&(_, t)| now_inst.duration_since(t) >= SNAPSHOT_COOLDOWN)
                {
                    self.snap_fetches.insert(group, (peer.0, now_inst));
                    let cid =
                        self.shard.group_wire_cluster_id(group).unwrap_or_else(|| group.to_cluster_id());
                    self.peers
                        .send(peer.0, PeerFrame::GroupSnapshotRequest { cluster_id: cid, slot: through.0 });
                }
            }
            MultiAction::GroupRetired { group, .. } => {
                let _ = self.shard.remove_group(group);
                self.retire_local_group(now, group);
            }
            MultiAction::SplitReady { parent, .. } => {
                if let Some(ps) = self.pending_splits.remove(&parent) {
                    self.finish_split(now, parent, ps);
                }
            }
            MultiAction::SplitAborted { parent, .. } => {
                if let Some(ps) = self.pending_splits.remove(&parent) {
                    self.release_known_group(ps.child);
                    let _ = ps.reply.send(Err(MultiError::InvalidLifecycleState(parent)));
                }
            }
            MultiAction::MergeDrainReady { source, target, .. } => {
                self.handle_merge_drain_ready(now, source, target);
            }
            MultiAction::MergeAborted { source, .. } => {
                self.abort_merge(now, source, MultiError::InvalidLifecycleState(source));
            }
            MultiAction::Reconfigured { .. } | MultiAction::UnknownGroupMessage { .. } => {}
            _ => {}
        }
    }
}
