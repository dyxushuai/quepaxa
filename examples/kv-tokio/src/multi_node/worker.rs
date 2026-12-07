//! Exclusive per-shard worker loop owning one [`MultiShard`] and one [`MultiApplier`].

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use bytes::Bytes;
use quepaxa::{Config, NodeId, ProposalId, Slot, Timestamp};
use quepaxa_multi::{
    BatchPersistId, GroupId, MultiAction, MultiError, MultiShard, ShardId, SnapshotPermit, SnapshotRequest,
};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::inbox::{CtrlMailbox, RecvStatus, SHARD_BATCH_CAP, ShardInbox, WalMailbox};
use super::lifecycle::{PendingSplit, group_dir, remove_fresh_seed};
use super::{ShardEv, SnapshotCoordinator};
use crate::client::{Cmd, Failure, Reply};
use crate::multi_apply::MultiApplier;
use crate::ops::RangeReq;
use crate::peer_io::router::send_outbound_batch;
use crate::peer_io::{MAX_FRAME, PeerFrame, Peers};
use crate::storage::{SnapshotWriter, decode_snapshot};
use crate::sync::Arc;
use crate::wal::WalEngine;

const SNAPSHOT_COOLDOWN: Duration = Duration::from_secs(2);

/// Exclusive single-threaded worker driving one [`MultiShard`] partition.
pub struct ShardWorker {
    pub(super) shard_id: ShardId,
    pub(super) num_shards: usize,
    pub(super) shard: MultiShard,
    pub(super) applier: MultiApplier,
    pub(super) wal: WalEngine,
    pub(super) wal_mailbox: WalMailbox,
    pub(super) ctrl_mailboxes: Arc<Vec<CtrlMailbox>>,
    pub(super) peers: Arc<Peers>,
    pub(super) snap_coord: Arc<SnapshotCoordinator>,
    pub(super) shard_txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    pub(super) data_dir: PathBuf,
    pub(super) base_cfg: Config,
    pub(super) start: Instant,
    pub(super) own_snapshots: BTreeMap<GroupId, (u64, Bytes)>,
    pub(super) snap_fetches: BTreeMap<GroupId, (u32, Instant)>,
    pending_reads: BTreeMap<(GroupId, ProposalId), (RangeReq, oneshot::Sender<Reply>)>,
    pending_splits: BTreeMap<GroupId, PendingSplit>,
    pub(super) pending_merges: BTreeMap<GroupId, oneshot::Sender<Result<(), MultiError>>>,
    actions: Vec<MultiAction>,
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
        Self {
            shard_id,
            num_shards,
            shard,
            applier,
            wal,
            wal_mailbox,
            ctrl_mailboxes: Arc::new(Vec::new()),
            peers,
            snap_coord,
            shard_txs,
            data_dir,
            base_cfg,
            start: Instant::now(),
            own_snapshots: BTreeMap::new(),
            snap_fetches: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            pending_splits: BTreeMap::new(),
            pending_merges: BTreeMap::new(),
            actions: Vec::with_capacity(128),
            wal_reports: Vec::with_capacity(64),
        }
    }

    pub(super) fn set_ctrl_mailboxes(&mut self, ctrls: Arc<Vec<CtrlMailbox>>) {
        self.ctrl_mailboxes = ctrls;
    }

    pub(super) fn seed_own_snapshots(&mut self, snaps: BTreeMap<GroupId, (u64, Bytes)>) {
        self.own_snapshots = snaps;
    }

    fn now(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_nanos() as u64)
    }

    /// Runs the exclusive shard loop until shutdown or channel close.
    #[allow(dead_code, reason = "used by multi-group test harnesses")]
    pub fn run(self, rx: tmpsc::Receiver<ShardEv>) {
        self.run_with_ctrl(rx, CtrlMailbox::default());
    }

    /// Runs the exclusive shard loop with a reliable [`CtrlMailbox`], releasing any queued
    /// snapshot permits before exiting.
    pub fn run_with_ctrl(mut self, rx: tmpsc::Receiver<ShardEv>, ctrl: CtrlMailbox) {
        let mut inbox = ShardInbox::with_ctrl(rx, ctrl.clone());
        let mut batch = Vec::with_capacity(SHARD_BATCH_CAP);
        self.drain_wal_and_actions();
        ctrl.set_idle(self.shard.is_idle());
        loop {
            if self.shard.next_deadline().is_some_and(|t| t <= self.now()) {
                let _ = self.shard.handle_timeout(self.now());
                self.drain_wal_and_actions();
            }
            ctrl.set_idle(self.shard.is_idle());
            let wait = self
                .shard
                .next_deadline()
                .map(|Timestamp(t)| Instant::now() + Duration::from_nanos(t.saturating_sub(self.now().0)));
            match inbox.recv(wait, &mut batch) {
                RecvStatus::Events => {
                    ctrl.set_idle(false);
                    let mut stop = false;
                    for ev in batch.drain(..) {
                        if matches!(ev, ShardEv::Shutdown) {
                            stop = true;
                            continue;
                        }
                        if stop {
                            if let ShardEv::SnapshotPermitReady { permit } = ev {
                                self.snap_coord.release_and_notify(permit.id, &self.shard_txs);
                            }
                            continue;
                        }
                        self.on_event(ev);
                    }
                    self.drain_wal_and_actions();
                    if stop {
                        inbox.drain_remaining(&mut batch);
                        for ev in batch.drain(..) {
                            if let ShardEv::SnapshotPermitReady { permit } = ev {
                                self.snap_coord.release_and_notify(permit.id, &self.shard_txs);
                            }
                        }
                        return;
                    }
                }
                RecvStatus::Timeout => {
                    let _ = self.shard.handle_timeout(self.now());
                    self.drain_wal_and_actions();
                }
                RecvStatus::Shutdown | RecvStatus::Closed => {
                    inbox.drain_remaining(&mut batch);
                    for ev in batch.drain(..) {
                        if let ShardEv::SnapshotPermitReady { permit } = ev {
                            self.snap_coord.release_and_notify(permit.id, &self.shard_txs);
                        }
                    }
                    return;
                }
            }
        }
    }

    /// Processes a single event synchronously (also useful for deterministic step testing).
    #[allow(dead_code, reason = "exercised by M3.3 shuttle/step tests")]
    pub fn step(&mut self, ev: ShardEv) {
        self.on_event(ev);
        self.drain_wal_and_actions();
    }

    fn on_event(&mut self, ev: ShardEv) {
        let now = self.now();
        match ev {
            ShardEv::Peer { from, frame } => self.on_peer(now, from, frame),
            ShardEv::Client { group, cmd, reply } => self.on_client(now, group, cmd, reply),
            ShardEv::CreateGroup { spec, initial_kv, reply } => {
                let (gid, me) = (spec.id, spec.config.id);
                let res = self.shard.create_group(now, spec);
                if res.is_ok() {
                    self.applier.register_group(gid, me, initial_kv);
                }
                let _ = reply.send(res);
            }
            ShardEv::CreateSplitChild { spec, kv, reply } => {
                self.handle_create_split_child(now, spec, kv, reply);
            }
            ShardEv::SplitGroup { parent, child, split_key, members, reply } => {
                match self.shard.begin_split(now, parent, child, Bytes::copy_from_slice(&split_key)) {
                    Ok(_) => {
                        self.pending_splits.insert(parent, PendingSplit { child, split_key, members, reply });
                    }
                    Err(e) => drop(reply.send(Err(e))),
                }
            }
            ShardEv::MergeGroup { source, target, reply } => {
                match self.shard.begin_merge_drain(now, source, target) {
                    Ok(()) => drop(self.pending_merges.insert(source, reply)),
                    Err(e) => drop(reply.send(Err(e))),
                }
            }
            ShardEv::InstallMergedKv { target, entries, ack_shard, source } => {
                self.applier.import_entries(target, entries);
                self.send_ctrl_or_tx(ack_shard.0 as usize, ShardEv::CompleteMergeRemove { source });
            }
            ShardEv::CompleteMergeRemove { source } => self.complete_merge_remove(source),
            ShardEv::WalReady | ShardEv::Shutdown => {}
            ShardEv::PeerRtt { peer, rtt_ns } => self.shard.note_peer_rtt(now, peer, rtt_ns),
            ShardEv::RebalanceWindows { total_budget } => self.shard.rebalance_in_flight_slots(total_budget),
            ShardEv::SnapshotPermitReady { permit } => self.serve_snapshot_with_permit(permit),
        }
    }

    fn on_peer(&mut self, now: Timestamp, from: u32, frame: PeerFrame) {
        match frame {
            PeerFrame::Msg(f) => drop(self.shard.handle_message(now, f.into_bytes())),
            PeerFrame::GroupSnapshotRequest { cluster_id, .. } => {
                let Some(group) = self.group_from_cluster_id(cluster_id) else { return };
                let Some((through, data)) = self.own_snapshots.get(&group) else { return };
                let req = SnapshotRequest {
                    group,
                    peer: NodeId(from),
                    through: Slot(*through),
                    estimated_bytes: data.len() as u64,
                };
                if let Some(permit) = self.snap_coord.request(req) {
                    self.serve_snapshot_with_permit(permit);
                }
            }
            PeerFrame::GroupSnapshot { cluster_id, data } => {
                let Some(group) = self.group_from_cluster_id(cluster_id) else { return };
                if !self.snap_fetches.get(&group).is_some_and(|&(peer, _)| peer == from) {
                    return;
                }
                let Some(snap) = decode_snapshot(&data) else { return };
                if self.own_snapshots.get(&group).is_some_and(|&(t, _)| t >= snap.through) {
                    return;
                }
                if self.save_group_snapshot(group, snap.through, &data).is_err() {
                    let _ = self.shard.fence_group(now, group);
                    return;
                }
                if self.shard.install_snapshot(now, group, Slot(snap.through), snap.core) != Ok(true) {
                    return;
                }
                self.applier.install_snapshot(group, snap.through, snap.kv);
                self.snap_fetches.remove(&group);
                self.own_snapshots.insert(group, (snap.through, data));
                remove_fresh_seed(&self.data_dir, group);
                if let Some(ctrl) = self.ctrl_mailboxes.get(self.shard_id.0 as usize) {
                    ctrl.note_snapshot_installed();
                }
            }
            PeerFrame::SnapshotRequest | PeerFrame::Snapshot(_) => {}
        }
    }

    fn serve_snapshot_with_permit(&mut self, permit: SnapshotPermit) {
        if let Some((_, data)) = self.own_snapshots.get(&permit.group) {
            let cid = self
                .shard
                .group_wire_cluster_id(permit.group)
                .unwrap_or_else(|| permit.group.to_cluster_id());
            self.peers.send(permit.peer.0, PeerFrame::GroupSnapshot { cluster_id: cid, data: data.clone() });
        }
        self.snap_coord.release_and_notify(permit.id, &self.shard_txs);
    }

    fn group_from_cluster_id(&self, cluster_id: [u8; 16]) -> Option<GroupId> {
        match self.shard.route_cluster(cluster_id) {
            quepaxa_multi::RouteTarget::Known(g) => Some(g),
            _ => {
                let mut id = [0u8; 8];
                id.copy_from_slice(&cluster_id[..8]);
                let candidate = GroupId(u64::from_le_bytes(id));
                self.applier.contains_group(candidate).then_some(candidate)
            }
        }
    }

    fn on_client(&mut self, now: Timestamp, group: GroupId, cmd: Cmd, reply: oneshot::Sender<Reply>) {
        match cmd {
            Cmd::Write(req) => {
                let payload = req.encode();
                match self.shard.propose(now, group, Bytes::from(payload.clone())) {
                    Ok(id) => self.applier.on_proposed(group, id, payload, reply),
                    Err(e) => drop(reply.send(map_multi_err(e))),
                }
            }
            Cmd::Read { range, linearizable: false } => {
                let resp = self.applier.read(group, &range).unwrap_or(Reply::Failed(Failure::Refused(
                    quepaxa::Error::InvalidConfig("unknown group"),
                )));
                let _ = reply.send(resp);
            }
            Cmd::Read { range, linearizable: true } => match self.shard.read_barrier(now, group) {
                Ok(id) => drop(self.pending_reads.insert((group, id), (range, reply))),
                Err(e) => drop(reply.send(map_multi_err(e))),
            },
            Cmd::Stats => {
                let m = self.shard.metrics();
                let (groups, keys) = self.applier.counts();
                let _ = reply.send(Reply::Text(format!(
                    "SHARD {} GROUPS {} KEYS {} PERSISTS {} ACTIVE {} IDLE {}",
                    self.shard_id.0,
                    groups,
                    keys,
                    m.persist_batches,
                    m.active_groups,
                    self.shard.is_idle()
                )));
            }
            Cmd::Reconfigure(members, leaders) => {
                match self.shard.propose_reconfiguration(now, group, members, leaders) {
                    Ok(id) => self.applier.on_proposed(group, id, Vec::new(), reply),
                    Err(e) => drop(reply.send(map_multi_err(e))),
                }
            }
            Cmd::LeaderOrder(order) => match self.shard.propose_leader_order(now, group, order) {
                Ok(id) => self.applier.on_proposed(group, id, Vec::new(), reply),
                Err(e) => drop(reply.send(map_multi_err(e))),
            },
        }
    }

    pub(super) fn drain_wal_and_actions(&mut self) {
        self.wal_reports.clear();
        self.wal_mailbox.drain_into(&mut self.wal_reports);
        let now = self.now();
        for (bid, ok) in self.wal_reports.drain(..) {
            if ok {
                let _ = self.shard.handle_persisted(now, bid);
            } else {
                let _ = self.shard.handle_storage_failed(now, bid);
            }
        }

        loop {
            self.actions.clear();
            self.shard.poll_actions(&mut self.actions);
            if self.actions.is_empty() {
                break;
            }
            let drained = std::mem::take(&mut self.actions);
            for action in drained {
                self.handle_action(action);
            }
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
            MultiAction::Commit { group, slot, entries } => self.applier.on_commit(group, slot.0, &entries),
            MultiAction::Committed { group, id, slot } => self.applier.on_committed(group, id, slot.0),
            MultiAction::ReadReady { group, id, .. } => {
                if let Some((range, reply)) = self.pending_reads.remove(&(group, id)) {
                    let resp = self.applier.read(group, &range).unwrap_or(Reply::Failed(Failure::Fenced));
                    let _ = reply.send(resp);
                }
            }
            MultiAction::Dropped { group, id, reason } => {
                self.applier.on_dropped(group, id, reason);
                if let Some((_, reply)) = self.pending_reads.remove(&(group, id)) {
                    let _ = reply.send(Reply::Failed(Failure::Fenced));
                }
            }
            MultiAction::RecommendCompact { group, through, .. } => {
                if let Some((expected_through, core)) = self.shard.group_core_state(group)
                    && expected_through == through
                    && let Some(bytes) = self.applier.encode_group_snapshot(group, through.0, &core)
                    && bytes.len() < MAX_FRAME
                {
                    match self.save_group_snapshot(group, through.0, &bytes) {
                        Ok(true) if self.shard.compact_group(now, group, through, core).is_ok() => {
                            self.own_snapshots.insert(group, (through.0, bytes));
                            remove_fresh_seed(&self.data_dir, group);
                        }
                        Ok(_) => {}
                        Err(_) => drop(self.shard.fence_group(now, group)),
                    }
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
                let _ = self.wal.mark_group_removed(group);
                self.applier.remove_group(group);
                self.own_snapshots.remove(&group);
                self.snap_fetches.remove(&group);
                remove_fresh_seed(&self.data_dir, group);
            }
            MultiAction::SplitReady { parent, .. } => {
                if let Some(ps) = self.pending_splits.remove(&parent) {
                    self.finish_split(now, parent, ps);
                }
            }
            MultiAction::SplitAborted { parent, .. } => {
                if let Some(ps) = self.pending_splits.remove(&parent) {
                    let _ = ps.reply.send(Err(MultiError::InvalidLifecycleState(parent)));
                }
            }
            MultiAction::MergeDrainReady { source, target, .. } => {
                self.handle_merge_drain_ready(source, target);
            }
            MultiAction::MergeAborted { source, .. } => {
                if let Some(reply) = self.pending_merges.remove(&source) {
                    let _ = reply.send(Err(MultiError::InvalidLifecycleState(source)));
                }
            }
            MultiAction::Reconfigured { .. } | MultiAction::UnknownGroupMessage { .. } => {}
            _ => {}
        }
    }

    fn save_group_snapshot(&self, group: GroupId, through: u64, data: &[u8]) -> std::io::Result<bool> {
        let dir = group_dir(&self.data_dir, group);
        std::fs::create_dir_all(&dir)?;
        SnapshotWriter::new(&dir).save(through, data)
    }
}

fn map_multi_err(err: MultiError) -> Reply {
    let qerr = match err {
        MultiError::Replica(e) => e,
        MultiError::GroupBusy(_) | MultiError::ShardBusy => quepaxa::Error::Busy,
        MultiError::Fenced => quepaxa::Error::Fenced,
        _ => quepaxa::Error::InvalidConfig("invalid multi-group command"),
    };
    Reply::Failed(Failure::Refused(qerr))
}
