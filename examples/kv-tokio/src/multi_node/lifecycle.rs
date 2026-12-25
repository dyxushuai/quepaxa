//! Apply-site Split lifecycle handlers, peer-snapshot lifecycle reconciliation, and local group
//! retirement for [`ShardWorker`].

use std::time::{Duration, Instant};

use bytes::Bytes;
use quepaxa::{NodeId, Replica, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiError, SplitInit, SplitMarker, balanced_leader_order, shard_for_group,
};
use tokio::sync::oneshot;

use super::ShardEv;
use super::group_config_for;
use super::io_offload::{IoJob, SplitSeedJob, deliver_shard_ev};
use super::worker::ShardWorker;
use crate::client::{Failure, Reply};
use crate::kv::Kv;
use crate::multi_apply::{CommitLifecycleEvent, GroupMeta, KeyRange, ReadySplitSeed};
use crate::ops::Request;
use crate::peer_io::PeerFrame;

const SNAPSHOT_COOLDOWN: Duration = Duration::from_secs(2);

pub(super) struct PendingSplit {
    pub(super) child: GroupId,
    pub(super) members: Vec<NodeId>,
    pub(super) reply: oneshot::Sender<Result<(), MultiError>>,
}

impl ShardWorker {
    pub(super) fn handle_commit_events(&mut self, now: Timestamp, events: Vec<CommitLifecycleEvent>) {
        for ev in events {
            match ev {
                CommitLifecycleEvent::Split { parent, child, parent_meta } => {
                    self.update_group_range(parent, Some(parent_meta.range));
                    if !self.pending_splits.get(&parent).is_some_and(|ps| ps.child == child) {
                        self.finish_follower_split(now, parent, child);
                    }
                }
                CommitLifecycleEvent::MergeFrozen { source, target, attempt } => {
                    self.set_group_frozen(source, true);
                    if let Some((_, pending_target, reply)) = self.pending_merge_freezes.remove(&source) {
                        self.start_merge_drain_after_freeze(
                            now,
                            source,
                            target,
                            attempt,
                            pending_target,
                            reply,
                        );
                    }
                }
                CommitLifecycleEvent::MergeUnfrozen { source } => {
                    self.set_group_frozen(source, false);
                }
                CommitLifecycleEvent::Absorb { target, source, target_meta } => {
                    self.update_group_range(target, Some(target_meta.range));
                    self.dispatch_retire_source(now, source);
                }
            }
        }
    }

    pub(super) fn dispatch_retire_source(&mut self, now: Timestamp, source: GroupId) {
        let source_shard = shard_for_group(source, self.num_shards);
        if source_shard == self.shard_id.0 as usize {
            self.handle_retire_absorbed_source(now, source);
        } else {
            self.send_ctrl_or_tx(source_shard, ShardEv::RetireAbsorbedSource { source });
        }
    }

    pub(super) fn handle_split_group(
        &mut self,
        now: Timestamp,
        parent: GroupId,
        child: GroupId,
        split_key: Vec<u8>,
        members: Vec<NodeId>,
        reply: oneshot::Sender<Result<(), MultiError>>,
    ) {
        if self.pending_absorbs.keys().any(|&(g, _)| g == parent) {
            let _ = reply.send(Err(MultiError::LifecycleConflict(parent)));
            return;
        }
        if self.applier.can_split(parent, &split_key) == Some(false) {
            let _ = reply
                .send(Err(MultiError::Replica(quepaxa::Error::OutOfRange("split key outside parent range"))));
            return;
        }
        // Validate the full child replica Config before proposing Request::Split on parent so
        // oversized membership (> MAX_MEMBERS = 1024), duplicates, or invalid configs fail cleanly.
        let child_spec = self.build_child_spec(child, &members);
        if let Err(e) = Replica::bootstrap(child_spec.config, Timestamp(0)) {
            let _ = reply.send(Err(MultiError::Replica(e)));
            return;
        }
        if !self.reserve_known_group(child) {
            let _ = reply.send(Err(MultiError::GroupAlreadyExists(child)));
            return;
        }
        let raw_members: Vec<u32> = members.iter().map(|m| m.0).collect();
        let cmd =
            Bytes::from(Request::Split { key: split_key, child: child.0, members: raw_members }.encode());
        match self.shard.begin_split(now, parent, child, cmd) {
            Ok(_) => {
                self.pending_splits.insert(parent, PendingSplit { child, members, reply });
            }
            Err(e) => {
                self.release_known_group(child);
                let _ = reply.send(Err(e));
            }
        }
    }

    fn build_child_spec(&self, child: GroupId, members: &[NodeId]) -> GroupSpec {
        let mut child_cfg = group_config_for(&self.base_cfg, child);
        child_cfg.members = members.to_vec();
        child_cfg.leader_order = balanced_leader_order(child, members);
        GroupSpec::new(child, child_cfg)
    }

    fn submit_split_seed(
        &mut self,
        now: Timestamp,
        parent: GroupId,
        child: GroupId,
        seed: ReadySplitSeed,
        marker: Option<SplitMarker>,
        reply: Option<oneshot::Sender<Result<(), MultiError>>>,
    ) {
        let child_spec = self.build_child_spec(child, &seed.meta.members);
        let child_shard = shard_for_group(child, self.num_shards);
        self.insert_known_group(child);
        self.in_flight_child_splits.insert((parent, child));
        self.io_offload.submit(IoJob::SaveSplitSeed(Box::new(SplitSeedJob {
            target_shard: child_shard,
            now,
            spec: child_spec,
            kv: seed.kv,
            meta: seed.meta,
            marker,
            parent_group: parent,
            fence_parent_on_err: true,
            reply,
        })));
    }

    pub(super) fn finish_split(&mut self, now: Timestamp, parent: GroupId, ps: PendingSplit) {
        let Some(mut seed) = self.applier.take_ready_split(parent, ps.child) else {
            let _ = self.shard.cancel_split(parent);
            self.release_known_group(ps.child);
            let _ = ps.reply.send(Err(MultiError::GroupAlreadyExists(ps.child)));
            return;
        };
        if !ps.members.is_empty() {
            seed.meta.members = ps.members;
        }
        let marker = match self.shard.take_split_marker(parent, ps.child) {
            Ok(m) => Some(m),
            Err(e) => {
                self.release_known_group(ps.child);
                let _ = ps.reply.send(Err(e));
                return;
            }
        };
        if !seed.meta.members.is_empty() && !seed.meta.members.contains(&self.base_cfg.id) {
            self.release_known_group(ps.child);
            let _ = ps.reply.send(Ok(()));
            return;
        }
        self.submit_split_seed(now, parent, ps.child, seed, marker, Some(ps.reply));
    }

    fn finish_follower_split(&mut self, now: Timestamp, parent: GroupId, child: GroupId) {
        if self.applier.contains_group(child) || !self.reserve_known_group(child) {
            let _ = self.applier.take_ready_split(parent, child);
            return;
        }
        let Some(seed) = self.applier.take_ready_split(parent, child) else {
            self.release_known_group(child);
            return;
        };
        if !seed.meta.members.is_empty() && !seed.meta.members.contains(&self.base_cfg.id) {
            self.release_known_group(child);
            return;
        }
        self.submit_split_seed(now, parent, child, seed, None, None);
    }

    fn clear_parent_in_flight_split(&mut self, parent: GroupId, child: GroupId) {
        let parent_shard = shard_for_group(parent, self.num_shards);
        if parent_shard == self.shard_id.0 as usize {
            self.in_flight_child_splits.remove(&(parent, child));
        } else {
            self.send_ctrl_or_tx(parent_shard, ShardEv::ChildSplitSeedSaved { parent, child });
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    #[expect(clippy::too_many_arguments, reason = "offload completion carries child spec and marker")]
    pub(super) fn handle_split_seed_saved(
        &mut self,
        now: Timestamp,
        spec: GroupSpec,
        kv: Kv,
        meta: GroupMeta,
        marker: Option<SplitMarker>,
        parent_group: GroupId,
        ok: bool,
        reply: Option<oneshot::Sender<Result<(), MultiError>>>,
    ) {
        self.handle_split_seed_saved_with_mode(now, spec, kv, meta, marker, parent_group, true, ok, reply);
    }

    #[expect(clippy::too_many_arguments, reason = "offload completion carries child spec and marker")]
    pub(super) fn handle_split_seed_saved_with_mode(
        &mut self,
        now: Timestamp,
        spec: GroupSpec,
        kv: Kv,
        meta: GroupMeta,
        marker: Option<SplitMarker>,
        parent_group: GroupId,
        fence_parent_on_err: bool,
        ok: bool,
        reply: Option<oneshot::Sender<Result<(), MultiError>>>,
    ) {
        let (gid, me) = (spec.id, spec.config.id);
        if !ok {
            if fence_parent_on_err {
                let parent_shard = shard_for_group(parent_group, self.num_shards);
                if parent_shard == self.shard_id.0 as usize {
                    let _ = self.shard.fence_group(now, parent_group);
                } else {
                    self.send_ctrl_or_tx(parent_shard, ShardEv::FenceGroup { group: parent_group });
                }
            } else {
                self.release_known_group(gid);
                if self.shard.contains_group(gid) {
                    let _ = self.shard.fence_group(now, gid);
                }
            }
            if let Some(tx) = reply {
                let _ = tx.send(Err(MultiError::Fenced));
            }
            return;
        }
        if !fence_parent_on_err {
            if self.shard.contains_group(gid) || self.applier.contains_group(gid) {
                return;
            }
            match self.shard.create_group(now, spec) {
                Ok(()) => {
                    self.insert_known_group(gid);
                    self.applier.register_fresh_group_with_meta(gid, me, kv, meta.clone());
                    self.update_group_range(gid, Some(meta.range));
                }
                Err(MultiError::Tombstoned(_)) => {
                    self.io_offload.submit(IoJob::RemoveGroupFiles { group: gid });
                }
                Err(_) => {}
            }
            return;
        }
        let res = match marker {
            Some(ref m) => self.shard.complete_split_with_marker(now, m, spec, SplitInit::Fresh),
            None => self.shard.complete_split_follower(now, spec, SplitInit::Fresh),
        };
        if res.is_ok() {
            self.insert_known_group(gid);
            self.applier.register_fresh_group_with_meta(gid, me, kv, meta.clone());
            self.update_group_range(gid, Some(meta.range));
        }
        // Never remove committed child seed files or recycle `gid` after parent split commit.
        self.clear_parent_in_flight_split(parent_group, gid);
        if let Some(tx) = reply {
            let _ = tx.send(res);
        }
    }

    /// Reconciles absorbed merges and completed splits carried in a peer snapshot (`PeerSnapshotSaved`).
    pub(super) fn reconcile_snapshot_lifecycle(&mut self, now: Timestamp, parent: GroupId, meta: &GroupMeta) {
        for &src_raw in meta.absorbed_sources.keys() {
            let src = GroupId(src_raw);
            self.insert_known_group(src);
            self.dispatch_retire_source(now, src);
        }
        let me = self.base_cfg.id;
        for (&child_raw, cs) in &meta.completed_splits {
            if meta.absorbed_sources.contains_key(&child_raw) {
                continue;
            }
            let child = GroupId(child_raw);
            if !cs.members.is_empty() && !cs.members.contains(&me) {
                continue;
            }
            if !self.reserve_known_group(child) {
                continue;
            }
            let child_shard = shard_for_group(child, self.num_shards);
            if child_shard == self.shard_id.0 as usize {
                self.handle_ensure_split_child(
                    now,
                    parent,
                    child,
                    cs.range.clone(),
                    cs.members.clone(),
                    cs.seed_kv.clone(),
                );
            } else {
                self.send_ctrl_or_tx(
                    child_shard,
                    ShardEv::EnsureSplitChild {
                        parent,
                        child,
                        range: cs.range.clone(),
                        members: cs.members.clone(),
                        seed_kv: cs.seed_kv.clone(),
                    },
                );
            }
        }
    }

    pub(super) fn handle_ensure_split_child(
        &mut self,
        now: Timestamp,
        parent: GroupId,
        child: GroupId,
        range: KeyRange,
        members: Vec<NodeId>,
        seed_kv: Kv,
    ) {
        if self.shard.contains_group(child) || self.applier.contains_group(child) {
            return;
        }
        let effective_members = if members.is_empty() { self.base_cfg.members.clone() } else { members };
        let spec = self.build_child_spec(child, &effective_members);
        let meta = GroupMeta { range, members: effective_members, ..Default::default() };
        self.io_offload.submit(IoJob::SaveSplitSeed(Box::new(SplitSeedJob {
            target_shard: self.shard_id.0 as usize,
            now,
            spec,
            kv: seed_kv,
            meta,
            marker: None,
            parent_group: parent,
            fence_parent_on_err: false,
            reply: None,
        })));
    }

    pub(super) fn handle_snapshot_saved(
        &mut self,
        now: Timestamp,
        group: GroupId,
        through: Slot,
        core: Bytes,
        bytes: Bytes,
        saved: Result<bool, String>,
    ) {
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

    #[expect(clippy::too_many_arguments, reason = "offload completion carries decoded snapshot state")]
    pub(super) fn handle_peer_snapshot_saved(
        &mut self,
        now: Timestamp,
        group: GroupId,
        through: Slot,
        core: Bytes,
        kv: Kv,
        meta: GroupMeta,
        bytes: Bytes,
        saved: Result<bool, String>,
    ) {
        self.snap_save_in_flight.remove(&group);
        match saved {
            Ok(true) => {
                if self.shard.install_snapshot(now, group, through, core) == Ok(true) {
                    self.applier.install_snapshot(group, through.0, kv, meta.clone());
                    self.update_group_range(group, Some(meta.range.clone()));
                    self.set_group_frozen(group, meta.frozen_for_merge.is_some());
                    self.reconcile_snapshot_lifecycle(now, group, &meta);
                    self.snap_fetches.remove(&group);
                    self.incoming_snap_chunks.remove(&group);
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

    pub(super) fn handle_recommend_compact(&mut self, group: GroupId, through: Slot) {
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

    pub(super) fn handle_snapshot_needed(&mut self, group: GroupId, peer: u32, through: Slot) {
        let now_inst = Instant::now();
        if self.snap_fetches.get(&group).is_none_or(|&(_, t)| now_inst.duration_since(t) >= SNAPSHOT_COOLDOWN)
        {
            self.snap_fetches.insert(group, (peer, now_inst));
            let cid = self.shard.group_wire_cluster_id(group).unwrap_or_else(|| group.to_cluster_id());
            self.peers.send(peer, PeerFrame::GroupSnapshotRequest { cluster_id: cid, slot: through.0 });
        }
    }

    pub(super) fn send_ctrl_or_tx(&self, shard_idx: usize, ev: ShardEv) {
        deliver_shard_ev(&self.ctrl_mailboxes, &self.shard_txs, shard_idx, ev);
    }

    pub(super) fn retire_local_group(&mut self, now: Timestamp, group: GroupId) -> bool {
        if let Some((_, _, reply)) = self.pending_merge_freezes.remove(&group) {
            let _ = reply.send(Err(MultiError::Fenced));
        }
        if let Some(ps) = self.pending_splits.remove(&group) {
            self.release_known_group(ps.child);
            let _ = ps.reply.send(Err(MultiError::Fenced));
        }
        if let Some(reply) = self.pending_merges.remove(&group) {
            let _ = reply.send(Err(MultiError::Fenced));
        }
        if let Some((_, Some(reply))) = self.pending_merge_aborts.remove(&group) {
            let _ = reply.send(Err(MultiError::Fenced));
        }
        if let Some((_, err, Some(reply))) = self.pending_merge_unfreezes.remove(&group) {
            let _ = reply.send(Err(err));
        }
        let absorb_keys: Vec<_> = self.pending_absorbs.keys().copied().filter(|&(g, _)| g == group).collect();
        for key in absorb_keys {
            if let Some(stream) = self.pending_absorbs.remove(&key) {
                self.notify_merge_abort(now, stream.ack_shard, stream.source, MultiError::Fenced);
            }
        }
        let abort_keys: Vec<_> =
            self.pending_target_aborts.keys().copied().filter(|&(g, _)| g == group).collect();
        for key in abort_keys {
            if let Some(pa) = self.pending_target_aborts.remove(&key) {
                self.deliver_merge_abort_decided(now, pa, false, false);
            }
        }
        let keys: Vec<_> = self.pending_reads.keys().copied().filter(|&(g, _)| g == group).collect();
        for key in keys {
            if let Some((_, reply)) = self.pending_reads.remove(&key) {
                let _ = reply.send(Reply::Failed(Failure::Fenced));
            }
        }
        self.applier.remove_group(group);
        self.update_group_range(group, None);
        self.set_group_frozen(group, false);
        self.own_snapshots.remove(&group);
        self.snap_fetches.remove(&group);
        self.incoming_snap_chunks.remove(&group);
        if self.wal.mark_group_removed(group).is_err() {
            self.shard.fence_all(now);
            return false;
        }
        self.io_offload.submit(IoJob::RemoveGroupFiles { group });
        true
    }
}
