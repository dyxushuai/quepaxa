//! Apply-site Split lifecycle handlers, peer-snapshot lifecycle reconciliation, and local group
//! retirement for [`ShardWorker`].

use bytes::Bytes;
use quepaxa::{NodeId, Replica, Timestamp};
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
            reply,
        })));
    }

    pub(super) fn finish_split(&mut self, now: Timestamp, parent: GroupId, ps: PendingSplit) {
        let Some(mut seed) = self.applier.take_ready_split(parent, ps.child) else {
            let _ = self.shard.cancel_split(parent);
            let _ = ps.reply.send(Err(MultiError::GroupAlreadyExists(ps.child)));
            return;
        };
        if !ps.members.is_empty() {
            seed.meta.members = ps.members;
        }
        let marker = match self.shard.take_split_marker(parent, ps.child) {
            Ok(m) => Some(m),
            Err(e) => {
                let _ = ps.reply.send(Err(e));
                return;
            }
        };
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
        let (gid, me) = (spec.id, spec.config.id);
        if !ok {
            let parent_shard = shard_for_group(parent_group, self.num_shards);
            if parent_shard == self.shard_id.0 as usize {
                let _ = self.shard.fence_group(now, parent_group);
            } else {
                self.send_ctrl_or_tx(parent_shard, ShardEv::FenceGroup { group: parent_group });
            }
            if let Some(tx) = reply {
                let _ = tx.send(Err(MultiError::Fenced));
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
    pub(super) fn reconcile_snapshot_lifecycle(&mut self, now: Timestamp, meta: &GroupMeta) {
        for &src_raw in meta.absorbed_sources.keys() {
            self.dispatch_retire_source(now, GroupId(src_raw));
        }
        let me = self.base_cfg.id;
        for (&child_raw, cs) in &meta.completed_splits {
            let child = GroupId(child_raw);
            if !cs.members.is_empty() && !cs.members.contains(&me) {
                continue;
            }
            if !self.reserve_known_group(child) {
                continue;
            }
            let child_shard = shard_for_group(child, self.num_shards);
            if child_shard == self.shard_id.0 as usize {
                self.handle_ensure_split_child(now, child, cs.range.clone(), cs.members.clone());
            } else {
                self.send_ctrl_or_tx(
                    child_shard,
                    ShardEv::EnsureSplitChild { child, range: cs.range.clone(), members: cs.members.clone() },
                );
            }
        }
    }

    pub(super) fn handle_ensure_split_child(
        &mut self,
        now: Timestamp,
        child: GroupId,
        range: KeyRange,
        members: Vec<NodeId>,
    ) {
        if self.shard.contains_group(child) || self.applier.contains_group(child) {
            return;
        }
        let effective_members = if members.is_empty() { self.base_cfg.members.clone() } else { members };
        let spec = self.build_child_spec(child, &effective_members);
        let me = spec.config.id;
        if self.shard.create_group(now, spec).is_ok() {
            let meta = GroupMeta { range: range.clone(), members: effective_members, ..Default::default() };
            self.applier.register_fresh_group_with_meta(child, me, Kv::default(), meta);
            self.update_group_range(child, Some(range));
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
