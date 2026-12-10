//! Apply-site Split lifecycle handlers and local group retirement for [`ShardWorker`].

use quepaxa::{NodeId, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiError, SplitInit, SplitMarker, balanced_leader_order, shard_for_group,
};
use tokio::sync::oneshot;

use super::ShardEv;
use super::group_config_for;
use super::io_offload::{IoJob, SplitSeedJob};
use super::worker::ShardWorker;
use crate::client::{Failure, Reply};
use crate::kv::Kv;
use crate::multi_apply::{CommitLifecycleEvent, GroupMeta};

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
                CommitLifecycleEvent::MergeFrozen { source, target } => {
                    self.set_group_frozen(source, true);
                    if let Some((_, pending_target, reply)) = self.pending_merge_freezes.remove(&source) {
                        self.start_merge_drain_after_freeze(now, source, target, pending_target, reply);
                    }
                }
                CommitLifecycleEvent::MergeUnfrozen { source } => {
                    self.set_group_frozen(source, false);
                }
                CommitLifecycleEvent::Absorb { target, source, target_meta } => {
                    self.update_group_range(target, Some(target_meta.range));
                    let source_shard = shard_for_group(source, self.num_shards);
                    if source_shard == self.shard_id.0 as usize {
                        self.handle_retire_absorbed_source(now, source);
                    } else {
                        self.send_ctrl_or_tx(source_shard, ShardEv::RetireAbsorbedSource { source });
                    }
                }
            }
        }
    }

    fn build_child_spec(&self, child: GroupId, members: &[NodeId]) -> GroupSpec {
        let mut child_cfg = group_config_for(&self.base_cfg, child);
        child_cfg.members = members.to_vec();
        child_cfg.leader_order = balanced_leader_order(child, members);
        GroupSpec::new(child, child_cfg)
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
        let child_spec = self.build_child_spec(ps.child, &seed.meta.members);
        let child_shard = shard_for_group(ps.child, self.num_shards);
        let marker = match self.shard.take_split_marker(parent, ps.child) {
            Ok(m) => Some(m),
            Err(e) => {
                let _ = ps.reply.send(Err(e));
                return;
            }
        };
        self.known_groups.insert(ps.child);
        self.in_flight_child_splits.insert((parent, ps.child));
        self.io_offload.submit(IoJob::SaveSplitSeed(Box::new(SplitSeedJob {
            target_shard: child_shard,
            now,
            spec: child_spec,
            kv: seed.kv,
            meta: seed.meta,
            marker,
            parent: None,
            parent_group: parent,
            reply: Some(ps.reply),
        })));
    }

    fn finish_follower_split(&mut self, now: Timestamp, parent: GroupId, child: GroupId) {
        if self.known_groups.contains(&child) || self.applier.contains_group(child) {
            let _ = self.applier.take_ready_split(parent, child);
            return;
        }
        let Some(seed) = self.applier.take_ready_split(parent, child) else {
            return;
        };
        self.known_groups.insert(child);
        self.in_flight_child_splits.insert((parent, child));
        let child_spec = self.build_child_spec(child, &seed.meta.members);
        let child_shard = shard_for_group(child, self.num_shards);
        let parent_opt = (child_shard == self.shard_id.0 as usize).then_some(parent);
        self.io_offload.submit(IoJob::SaveSplitSeed(Box::new(SplitSeedJob {
            target_shard: child_shard,
            now,
            spec: child_spec,
            kv: seed.kv,
            meta: seed.meta,
            marker: None,
            parent: parent_opt,
            parent_group: parent,
            reply: None,
        })));
    }

    fn clear_parent_in_flight_split(&mut self, parent: GroupId, child: GroupId, succeeded: bool) {
        let parent_shard = shard_for_group(parent, self.num_shards);
        if parent_shard == self.shard_id.0 as usize {
            self.in_flight_child_splits.remove(&(parent, child));
            if !succeeded {
                self.known_groups.remove(&child);
            }
        } else {
            self.send_ctrl_or_tx(parent_shard, ShardEv::ChildSplitSeedSaved { parent, child, succeeded });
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
        _parent: Option<GroupId>,
        parent_group: GroupId,
        ok: bool,
        reply: Option<oneshot::Sender<Result<(), MultiError>>>,
    ) {
        let (gid, me) = (spec.id, spec.config.id);
        if !ok {
            self.known_groups.remove(&gid);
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
        let mut parent_keep_known = true;
        if res.is_ok() {
            self.known_groups.insert(gid);
            self.applier.register_fresh_group_with_meta(gid, me, kv, meta.clone());
            self.update_group_range(gid, Some(meta.range));
        } else if !matches!(res, Err(MultiError::GroupAlreadyExists(_))) {
            parent_keep_known = false;
            self.known_groups.remove(&gid);
            self.io_offload.submit(IoJob::RemoveGroupFiles { group: gid });
        }
        self.clear_parent_in_flight_split(parent_group, gid, parent_keep_known);
        if let Some(tx) = reply {
            let _ = tx.send(res);
        }
    }

    pub(super) fn send_ctrl_or_tx(&self, shard_idx: usize, ev: ShardEv) {
        if let Some(ctrl) = self.ctrl_mailboxes.get(shard_idx) {
            ctrl.push(ev);
        } else if let Some(tx) = self.shard_txs.get(shard_idx) {
            let _ = tx.try_send(ev);
        }
    }

    pub(super) fn retire_local_group(&mut self, now: Timestamp, group: GroupId) -> bool {
        if let Some((_, _, reply)) = self.pending_merge_freezes.remove(&group) {
            let _ = reply.send(Err(MultiError::Fenced));
        }
        if let Some(ps) = self.pending_splits.remove(&group) {
            let _ = ps.reply.send(Err(MultiError::Fenced));
        }
        if let Some(reply) = self.pending_merges.remove(&group) {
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
        self.incoming_snap_chunks.retain(|&(g, _), _| g != group);
        if self.wal.mark_group_removed(group).is_err() {
            self.shard.fence_all(now);
            return false;
        }
        self.io_offload.submit(IoJob::RemoveGroupFiles { group });
        true
    }
}
