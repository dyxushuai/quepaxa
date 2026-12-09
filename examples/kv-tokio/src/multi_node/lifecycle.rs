//! Durable seed KV persistence and apply-site Split/Merge lifecycle handlers for [`ShardWorker`].

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::Path;

use bytes::Bytes;
use quepaxa::{DropReason, NodeId, ProposalId, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiError, ShardId, SplitInit, SplitMarker, balanced_leader_order, shard_for_group,
};
use tokio::sync::oneshot;

use super::ShardEv;
use super::group_config_for;
use super::io_offload::{IoJob, SplitSeedJob, group_dir, seed_kv_path};
use super::worker::ShardWorker;
use crate::client::{Failure, Reply};
use crate::kv::Kv;
use crate::multi_apply::{CommitLifecycleEvent, GroupMeta, decode_group_snapshot};
use crate::ops::Request;

pub(super) struct PendingSplit {
    pub(super) child: GroupId,
    pub(super) members: Vec<NodeId>,
    pub(super) reply: oneshot::Sender<Result<(), MultiError>>,
}

/// Restored per-group application state loaded from `snapshot.bin` or `seed_kv.bin`.
pub enum RestoredGroupState {
    /// Compacted snapshot at `through` (`applied` floor becomes `through + 1`).
    Snapshot { through: u64, core: Bytes, kv: Kv, meta: GroupMeta, bytes: Bytes },
    /// Pre-compaction `SplitInit::Fresh` seed KV (`applied` starts at `Slot(0)`).
    FreshSeed { kv: Kv, meta: GroupMeta },
}

impl RestoredGroupState {
    #[must_use]
    pub fn meta(&self) -> &GroupMeta {
        match self {
            Self::Snapshot { meta, .. } | Self::FreshSeed { meta, .. } => meta,
        }
    }
}

/// Returns whether `data_dir/groups` contains any persisted snapshot or split seed state.
#[must_use]
pub fn has_any_group_state(data_dir: &Path) -> bool {
    let groups_dir = data_dir.join("groups");
    let Ok(entries) = fs::read_dir(groups_dir) else {
        return false;
    };
    for ent in entries.flatten() {
        let p = ent.path();
        if p.join("snapshot.bin").exists() || p.join("seed_kv.bin").exists() {
            return true;
        }
    }
    false
}

/// Loads either `snapshot.bin` or `seed_kv.bin` for `gid` on startup.
pub fn load_group_state(data_dir: &Path, gid: GroupId) -> io::Result<Option<RestoredGroupState>> {
    let snap_path = group_dir(data_dir, gid).join("snapshot.bin");
    match fs::read(&snap_path) {
        Ok(b) => {
            let bytes = Bytes::from(b);
            let (snap, meta) = decode_group_snapshot(&bytes)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt group snapshot.bin"))?;
            return Ok(Some(RestoredGroupState::Snapshot {
                through: snap.through,
                core: snap.core,
                kv: snap.kv,
                meta,
                bytes,
            }));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }

    let seed_path = seed_kv_path(data_dir, gid);
    match fs::read(&seed_path) {
        Ok(b) => {
            let bytes = Bytes::from(b);
            let (snap, meta) = decode_group_snapshot(&bytes)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt group seed_kv.bin"))?;
            if !snap.core.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "corrupt group seed_kv.bin core payload",
                ));
            }
            Ok(Some(RestoredGroupState::FreshSeed { kv: snap.kv, meta }))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(super) struct OrphanSplitSeed {
    pub(super) group: GroupId,
    pub(super) kv: Kv,
    pub(super) meta: GroupMeta,
}

/// Scans `data_dir/groups` for orphaned `seed_kv.bin` files whose WAL creation crashed before persisting.
pub(super) fn load_orphan_split_seeds(
    data_dir: &Path,
    recovered: &BTreeSet<GroupId>,
    tombstones: &BTreeSet<GroupId>,
) -> io::Result<Vec<OrphanSplitSeed>> {
    let groups_dir = data_dir.join("groups");
    let entries = match fs::read_dir(groups_dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for ent in entries {
        let ent = ent?;
        let Some(name) = ent.file_name().to_str().map(str::to_owned) else { continue };
        let Some(hex) = name.strip_prefix("g-") else { continue };
        let Ok(raw_id) = u64::from_str_radix(hex, 16) else { continue };
        let gid = GroupId(raw_id);
        if recovered.contains(&gid) || tombstones.contains(&gid) {
            continue;
        }
        if !ent.path().join("seed_kv.bin").exists() {
            continue;
        }
        if let Some(RestoredGroupState::FreshSeed { kv, meta }) = load_group_state(data_dir, gid)? {
            out.push(OrphanSplitSeed { group: gid, kv, meta });
        }
    }
    Ok(out)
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
                    if let Some((_, pending_target, reply)) = self.pending_merge_freezes.remove(&source) {
                        self.start_merge_drain_after_freeze(now, source, target, pending_target, reply);
                    }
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
        let (marker, parent_opt) = if child_shard == self.shard_id.0 as usize {
            (None, Some(parent))
        } else {
            match self.shard.take_split_marker(parent, ps.child) {
                Ok(m) => (Some(m), None),
                Err(e) => {
                    let _ = ps.reply.send(Err(e));
                    return;
                }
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
            parent: parent_opt,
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
        parent: Option<GroupId>,
        parent_group: GroupId,
        ok: bool,
        reply: Option<oneshot::Sender<Result<(), MultiError>>>,
    ) {
        let (gid, me) = (spec.id, spec.config.id);
        if !ok {
            self.known_groups.remove(&gid);
            if marker.is_none()
                && let Some(pid) = parent
            {
                let _ = self.shard.cancel_split(pid);
            }
            self.clear_parent_in_flight_split(parent_group, gid, false);
            if let Some(tx) = reply {
                let _ = tx.send(Err(MultiError::Fenced));
            }
            return;
        }
        let res = match marker {
            Some(ref m) => self.shard.complete_split_with_marker(now, m, spec, SplitInit::Fresh),
            None => self.shard.complete_split(now, parent, spec, SplitInit::Fresh),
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

    pub(super) fn handle_merge_group(
        &mut self,
        now: Timestamp,
        source: GroupId,
        target: GroupId,
        reply: oneshot::Sender<Result<(), MultiError>>,
    ) {
        if source == target {
            let _ = reply.send(Err(MultiError::InvalidConfig("merge source and target must differ")));
            return;
        }
        if self.pending_merge_freezes.contains_key(&source) || self.pending_merges.contains_key(&source) {
            let _ = reply.send(Err(MultiError::LifecycleConflict(source)));
            return;
        }
        if !self.shard.contains_group(source) {
            let _ = reply.send(Err(MultiError::UnknownGroup(source)));
            return;
        }
        if let Some(frozen_target) = self.applier.frozen_merge_target(source) {
            self.start_merge_drain_after_freeze(now, source, frozen_target, target, reply);
            return;
        }
        let payload = Bytes::from(Request::MergeFreeze { target: target.0 }.encode());
        match self.shard.propose(now, source, payload) {
            Ok(id) => drop(self.pending_merge_freezes.insert(source, (id, target, reply))),
            Err(e) => drop(reply.send(Err(e))),
        }
    }

    fn start_merge_drain_after_freeze(
        &mut self,
        now: Timestamp,
        source: GroupId,
        frozen_target: GroupId,
        requested_target: GroupId,
        reply: oneshot::Sender<Result<(), MultiError>>,
    ) {
        if frozen_target != requested_target {
            let _ = reply.send(Err(MultiError::LifecycleConflict(source)));
            return;
        }
        match self.shard.begin_merge_drain(now, source, requested_target) {
            Ok(()) => drop(self.pending_merges.insert(source, reply)),
            Err(e) => drop(reply.send(Err(e))),
        }
    }

    pub(super) fn handle_merge_freeze_committed(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        if self.pending_merge_freezes.get(&group).is_some_and(|(fid, _, _)| *fid == id) {
            let (_, target, reply) = self.pending_merge_freezes.remove(&group).expect("checked present");
            match self.applier.frozen_merge_target(group) {
                Some(frozen) => self.start_merge_drain_after_freeze(now, group, frozen, target, reply),
                None => drop(reply.send(Err(MultiError::InvalidLifecycleState(group)))),
            }
        }
    }

    pub(super) fn handle_merge_freeze_dropped(&mut self, group: GroupId, id: ProposalId, reason: DropReason) {
        if self
            .pending_merge_freezes
            .get(&group)
            .is_some_and(|(fid, _, _)| *fid == id || reason == DropReason::Fenced)
        {
            let (_, _, reply) = self.pending_merge_freezes.remove(&group).expect("checked present");
            let err = if reason == DropReason::Fenced {
                MultiError::Fenced
            } else {
                MultiError::InvalidLifecycleState(group)
            };
            let _ = reply.send(Err(err));
        }
    }

    pub(super) fn handle_retire_absorbed_source(&mut self, now: Timestamp, source: GroupId) {
        if self.pending_merges.contains_key(&source) {
            self.complete_merge_remove(now, source);
        } else if self.shard.contains_group(source) || self.applier.contains_group(source) {
            let _ = self.shard.remove_group(source);
            let _ = self.retire_local_group(now, source);
        }
    }

    pub(super) fn notify_merge_abort(&mut self, ack_shard: ShardId, source: GroupId, err: MultiError) {
        if ack_shard == self.shard_id {
            self.abort_merge(source, err);
        } else {
            self.send_ctrl_or_tx(ack_shard.0 as usize, ShardEv::AbortMerge { source, err });
        }
    }

    pub(super) fn handle_merge_drain_ready(&mut self, now: Timestamp, source: GroupId, target: GroupId) {
        let entries = self.applier.export_kv_pairs(source);
        let source_range = self.applier.group_range(source).unwrap_or_default();
        let target_shard = shard_for_group(target, self.num_shards);
        if target_shard == self.shard_id.0 as usize {
            self.handle_propose_absorb(
                now,
                target,
                source,
                source_range.start,
                source_range.end,
                entries,
                self.shard_id,
            );
        } else {
            self.send_ctrl_or_tx(
                target_shard,
                ShardEv::ProposeAbsorb {
                    target,
                    source,
                    source_start: source_range.start,
                    source_end: source_range.end,
                    entries,
                    ack_shard: self.shard_id,
                },
            );
        }
    }

    #[expect(clippy::too_many_arguments, reason = "absorbs source range bounds alongside entries")]
    pub(super) fn handle_propose_absorb(
        &mut self,
        now: Timestamp,
        target: GroupId,
        source: GroupId,
        source_start: Vec<u8>,
        source_end: Option<Vec<u8>>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        ack_shard: ShardId,
    ) {
        let payload =
            Bytes::from(Request::Absorb { source: source.0, source_start, source_end, entries }.encode());
        match self.shard.propose(now, target, payload) {
            Ok(id) => drop(self.pending_absorbs.insert((target, id), (ack_shard, source))),
            Err(err) => self.notify_merge_abort(ack_shard, source, err),
        }
    }

    pub(super) fn complete_merge_remove(&mut self, now: Timestamp, source: GroupId) {
        let mut res = self.shard.complete_merge_remove(source);
        if res.is_ok() && !self.retire_local_group(now, source) {
            res = Err(MultiError::Fenced);
        }
        if let Some(reply) = self.pending_merges.remove(&source) {
            let _ = reply.send(res);
        }
    }

    pub(super) fn abort_merge(&mut self, source: GroupId, err: MultiError) {
        let _ = self.shard.cancel_merge(source);
        if let Some(reply) = self.pending_merges.remove(&source) {
            let _ = reply.send(Err(err));
        }
    }

    pub(super) fn retire_local_group(&mut self, now: Timestamp, group: GroupId) -> bool {
        if let Some((_, _, reply)) = self.pending_merge_freezes.remove(&group) {
            let _ = reply.send(Err(MultiError::Fenced));
        }
        let keys: Vec<_> = self.pending_reads.keys().copied().filter(|&(g, _)| g == group).collect();
        for key in keys {
            if let Some((_, reply)) = self.pending_reads.remove(&key) {
                let _ = reply.send(Reply::Failed(Failure::Fenced));
            }
        }
        self.applier.remove_group(group);
        self.update_group_range(group, None);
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
