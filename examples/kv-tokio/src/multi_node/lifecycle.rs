//! Durable seed KV persistence and apply-site Split/Merge lifecycle handlers for [`ShardWorker`].

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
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
use crate::multi_apply::{
    CommitLifecycleEvent, GroupMeta, decode_group_snapshot, encode_group_snapshot_from_kv,
};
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
    FreshSeed { kv: Kv, meta: GroupMeta, members: Vec<NodeId> },
}

pub(super) fn group_dir(data_dir: &Path, gid: GroupId) -> PathBuf {
    data_dir.join("groups").join(format!("g-{:016x}", gid.0))
}

fn seed_kv_path(data_dir: &Path, gid: GroupId) -> PathBuf {
    group_dir(data_dir, gid).join("seed_kv.bin")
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

fn encode_seed_members(members: &[NodeId]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + members.len() * 4);
    out.extend_from_slice(&(members.len() as u32).to_le_bytes());
    for m in members {
        out.extend_from_slice(&m.0.to_le_bytes());
    }
    out
}

fn decode_seed_members(raw: &[u8]) -> Option<Vec<NodeId>> {
    if raw.is_empty() {
        return Some(Vec::new());
    }
    let count = u32::from_le_bytes(raw.get(0..4)?.try_into().ok()?) as usize;
    if raw.len() != 4 + count.checked_mul(4)? {
        return None;
    }
    let (chunks, rem) = raw[4..].as_chunks::<4>();
    if !rem.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for &chunk in chunks {
        out.push(NodeId(u32::from_le_bytes(chunk)));
    }
    Some(out)
}

/// Atomically persists a `SplitInit::Fresh` child's baseline KV seed and initial range metadata.
pub(super) fn save_fresh_seed(
    data_dir: &Path,
    gid: GroupId,
    kv: &Kv,
    meta: &GroupMeta,
    members: &[NodeId],
) -> io::Result<()> {
    let dir = group_dir(data_dir, gid);
    fs::create_dir_all(&dir)?;
    let tmp = dir.join("seed_kv.tmp");
    let encoded_members = encode_seed_members(members);
    let bytes = encode_group_snapshot_from_kv(0, &encoded_members, kv, meta);
    let mut f = File::create(&tmp)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    fs::rename(&tmp, seed_kv_path(data_dir, gid))?;
    sync_dir(&dir)
}

/// Removes `seed_kv.bin` once a real compacted `snapshot.bin` supersedes it (or group is retired).
pub(super) fn remove_fresh_seed(data_dir: &Path, gid: GroupId) {
    let _ = fs::remove_file(seed_kv_path(data_dir, gid));
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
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
            let members = decode_seed_members(&snap.core)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt seed_kv members"))?;
            Ok(Some(RestoredGroupState::FreshSeed { kv: snap.kv, meta, members }))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(super) struct OrphanSplitSeed {
    pub(super) group: GroupId,
    pub(super) kv: Kv,
    pub(super) meta: GroupMeta,
    pub(super) members: Vec<NodeId>,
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
        if let Some(RestoredGroupState::FreshSeed { kv, meta, members }) = load_group_state(data_dir, gid)? {
            out.push(OrphanSplitSeed { group: gid, kv, meta, members });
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
                CommitLifecycleEvent::Absorb { target, target_meta } => {
                    self.update_group_range(target, Some(target_meta.range));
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
        let Some(seed) = self.applier.take_ready_split(parent, ps.child) else {
            let _ = self.shard.cancel_split(parent);
            let _ = ps.reply.send(Err(MultiError::GroupAlreadyExists(ps.child)));
            return;
        };
        let members = if ps.members.is_empty() { seed.members } else { ps.members };
        let child_spec = self.build_child_spec(ps.child, &members);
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
        let child_spec = self.build_child_spec(child, &seed.members);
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
            self.clear_parent_in_flight_split(parent_group, gid);
            if let Some(tx) = reply {
                let _ = tx.send(Err(MultiError::Fenced));
            }
            return;
        }
        let res = match marker {
            Some(ref m) => self.shard.complete_split_with_marker(now, m, spec, SplitInit::Fresh),
            None => self.shard.complete_split(now, parent, spec, SplitInit::Fresh),
        };
        if res.is_ok() {
            self.applier.register_fresh_group_with_meta(gid, me, kv, meta.clone());
            self.update_group_range(gid, Some(meta.range));
        } else if !matches!(res, Err(MultiError::GroupAlreadyExists(_))) {
            self.known_groups.remove(&gid);
            self.io_offload.submit(IoJob::RemoveGroupFiles { group: gid });
        }
        self.clear_parent_in_flight_split(parent_group, gid);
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

    pub(super) fn handle_merge_drain_ready(&mut self, now: Timestamp, source: GroupId, target: GroupId) {
        let entries = self.applier.export_kv_pairs(source);
        let target_shard = shard_for_group(target, self.num_shards);
        if target_shard == self.shard_id.0 as usize {
            self.handle_propose_absorb(now, target, source, entries, self.shard_id);
        } else {
            self.send_ctrl_or_tx(
                target_shard,
                ShardEv::ProposeAbsorb { target, source, entries, ack_shard: self.shard_id },
            );
        }
    }

    pub(super) fn handle_propose_absorb(
        &mut self,
        now: Timestamp,
        target: GroupId,
        source: GroupId,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        ack_shard: quepaxa_multi::ShardId,
    ) {
        let payload = Bytes::from(Request::Absorb { source: source.0, entries }.encode());
        match self.shard.propose(now, target, payload) {
            Ok(id) => {
                self.pending_absorbs.insert((target, id), (ack_shard, source));
            }
            Err(err) => {
                if ack_shard == self.shard_id {
                    self.abort_merge(source, err);
                } else {
                    self.send_ctrl_or_tx(ack_shard.0 as usize, ShardEv::AbortMerge { source, err });
                }
            }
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
        self.io_offload.submit(IoJob::RemoveGroupFiles { group });
        if self.wal.mark_group_removed(group).is_err() {
            self.shard.fence_all(now);
            return false;
        }
        true
    }
}
