//! Durable seed KV persistence and apply-site Split/Merge lifecycle handlers for [`ShardWorker`].

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use quepaxa::{NodeId, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, SplitInit, balanced_leader_order, shard_for_group};
use tokio::sync::oneshot;

use super::worker::ShardWorker;
use super::{ShardEv, group_config_for};
use crate::kv::Kv;
use crate::storage::{decode_snapshot, encode_snapshot};

pub(super) struct PendingSplit {
    pub(super) child: GroupId,
    pub(super) split_key: Vec<u8>,
    pub(super) members: Vec<NodeId>,
    pub(super) reply: oneshot::Sender<Result<(), MultiError>>,
}

/// Restored per-group application state loaded from `snapshot.bin` or `seed_kv.bin`.
pub enum RestoredGroupState {
    /// Compacted snapshot at `through` (`applied` floor becomes `through + 1`).
    Snapshot { through: u64, core: Bytes, kv: Kv, bytes: Bytes },
    /// Pre-compaction `SplitInit::Fresh` seed KV (`applied` starts at `Slot(0)`).
    FreshSeed { kv: Kv },
}

pub(super) fn group_dir(data_dir: &Path, gid: GroupId) -> PathBuf {
    data_dir.join("groups").join(format!("g-{:016x}", gid.0))
}

fn seed_kv_path(data_dir: &Path, gid: GroupId) -> PathBuf {
    group_dir(data_dir, gid).join("seed_kv.bin")
}

/// Atomically persists a `SplitInit::Fresh` child's baseline KV seed so restarts before
/// compaction replay `Slot(0)..` on top of it.
pub(super) fn save_fresh_seed(data_dir: &Path, gid: GroupId, kv: &Kv) -> io::Result<()> {
    let dir = group_dir(data_dir, gid);
    fs::create_dir_all(&dir)?;
    let tmp = dir.join("seed_kv.tmp");
    let bytes = encode_snapshot(0, &[], kv);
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
            let snap = decode_snapshot(&bytes)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt group snapshot.bin"))?;
            return Ok(Some(RestoredGroupState::Snapshot {
                through: snap.through,
                core: snap.core,
                kv: snap.kv,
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
            let snap = decode_snapshot(&bytes)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt group seed_kv.bin"))?;
            Ok(Some(RestoredGroupState::FreshSeed { kv: snap.kv }))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

impl ShardWorker {
    pub(super) fn finish_split(&mut self, now: Timestamp, parent: GroupId, ps: PendingSplit) {
        let Some(child_kv) = self.applier.split_kv(parent, &ps.split_key) else {
            let _ = ps.reply.send(Err(MultiError::UnknownGroup(parent)));
            return;
        };
        let mut child_cfg = group_config_for(&self.base_cfg, ps.child);
        child_cfg.members = ps.members.clone();
        child_cfg.leader_order = balanced_leader_order(ps.child, &ps.members);
        let child_spec = GroupSpec::new(ps.child, child_cfg);
        let child_shard = shard_for_group(ps.child, self.num_shards);
        if child_shard == self.shard_id.0 as usize {
            if save_fresh_seed(&self.data_dir, ps.child, &child_kv).is_err() {
                let _ = self.shard.cancel_split(parent);
                let _ = ps.reply.send(Err(MultiError::Fenced));
                return;
            }
            let res = self.shard.complete_split(now, Some(parent), child_spec, SplitInit::Fresh);
            if res.is_ok() {
                self.applier.register_fresh_group(ps.child, self.base_cfg.id, child_kv);
            } else {
                remove_fresh_seed(&self.data_dir, ps.child);
            }
            let _ = ps.reply.send(res);
        } else {
            let _ = self.shard.cancel_split(parent);
            let ev = ShardEv::CreateSplitChild { spec: child_spec, kv: child_kv, reply: Some(ps.reply) };
            self.send_ctrl_or_tx(child_shard, ev);
        }
    }

    pub(super) fn handle_create_split_child(
        &mut self,
        now: Timestamp,
        spec: GroupSpec,
        kv: Kv,
        reply: Option<oneshot::Sender<Result<(), MultiError>>>,
    ) {
        let (gid, me) = (spec.id, spec.config.id);
        if save_fresh_seed(&self.data_dir, gid, &kv).is_err() {
            if let Some(tx) = reply {
                let _ = tx.send(Err(MultiError::Fenced));
            }
            return;
        }
        let res = self.shard.complete_split(now, None, spec, SplitInit::Fresh);
        if res.is_ok() {
            self.applier.register_fresh_group(gid, me, kv);
        } else {
            remove_fresh_seed(&self.data_dir, gid);
        }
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

    pub(super) fn handle_merge_drain_ready(&mut self, source: GroupId, target: GroupId) {
        let entries = self.applier.export_entries(source);
        let target_shard = shard_for_group(target, self.num_shards);
        if target_shard == self.shard_id.0 as usize {
            self.applier.import_entries(target, entries);
            self.complete_merge_remove(source);
        } else {
            self.send_ctrl_or_tx(
                target_shard,
                ShardEv::InstallMergedKv { target, entries, ack_shard: self.shard_id, source },
            );
        }
    }

    pub(super) fn complete_merge_remove(&mut self, source: GroupId) {
        let res = self.shard.complete_merge_remove(source);
        if res.is_ok() {
            let _ = self.wal.mark_group_removed(source);
            self.applier.remove_group(source);
            self.own_snapshots.remove(&source);
            self.snap_fetches.remove(&source);
            remove_fresh_seed(&self.data_dir, source);
        }
        if let Some(reply) = self.pending_merges.remove(&source) {
            let _ = reply.send(res);
        }
    }
}
