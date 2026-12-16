//! Disk recovery helpers for per-group snapshots and pre-compaction split seeds.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::Path;

use bytes::Bytes;
use quepaxa_multi::GroupId;

use super::io_offload::{group_dir, seed_kv_path};
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, decode_group_snapshot};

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
