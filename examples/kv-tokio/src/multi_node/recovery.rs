//! Disk recovery helpers for per-group snapshots, pre-compaction split seeds, and genesis manifest.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use quepaxa::Timestamp;
use quepaxa_multi::{BatchPersistId, GroupId, PersistBatch};

use super::io_offload::{IoJob, group_dir, seed_kv_path};
use super::worker::ShardWorker;
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, decode_group_snapshot};
use crate::sync::Mutex;
use crate::wal::fsutil::{create_dir_durably, write_file_atomic};

const GENESIS_MANIFEST_MAGIC: [u8; 4] = *b"QGEN";
const GENESIS_MANIFEST_VERSION: u16 = 1;
const GENESIS_FLAG_IN_PROGRESS: u16 = 0;
const GENESIS_FLAG_COMPLETE: u16 = 1;
const GENESIS_MANIFEST_FILE: &str = "genesis_manifest.bin";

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

pub(super) fn genesis_manifest_path(data_dir: &Path) -> PathBuf {
    data_dir.join(GENESIS_MANIFEST_FILE)
}

fn write_genesis_manifest(data_dir: &Path, initial_groups: u64, flags: u16) -> io::Result<()> {
    create_dir_durably(data_dir)?;
    let mut buf = Vec::with_capacity(20);
    buf.extend_from_slice(&GENESIS_MANIFEST_MAGIC);
    buf.extend_from_slice(&GENESIS_MANIFEST_VERSION.to_le_bytes());
    buf.extend_from_slice(&flags.to_le_bytes());
    buf.extend_from_slice(&initial_groups.to_le_bytes());
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    write_file_atomic(data_dir, "genesis_manifest.tmp", GENESIS_MANIFEST_FILE, &buf)
}

/// Durably persists the `--bootstrap` initial group count (`QGEN` v1 + `GENESIS_FLAG_IN_PROGRESS`)
/// so a crash mid-bootstrap recovers all `1..=initial_groups` instead of silently dropping unpersisted groups.
pub(super) fn save_genesis_manifest(data_dir: &Path, initial_groups: u64) -> io::Result<()> {
    write_genesis_manifest(data_dir, initial_groups, GENESIS_FLAG_IN_PROGRESS)
}

/// Atomically marks `genesis_manifest.bin` complete (`GENESIS_FLAG_COMPLETE`) once all
/// initial groups have persisted at least one WAL batch, preventing future empty-WAL amnesia.
pub(super) fn complete_genesis_manifest(data_dir: &Path, initial_groups: u64) -> io::Result<()> {
    write_genesis_manifest(data_dir, initial_groups, GENESIS_FLAG_COMPLETE)
}

/// Loads and verifies `genesis_manifest.bin`, returning `Ok(Some(n))` only while bootstrap is
/// in progress (`flags == 0`), `Ok(None)` when complete (`flags == 1`) or absent, or `InvalidData` if corrupt.
pub(super) fn load_genesis_manifest(data_dir: &Path) -> io::Result<Option<u64>> {
    let path = genesis_manifest_path(data_dir);
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if bytes.len() != 20 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "corrupt genesis_manifest.bin length"));
    }
    let (body, crc_bytes) = bytes.split_at(16);
    let expected = u32::from_le_bytes(crc_bytes.try_into().expect("4 bytes"));
    if crc32c::crc32c(body) != expected {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "corrupt genesis_manifest.bin crc"));
    }
    let version = u16::from_le_bytes(body[4..6].try_into().expect("2 bytes"));
    let flags = u16::from_le_bytes(body[6..8].try_into().expect("2 bytes"));
    if body[0..4] != GENESIS_MANIFEST_MAGIC || version != GENESIS_MANIFEST_VERSION {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "corrupt genesis_manifest.bin header"));
    }
    let initial_groups = u64::from_le_bytes(body[8..16].try_into().expect("8 bytes"));
    match flags {
        GENESIS_FLAG_IN_PROGRESS => Ok(Some(initial_groups)),
        GENESIS_FLAG_COMPLETE => Ok(None),
        _ => Err(io::Error::new(io::ErrorKind::InvalidData, "corrupt genesis_manifest.bin flags")),
    }
}

/// Returns whether `data_dir/groups` contains any persisted `snapshot.bin` or `seed_kv.bin`.
#[must_use]
pub(super) fn has_group_files(data_dir: &Path) -> bool {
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

/// Returns whether `data_dir` contains any persisted genesis manifest, snapshot, or split seed state.
#[must_use]
pub fn has_any_group_state(data_dir: &Path) -> bool {
    genesis_manifest_path(data_dir).exists() || has_group_files(data_dir)
}

/// Tracks cross-shard startup WAL persistence of `1..=initial_groups` before sealing `QGEN` (`flags = 1`).
pub(super) struct GenesisTracker {
    initial_groups: u64,
    pending: Mutex<BTreeSet<GroupId>>,
}

impl GenesisTracker {
    pub(super) fn new(initial_groups: u64, pending: BTreeSet<GroupId>) -> Self {
        Self { initial_groups, pending: Mutex::new(pending) }
    }

    pub(super) fn filter_batch(&self, batch: &PersistBatch) -> Vec<GroupId> {
        let gids: Vec<GroupId> =
            batch.groups.iter().map(|g| g.group).filter(|g| g.0 >= 1 && g.0 <= self.initial_groups).collect();
        if gids.is_empty() {
            return gids;
        }
        let guard = self.pending.lock().expect("genesis lock poisoned");
        gids.into_iter().filter(|g| guard.contains(g)).collect()
    }

    pub(super) fn mark_persisted(&self, gids: &[GroupId]) -> Option<u64> {
        let mut guard = self.pending.lock().expect("genesis lock poisoned");
        if guard.is_empty() {
            return None;
        }
        for g in gids {
            guard.remove(g);
        }
        guard.is_empty().then_some(self.initial_groups)
    }

    pub(super) fn is_done(&self) -> bool {
        self.pending.lock().expect("genesis lock poisoned").is_empty()
    }
}

impl ShardWorker {
    pub(super) fn submit_wal_persist_batch(&mut self, now: Timestamp, batch: PersistBatch) {
        let bid = batch.id;
        let genesis_gids = match &self.genesis_tracker {
            Some(gt) if gt.is_done() => {
                self.genesis_tracker = None;
                self.pending_genesis_batches.clear();
                Vec::new()
            }
            Some(gt) => gt.filter_batch(&batch),
            None => Vec::new(),
        };
        if self.wal.submit_batch(self.shard_id, batch).is_err() {
            let _ = self.shard.handle_storage_failed(now, bid);
        } else if !genesis_gids.is_empty() {
            self.pending_genesis_batches.insert(bid, genesis_gids);
        }
    }

    pub(super) fn note_genesis_batch_persisted(&mut self, bid: BatchPersistId) {
        if let Some(gids) = self.pending_genesis_batches.remove(&bid)
            && let Some(gt) = &self.genesis_tracker
        {
            if let Some(initial_groups) = gt.mark_persisted(&gids) {
                self.io_offload.submit(IoJob::CompleteGenesisManifest { initial_groups });
            }
            if gt.is_done() {
                self.genesis_tracker = None;
                self.pending_genesis_batches.clear();
            }
        }
    }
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
