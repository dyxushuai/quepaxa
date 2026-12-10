//! Background disk I/O offload for [`super::worker::ShardWorker`] (K8).
//!
//! Moves blocking `std::fs` snapshot, split-seed, range-metadata, and cleanup writes off the
//! latency-sensitive consensus shard threads onto a dedicated background disk worker thread.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use quepaxa::{NodeId, Slot, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, SplitMarker};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::ShardEv;
use super::inbox::CtrlMailbox;
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, encode_group_snapshot_from_kv};
use crate::storage::{SnapshotWriter, create_dir_durably, sync_dir};
use crate::sync::{Arc, Condvar, Mutex, thread};

const RANGE_MAGIC: [u8; 4] = *b"QRNG";
const RANGE_VERSION: u16 = 2;
const META_FLAG_FROZEN: u8 = 1 << 0;
const META_FLAG_MEMBERS: u8 = 1 << 1;

pub(super) struct SplitSeedJob {
    pub(super) target_shard: usize,
    pub(super) now: Timestamp,
    pub(super) spec: GroupSpec,
    pub(super) kv: Kv,
    pub(super) meta: GroupMeta,
    pub(super) marker: Option<SplitMarker>,
    pub(super) parent: Option<GroupId>,
    pub(super) parent_group: GroupId,
    pub(super) reply: Option<oneshot::Sender<Result<(), MultiError>>>,
}

pub(super) enum IoJob {
    SaveCompactSnapshot {
        shard_id: usize,
        group: GroupId,
        through: Slot,
        core: Bytes,
        kv: Kv,
        meta: GroupMeta,
    },
    SavePeerSnapshot {
        shard_id: usize,
        group: GroupId,
        through: Slot,
        core: Bytes,
        kv: Kv,
        meta: GroupMeta,
        bytes: Bytes,
    },
    SaveSplitSeed(Box<SplitSeedJob>),
    RemoveGroupFiles {
        group: GroupId,
    },
    Shutdown,
}

#[derive(Default)]
struct QueueState {
    jobs: VecDeque<IoJob>,
    seeded_through: BTreeMap<GroupId, u64>,
    closed: bool,
}

struct Shared {
    state: Mutex<QueueState>,
    has_work: Condvar,
}

/// Lazy background disk worker thread shared across shards (or owned by a standalone `ShardWorker`).
pub struct IoOffloader {
    data_dir: PathBuf,
    ctrl_mailboxes: Arc<Vec<CtrlMailbox>>,
    shard_txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    shared: Arc<Shared>,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
}

impl std::fmt::Debug for IoOffloader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IoOffloader").field("data_dir", &self.data_dir).finish_non_exhaustive()
    }
}

impl IoOffloader {
    /// Creates a lazy background I/O offloader (thread spawns on first [`Self::submit`]).
    #[must_use]
    pub fn new(
        data_dir: PathBuf,
        ctrl_mailboxes: Arc<Vec<CtrlMailbox>>,
        shard_txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    ) -> Self {
        Self {
            data_dir,
            ctrl_mailboxes,
            shard_txs,
            shared: Arc::new(Shared { state: Mutex::new(QueueState::default()), has_work: Condvar::new() }),
            handle: Mutex::new(None),
        }
    }

    pub(super) fn seed_snapshot(&self, group: GroupId, through: u64) {
        let mut st = self.shared.state.lock().expect("io offload lock poisoned");
        st.seeded_through.entry(group).and_modify(|p| *p = (*p).max(through)).or_insert(through);
    }

    pub(super) fn submit(&self, job: IoJob) {
        self.ensure_started();
        let mut st = self.shared.state.lock().expect("io offload lock poisoned");
        if st.closed {
            return;
        }
        st.jobs.push_back(job);
        self.shared.has_work.notify_one();
    }

    fn ensure_started(&self) {
        let mut guard = self.handle.lock().expect("io offload handle lock poisoned");
        if guard.is_some() {
            return;
        }
        let closed = self.shared.state.lock().expect("io offload lock poisoned").closed;
        if closed {
            return;
        }
        let dir = self.data_dir.clone();
        let ctrls = self.ctrl_mailboxes.clone();
        let txs = self.shard_txs.clone();
        let shared = self.shared.clone();
        *guard = Some(thread::spawn(move || run_worker(dir, ctrls, txs, shared)));
    }

    /// Gracefully drains queued disk offload jobs and joins the background worker thread.
    pub fn shutdown(&self) {
        {
            let mut st = self.shared.state.lock().expect("io offload lock poisoned");
            if !st.closed {
                st.closed = true;
                st.jobs.push_back(IoJob::Shutdown);
                self.shared.has_work.notify_all();
            }
        }
        if let Some(h) = self.handle.lock().expect("io offload handle lock poisoned").take() {
            let _ = h.join();
        }
    }
}

impl Drop for IoOffloader {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn deliver_shard_ev(ctrls: &[CtrlMailbox], txs: &[tmpsc::Sender<ShardEv>], shard_id: usize, ev: ShardEv) {
    if let Some(ctrl) = ctrls.get(shard_id) {
        ctrl.push(ev);
    } else if let Some(tx) = txs.get(shard_id) {
        let _ = tx.try_send(ev);
    }
}

fn run_worker(
    data_dir: PathBuf,
    ctrls: Arc<Vec<CtrlMailbox>>,
    txs: Arc<Vec<tmpsc::Sender<ShardEv>>>,
    shared: Arc<Shared>,
) {
    let mut writers: BTreeMap<GroupId, SnapshotWriter> = BTreeMap::new();
    loop {
        let job = {
            let mut st = shared.state.lock().expect("io offload lock poisoned");
            for (g, t) in std::mem::take(&mut st.seeded_through) {
                writers
                    .entry(g)
                    .or_insert_with(|| SnapshotWriter::with_restored(&group_dir(&data_dir, g), t));
            }
            while st.jobs.is_empty() {
                st = shared.has_work.wait(st).expect("io offload lock poisoned");
            }
            st.jobs.pop_front()
        };
        let Some(job) = job else { continue };
        match job {
            IoJob::Shutdown => return,
            IoJob::SaveCompactSnapshot { shard_id, group, through, core, kv, meta } => {
                let bytes = Bytes::from(encode_group_snapshot_from_kv(through.0, &core, &kv, &meta));
                drop(kv);
                let saved = save_snapshot_file(&mut writers, &data_dir, group, through.0, &bytes)
                    .map_err(|e| e.to_string());
                if matches!(saved, Ok(true)) {
                    remove_fresh_seed(&data_dir, group);
                }
                deliver_shard_ev(
                    &ctrls,
                    &txs,
                    shard_id,
                    ShardEv::SnapshotSaved { group, through, core, bytes, saved },
                );
            }
            IoJob::SavePeerSnapshot { shard_id, group, through, core, kv, meta, bytes } => {
                let saved = save_snapshot_file(&mut writers, &data_dir, group, through.0, &bytes)
                    .map_err(|e| e.to_string());
                if matches!(saved, Ok(true)) {
                    remove_fresh_seed(&data_dir, group);
                }
                deliver_shard_ev(
                    &ctrls,
                    &txs,
                    shard_id,
                    ShardEv::PeerSnapshotSaved { group, through, core, kv, meta, bytes, saved },
                );
            }
            IoJob::SaveSplitSeed(job) => {
                let SplitSeedJob { target_shard, now, spec, kv, meta, marker, parent, parent_group, reply } =
                    *job;
                let ok = save_fresh_seed(&data_dir, spec.id, &kv, &meta).is_ok();
                if !ok {
                    remove_fresh_seed(&data_dir, spec.id);
                }
                deliver_shard_ev(
                    &ctrls,
                    &txs,
                    target_shard,
                    ShardEv::SplitSeedSaved {
                        now,
                        spec: Box::new(spec),
                        kv,
                        meta,
                        marker,
                        parent,
                        parent_group,
                        ok,
                        reply,
                    },
                );
            }
            IoJob::RemoveGroupFiles { group } => {
                writers.remove(&group);
                remove_fresh_seed(&data_dir, group);
                let _ = fs::remove_file(group_dir(&data_dir, group).join("range.bin"));
                let _ = fs::remove_file(group_dir(&data_dir, group).join("snapshot.bin"));
            }
        }
    }
}

pub(super) fn group_dir(data_dir: &Path, gid: GroupId) -> PathBuf {
    data_dir.join("groups").join(format!("g-{:016x}", gid.0))
}

pub(super) fn seed_kv_path(data_dir: &Path, gid: GroupId) -> PathBuf {
    group_dir(data_dir, gid).join("seed_kv.bin")
}

pub(super) fn save_fresh_seed(data_dir: &Path, gid: GroupId, kv: &Kv, meta: &GroupMeta) -> io::Result<()> {
    let dir = group_dir(data_dir, gid);
    create_dir_durably(&dir)?;
    let tmp = dir.join("seed_kv.tmp");
    let bytes = encode_group_snapshot_from_kv(0, &[], kv, meta);
    let mut f = File::create(&tmp)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    fs::rename(&tmp, seed_kv_path(data_dir, gid))?;
    sync_dir(&dir)
}

pub(super) fn remove_fresh_seed(data_dir: &Path, gid: GroupId) {
    let _ = fs::remove_file(seed_kv_path(data_dir, gid));
}

fn save_snapshot_file(
    writers: &mut BTreeMap<GroupId, SnapshotWriter>,
    data_dir: &Path,
    group: GroupId,
    through: u64,
    data: &[u8],
) -> io::Result<bool> {
    let dir = group_dir(data_dir, group);
    crate::wal::recovery::create_dir_durably(&dir)?;
    writers.entry(group).or_insert_with(|| SnapshotWriter::new(&dir)).save(through, data)
}

/// Encodes `GroupMeta` into a CRC32C-checksummed byte vector for atomic storage inside `QMSN`.
#[must_use]
pub fn encode_group_meta(meta: &GroupMeta) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&RANGE_MAGIC);
    buf.extend_from_slice(&RANGE_VERSION.to_le_bytes());
    let has_end = u8::from(meta.range.end.is_some());
    let flags = (u8::from(meta.frozen_for_merge.is_some()) * META_FLAG_FROZEN)
        | (u8::from(!meta.members.is_empty()) * META_FLAG_MEMBERS);
    buf.push(has_end);
    buf.push(flags);
    buf.extend_from_slice(&(meta.range.start.len() as u32).to_le_bytes());
    buf.extend_from_slice(&meta.range.start);
    if let Some(end) = &meta.range.end {
        buf.extend_from_slice(&(end.len() as u32).to_le_bytes());
        buf.extend_from_slice(end);
    } else {
        buf.extend_from_slice(&0u32.to_le_bytes());
    }
    buf.extend_from_slice(&(meta.completed_splits.len() as u32).to_le_bytes());
    for (&id, &slot) in &meta.completed_splits {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&slot.to_le_bytes());
    }
    buf.extend_from_slice(&(meta.absorbed_sources.len() as u32).to_le_bytes());
    for (&id, &slot) in &meta.absorbed_sources {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&slot.to_le_bytes());
    }
    if let Some(target) = meta.frozen_for_merge {
        buf.extend_from_slice(&target.to_le_bytes());
    }
    if !meta.members.is_empty() {
        buf.extend_from_slice(&(meta.members.len() as u32).to_le_bytes());
        for m in &meta.members {
            buf.extend_from_slice(&m.0.to_le_bytes());
        }
    }
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf
}

/// Decodes a CRC32C-checksummed `GroupMeta` payload produced by [`encode_group_meta`].
#[must_use]
pub fn decode_group_meta(bytes: &[u8]) -> Option<GroupMeta> {
    if bytes.len() < 16 {
        return None;
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    let expected_crc = u32::from_le_bytes(crc_bytes.try_into().ok()?);
    if crc32c::crc32c(body) != expected_crc {
        return None;
    }
    if body.get(0..4)? != RANGE_MAGIC || u16::from_le_bytes(body.get(4..6)?.try_into().ok()?) != RANGE_VERSION
    {
        return None;
    }
    let has_end = *body.get(6)? != 0;
    let flags = *body.get(7)?;
    if (flags & !(META_FLAG_FROZEN | META_FLAG_MEMBERS)) != 0 {
        return None;
    }
    let mut pos = 8usize;
    let take_u32 = |pos: &mut usize| -> Option<u32> {
        let s = body.get(*pos..pos.checked_add(4)?)?;
        *pos += 4;
        Some(u32::from_le_bytes(s.try_into().ok()?))
    };
    let take_u64 = |pos: &mut usize| -> Option<u64> {
        let s = body.get(*pos..pos.checked_add(8)?)?;
        *pos += 8;
        Some(u64::from_le_bytes(s.try_into().ok()?))
    };
    let start_len = take_u32(&mut pos)? as usize;
    let start = body.get(pos..pos.checked_add(start_len)?)?.to_vec();
    pos += start_len;
    let end_len = take_u32(&mut pos)? as usize;
    let end_bytes = body.get(pos..pos.checked_add(end_len)?)?.to_vec();
    pos += end_len;
    let end = has_end.then_some(end_bytes);

    let split_count = take_u32(&mut pos)? as usize;
    if split_count > body.len().saturating_sub(pos) / 16 {
        return None;
    }
    let mut completed_splits = BTreeMap::new();
    for _ in 0..split_count {
        let id = take_u64(&mut pos)?;
        let slot = take_u64(&mut pos)?;
        completed_splits.insert(id, slot);
    }
    let absorb_count = take_u32(&mut pos)? as usize;
    if absorb_count > body.len().saturating_sub(pos) / 16 {
        return None;
    }
    let mut absorbed_sources = BTreeMap::new();
    for _ in 0..absorb_count {
        let id = take_u64(&mut pos)?;
        let slot = take_u64(&mut pos)?;
        absorbed_sources.insert(id, slot);
    }
    let frozen_for_merge = if (flags & META_FLAG_FROZEN) != 0 { Some(take_u64(&mut pos)?) } else { None };
    let members = if (flags & META_FLAG_MEMBERS) != 0 {
        let count = take_u32(&mut pos)? as usize;
        if count > body.len().saturating_sub(pos) / 4 {
            return None;
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(NodeId(take_u32(&mut pos)?));
        }
        out
    } else {
        Vec::new()
    };
    if pos != body.len() {
        return None;
    }
    Some(GroupMeta {
        range: crate::multi_apply::KeyRange { start, end },
        completed_splits,
        absorbed_sources,
        frozen_for_merge,
        members,
    })
}
