//! Background disk I/O offload for [`super::worker::ShardWorker`] (K8).
//!
//! Moves blocking `std::fs` snapshot, split-seed, range-metadata, and cleanup writes off the
//! latency-sensitive consensus shard threads onto a dedicated background disk worker thread.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use quepaxa::{Slot, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, SplitMarker};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::ShardEv;
use super::inbox::CtrlMailbox;
use super::recovery::{RestoredGroupState, complete_genesis_manifest, load_group_state};
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, encode_group_snapshot_from_kv};
use crate::peer_io::MAX_SNAPSHOT_REASSEMBLY_BYTES;
use crate::storage::SnapshotWriter;
use crate::sync::{Arc, Condvar, Mutex, thread};
use crate::wal::fsutil::{create_dir_durably, write_file_atomic};

pub(super) struct SplitSeedJob {
    pub(super) target_shard: usize,
    pub(super) now: Timestamp,
    pub(super) spec: GroupSpec,
    pub(super) kv: Kv,
    pub(super) meta: GroupMeta,
    pub(super) marker: Option<SplitMarker>,
    pub(super) parent_group: GroupId,
    pub(super) fence_parent_on_err: bool,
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
    CompleteGenesisManifest {
        initial_groups: u64,
    },
    RemoveGroupFiles {
        group: GroupId,
    },
    Shutdown,
}

#[derive(Default)]
struct QueueState {
    jobs: VecDeque<IoJob>,
    seeded_through: BTreeMap<GroupId, u64>,
    max_snapshot_bytes: usize,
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
            shared: Arc::new(Shared {
                state: Mutex::new(QueueState {
                    max_snapshot_bytes: MAX_SNAPSHOT_REASSEMBLY_BYTES,
                    ..QueueState::default()
                }),
                has_work: Condvar::new(),
            }),
            handle: Mutex::new(None),
        }
    }

    /// Overrides the maximum persisted snapshot byte budget (defaults to `MAX_SNAPSHOT_REASSEMBLY_BYTES`).
    #[cfg(all(test, not(feature = "shuttle")))]
    pub(super) fn set_max_snapshot_bytes(&self, max_bytes: usize) {
        self.shared.state.lock().expect("io offload lock poisoned").max_snapshot_bytes = max_bytes;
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

pub(super) fn deliver_shard_ev(
    ctrls: &[CtrlMailbox],
    txs: &[tmpsc::Sender<ShardEv>],
    shard_id: usize,
    ev: ShardEv,
) {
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
        let (job, max_snap_bytes) = {
            let mut st = shared.state.lock().expect("io offload lock poisoned");
            for (g, t) in std::mem::take(&mut st.seeded_through) {
                writers
                    .entry(g)
                    .or_insert_with(|| SnapshotWriter::with_restored(&group_dir(&data_dir, g), t));
            }
            while st.jobs.is_empty() {
                st = shared.has_work.wait(st).expect("io offload lock poisoned");
            }
            (st.jobs.pop_front(), st.max_snapshot_bytes)
        };
        let Some(job) = job else { continue };
        match job {
            IoJob::Shutdown => return,
            IoJob::SaveCompactSnapshot { shard_id, group, through, core, kv, meta } => {
                let bytes = Bytes::from(encode_group_snapshot_from_kv(through.0, &core, &kv, &meta));
                drop(kv);
                let saved = if bytes.len() > max_snap_bytes {
                    eprintln!(
                        "kv-tokio: skipping compaction snapshot for group {group:?} at slot {}: {} bytes exceeds max_snapshot_bytes ({max_snap_bytes})",
                        through.0,
                        bytes.len()
                    );
                    Ok(false)
                } else {
                    save_snapshot_file(&mut writers, &data_dir, group, through.0, &bytes)
                        .map_err(|e| e.to_string())
                };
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
                let SplitSeedJob {
                    target_shard,
                    now,
                    spec,
                    kv,
                    meta,
                    marker,
                    parent_group,
                    fence_parent_on_err,
                    reply,
                } = *job;
                let save_res = if fence_parent_on_err {
                    save_fresh_seed(&data_dir, spec.id, &kv, &meta)
                } else {
                    save_catchup_seed(&data_dir, spec.id, &kv, &meta)
                };
                let ok = save_res.is_ok();
                if let Err(ref e) = save_res
                    && e.kind() != io::ErrorKind::AlreadyExists
                {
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
                        parent_group,
                        fence_parent_on_err,
                        ok,
                        reply,
                    },
                );
            }
            IoJob::CompleteGenesisManifest { initial_groups } => {
                let _ = complete_genesis_manifest(&data_dir, initial_groups);
            }
            IoJob::RemoveGroupFiles { group } => {
                writers.remove(&group);
                remove_group_files(&data_dir, group);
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
    if dir.join("seed_kv.bin").exists() || dir.join("snapshot.bin").exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to overwrite existing group seed or snapshot",
        ));
    }
    create_dir_durably(&dir)?;
    let bytes = encode_group_snapshot_from_kv(0, &[], kv, meta);
    write_file_atomic(&dir, "seed_kv.tmp", "seed_kv.bin", &bytes)
}

/// Idempotently persists a catch-up split child's `seed_kv.bin` if absent; fails closed if
/// `snapshot.bin` exists without WAL or an existing `seed_kv.bin` is corrupt.
pub(super) fn save_catchup_seed(data_dir: &Path, gid: GroupId, kv: &Kv, meta: &GroupMeta) -> io::Result<()> {
    let dir = group_dir(data_dir, gid);
    if dir.join("snapshot.bin").exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to overwrite existing group snapshot",
        ));
    }
    if dir.join("seed_kv.bin").exists() {
        return match load_group_state(data_dir, gid)? {
            Some(RestoredGroupState::FreshSeed { .. }) => Ok(()),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected group seed state")),
        };
    }
    create_dir_durably(&dir)?;
    let bytes = encode_group_snapshot_from_kv(0, &[], kv, meta);
    write_file_atomic(&dir, "seed_kv.tmp", "seed_kv.bin", &bytes)
}

pub(super) fn remove_group_files(data_dir: &Path, gid: GroupId) {
    remove_fresh_seed(data_dir, gid);
    let _ = fs::remove_file(group_dir(data_dir, gid).join("range.bin"));
    let _ = fs::remove_file(group_dir(data_dir, gid).join("snapshot.bin"));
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
    create_dir_durably(&dir)?;
    writers.entry(group).or_insert_with(|| SnapshotWriter::new(&dir)).save(through, data)
}
