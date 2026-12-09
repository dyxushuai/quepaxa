//! Targeted unit tests for `ShardWorker` `GroupRetired` ordering and WAL tombstone fencing (K4, K14).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use quepaxa::{Config, NodeId, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::inbox::WalMailbox;
use super::snapshot_coord::SnapshotCoordinator;
use super::worker::ShardWorker;
use crate::client::{Cmd, Failure, Reply};
use crate::multi_apply::MultiApplier;
use crate::ops::RangeReq;
use crate::peer_io::Peers;
use crate::sync::Arc;
use crate::wal::{WalConfig, WalEngine};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-mn-audit-{tag}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn k4_and_k14_retire_local_group_orders_removal_clears_reads_and_fences_on_wal_error() {
    let dir = TempDir::new("k4-k14");
    let mut wcfg = WalConfig::new(dir.0.join("wal"));
    wcfg.prefer_io_uring = false;
    let (wal, _) = WalEngine::open(wcfg, |_, _, _| {}).unwrap();

    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut cfg1 = Config::new(GroupId(1).to_cluster_id(), NodeId(0), vec![NodeId(0)], [1; 32]);
    cfg1.probe_peer_rtt = false;
    let mut cfg2 = Config::new(GroupId(2).to_cluster_id(), NodeId(0), vec![NodeId(0)], [2; 32]);
    cfg2.probe_peer_rtt = false;
    shard.create_group(Timestamp(0), GroupSpec::new(GroupId(1), cfg1.clone())).unwrap();
    shard.create_group(Timestamp(0), GroupSpec::new(GroupId(2), cfg2)).unwrap();

    let mut applier = MultiApplier::new();
    applier.register_group(GroupId(1), NodeId(0), None);
    applier.register_group(GroupId(2), NodeId(0), None);

    let (tx, _rx) = tmpsc::channel(16);
    let mut worker = ShardWorker::new(
        ShardId(0),
        1,
        shard,
        applier,
        wal.clone(),
        WalMailbox::default(),
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        Arc::new(vec![tx]),
        dir.0.clone(),
        cfg1,
    );

    // Queue a pending linearizable read on GroupId(2), then shut down WAL so mark_group_removed fails.
    let (read_tx, mut read_rx) = oneshot::channel();
    worker.step(super::ShardEv::Client {
        group: GroupId(2),
        cmd: Cmd::Read { range: RangeReq::key(b"k"), linearizable: true },
        reply: read_tx,
    });
    wal.shutdown();

    // Remove GroupId(2) first, then retire locally; `mark_group_removed` fails -> fences whole shard!
    let _ = worker.shard.remove_group(GroupId(2));
    assert!(!worker.retire_local_group(Timestamp(1_000_000), GroupId(2)));

    // 1. K4: applier removed GroupId(2) BEFORE mark_group_removed ran.
    assert!(!worker.applier.contains_group(GroupId(2)));
    // 2. K14: pending read was resolved with Failure::Fenced instead of hanging.
    let reply = read_rx.try_recv().expect("pending_read must resolve on GroupRetired");
    assert!(matches!(reply, Reply::Failed(Failure::Fenced)));
    // 3. K4: failed mark_group_removed fenced the entire shard (`GroupId(1)` refuses writes!).
    let res = worker.shard.propose(Timestamp(2_000_000), GroupId(1), bytes::Bytes::from_static(b"x"));
    assert!(matches!(res, Err(MultiError::Fenced)));
    std::thread::sleep(Duration::from_millis(5));
}

#[test]
fn io_offloader_snapshot_writer_is_monotonic_across_queued_jobs() {
    let dir = TempDir::new("io-offload-mono");
    let (tx, mut rx) = tmpsc::channel(8);
    let offload =
        super::io_offload::IoOffloader::new(dir.0.clone(), Arc::new(Vec::new()), Arc::new(vec![tx]));
    let core = bytes::Bytes::from_static(b"core");
    let meta = crate::multi_apply::GroupMeta::default();
    let gid = GroupId(9);

    offload.submit(super::io_offload::IoJob::SavePeerSnapshot {
        shard_id: 0,
        group: gid,
        through: quepaxa::Slot(100),
        core: core.clone(),
        kv: crate::kv::Kv::default(),
        meta: meta.clone(),
        bytes: bytes::Bytes::from_static(b"snap-100"),
    });
    offload.submit(super::io_offload::IoJob::SaveCompactSnapshot {
        shard_id: 0,
        group: gid,
        through: quepaxa::Slot(50),
        core,
        kv: crate::kv::Kv::default(),
        meta,
    });
    offload.shutdown();

    let ev1 = rx.try_recv().expect("peer snapshot event");
    let ev2 = rx.try_recv().expect("compact snapshot event");
    assert!(matches!(
        ev1,
        super::ShardEv::PeerSnapshotSaved { through: quepaxa::Slot(100), saved: Ok(true), .. }
    ));
    assert!(matches!(
        ev2,
        super::ShardEv::SnapshotSaved { through: quepaxa::Slot(50), saved: Ok(false), .. }
    ));
    let on_disk = std::fs::read(super::lifecycle::group_dir(&dir.0, gid).join("snapshot.bin"))
        .expect("snapshot on disk");
    assert_eq!(on_disk, b"snap-100");
}
