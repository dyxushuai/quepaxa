//! Wave 4B regression tests covering P0 #1–4, P1 #6–8, P1 #11, and P2 #14.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Action, Config, Entry, Input, NodeId, ProposalId, Replica, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId, SnapshotBudgetConfig,
    SnapshotRequest,
};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::inbox::WalMailbox;
use super::io_offload::{IoJob, IoOffloader, save_fresh_seed, seed_kv_path};
use super::recovery::{genesis_manifest_path, load_genesis_manifest, save_genesis_manifest};
use super::worker::ShardWorker;
use super::{MultiNodeConfig, ShardEv, SnapshotCoordinator, group_config_for, start_multi_node};
use crate::client::{Cmd, Failure, Reply, line};
use crate::kv::Kv;
use crate::multi_apply::{CompletedSplit, GroupMeta, KeyRange, MultiApplier};
use crate::ops::{Applied, Request, Response};
use crate::peer_io::Peers;
use crate::sync::{Arc, Mutex};
use crate::wal::{WalConfig, WalEngine};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "quepaxa-w4b-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn entry(id: u64, req: &Request) -> Entry {
    Entry::new(NodeId(0), 1, ProposalId(id), Bytes::from(req.encode()))
}

fn drive_replica(r: &mut Replica, ts: u64) {
    let mut out = Vec::new();
    loop {
        out.clear();
        r.poll_actions(&mut out);
        let mut progressed = false;
        for a in out.drain(..) {
            if let Action::Persist { id, .. } = a {
                r.handle(Timestamp(ts), Input::Persisted(id)).unwrap();
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
}

fn make_worker(dir: &std::path::Path, groups: &[(GroupId, KeyRange)]) -> (ShardWorker, WalEngine) {
    let mb = WalMailbox::default();
    let mb_cb = mb.clone();
    let mut wcfg = WalConfig::new(dir.join("wal"));
    wcfg.prefer_io_uring = false;
    let (wal, _) = WalEngine::open(wcfg, move |_, bid, ok| mb_cb.push(bid, ok)).unwrap();
    let base_cfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut applier = MultiApplier::new();
    let ranges = Arc::new(Mutex::new(BTreeMap::new()));
    let known = Arc::new(Mutex::new(BTreeSet::new()));
    for (gid, range) in groups {
        let gcfg = group_config_for(&base_cfg, *gid);
        shard.create_group(Timestamp(0), GroupSpec::new(*gid, gcfg)).unwrap();
        applier.register_group_with_meta(
            *gid,
            NodeId(0),
            None,
            GroupMeta { range: range.clone(), ..Default::default() },
        );
        ranges.lock().unwrap().insert(*gid, range.clone());
        known.lock().unwrap().insert(*gid);
    }
    let (tx, _rx) = tmpsc::channel(32);
    let mut worker = ShardWorker::new(
        ShardId(0),
        1,
        shard,
        applier,
        wal.clone(),
        mb,
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(SnapshotBudgetConfig::default())),
        Arc::new(vec![tx]),
        dir.to_path_buf(),
        base_cfg,
    );
    worker.set_group_ranges(ranges);
    worker.set_known_groups(known);
    worker.set_frozen_groups(Arc::new(Mutex::new(BTreeSet::new())));
    (worker, wal)
}

#[test]
fn p0_1_merge_abort_fences_late_absorb_and_absorbed_rejects_abort() {
    let mut applier = MultiApplier::new();
    let target_meta =
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }, ..Default::default() };
    applier.register_group_with_meta(GroupId(1), NodeId(0), None, target_meta.clone());
    applier.register_group_with_meta(GroupId(10), NodeId(0), None, target_meta);

    // Case A: MergeAbort(source=2, attempt=5) commits first -> AbsorbChunk(source=2, attempt=5) MUST reject.
    let abort_req = Request::MergeAbort { source: 2, attempt: 5 };
    let (tx_a, mut rx_a) = oneshot::channel();
    applier.on_proposed(GroupId(1), ProposalId(1), abort_req.encode(), tx_a);
    let _ = applier.on_commit(GroupId(1), 0, &[entry(1, &abort_req)]);
    applier.on_committed(GroupId(1), ProposalId(1), 0);
    assert!(matches!(rx_a.try_recv().unwrap(), Reply::Done(Applied { response: Response::MergeAbort, .. })));
    assert!(applier.is_merge_aborted(GroupId(1), GroupId(2), 5));

    let late_absorb = Request::AbsorbChunk {
        source: 2,
        attempt: 5,
        part: 0,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"n".to_vec(), b"stale".to_vec())],
    };
    let (tx_b, mut rx_b) = oneshot::channel();
    applier.on_proposed(GroupId(1), ProposalId(2), late_absorb.encode(), tx_b);
    let evs = applier.on_commit(GroupId(1), 1, &[entry(2, &late_absorb)]);
    applier.on_committed(GroupId(1), ProposalId(2), 1);
    assert!(evs.is_empty());
    assert!(!applier.has_absorbed_source(GroupId(1), GroupId(2)));
    assert!(matches!(
        rx_b.try_recv().unwrap(),
        Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("merge attempt aborted")))
    ));

    // Case B: AbsorbChunk(source=3, attempt=7) commits first -> MergeAbort(source=3, attempt=7) MUST reject.
    let absorb_ok = Request::AbsorbChunk {
        source: 3,
        attempt: 7,
        part: 0,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"z".to_vec(), b"live".to_vec())],
    };
    let evs = applier.on_commit(GroupId(10), 0, &[entry(3, &absorb_ok)]);
    assert_eq!(evs.len(), 1);
    assert!(applier.has_absorbed_source(GroupId(10), GroupId(3)));

    let late_abort = Request::MergeAbort { source: 3, attempt: 7 };
    let (tx_c, mut rx_c) = oneshot::channel();
    applier.on_proposed(GroupId(10), ProposalId(4), late_abort.encode(), tx_c);
    let _ = applier.on_commit(GroupId(10), 1, &[entry(4, &late_abort)]);
    applier.on_committed(GroupId(10), ProposalId(4), 1);
    assert!(!applier.is_merge_aborted(GroupId(10), GroupId(3), 7));
    assert!(matches!(
        rx_c.try_recv().unwrap(),
        Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("source already absorbed")))
    ));
}

#[test]
fn p0_1_healthy_target_abort_commits_merge_abort_then_unfreezes_source() {
    let dir = TempDir::new("p0-1-healthy-abort");
    let left = KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) };
    let right = KeyRange { start: b"m".to_vec(), end: None };
    let (mut worker, wal) = make_worker(&dir.0, &[(GroupId(1), left), (GroupId(2), right)]);

    // Inject a busy pending_absorbs entry on target GroupId(1) so ProposeAbsorb fails with
    // LifecycleConflict(1), triggering replicated MergeAbort on healthy target -> MergeUnfreeze on source.
    worker.pending_absorbs.insert(
        (GroupId(1), ProposalId(999)),
        super::merge::PendingAbsorbStream {
            ack_shard: ShardId(0),
            source: GroupId(99),
            attempt: 1,
            source_start: b"m".to_vec(),
            source_end: None,
            next_part: 0,
            remaining: std::collections::VecDeque::new(),
        },
    );
    let (m_tx, mut m_rx) = oneshot::channel();
    worker.step(ShardEv::MergeGroup { source: GroupId(2), target: GroupId(1), reply: m_tx });

    let mut res = None;
    for _ in 0..100 {
        std::thread::sleep(Duration::from_millis(5));
        worker.drain_wal_and_actions();
        if let Ok(r) = m_rx.try_recv() {
            res = Some(r);
            break;
        }
    }
    assert_eq!(res, Some(Err(MultiError::LifecycleConflict(GroupId(1)))));
    assert_eq!(worker.applier.frozen_merge_target(GroupId(2)), None);
    assert!(worker.applier.is_merge_aborted(GroupId(1), GroupId(2), 0));

    // Source accepts writes again after replicated MergeAbort + MergeUnfreeze.
    let (w_tx, mut w_rx) = oneshot::channel();
    worker.step(ShardEv::Client {
        group: GroupId(2),
        cmd: Cmd::Write(Request::Put { key: b"n".to_vec(), value: b"ok".to_vec(), prev_kv: false }),
        reply: w_tx,
    });
    let mut wrote = false;
    for _ in 0..60 {
        std::thread::sleep(Duration::from_millis(5));
        worker.drain_wal_and_actions();
        if let Ok(Reply::Done(Applied { response: Response::Put { .. }, .. })) = w_rx.try_recv() {
            wrote = true;
            break;
        }
    }
    assert!(wrote, "source must accept writes after target-fenced MergeAbort + MergeUnfreeze");
    wal.shutdown();
}

#[test]
fn p0_2_cross_shard_duplicate_child_id_and_seed_overwrite_blocked() {
    let dir = TempDir::new("p0-2-dup-child");
    let bcfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let mut cfg = MultiNodeConfig::new(2, 2, dir.0.clone(), bcfg);
    cfg.bootstrap = true;
    cfg.wal.prefer_io_uring = false;
    let handle = start_multi_node(cfg, Arc::new(Peers::default())).unwrap();
    std::thread::sleep(Duration::from_millis(30));

    // Group 1 (shard 1) and Group 2 (shard 0) concurrently split into the SAME child ID 42.
    let rx1 = handle.split_group(GroupId(1), GroupId(42), b"m".to_vec(), vec![NodeId(0)]);
    let rx2 = handle.split_group(GroupId(2), GroupId(42), b"m".to_vec(), vec![NodeId(0)]);
    let r1 = rx1.blocking_recv().unwrap();
    let r2 = rx2.blocking_recv().unwrap();
    let ok_count = usize::from(r1.is_ok()) + usize::from(r2.is_ok());
    let dup_count = usize::from(r1 == Err(MultiError::GroupAlreadyExists(GroupId(42))))
        + usize::from(r2 == Err(MultiError::GroupAlreadyExists(GroupId(42))));
    assert_eq!(ok_count, 1, "expected exactly one split to succeed: r1={r1:?}, r2={r2:?}");
    assert_eq!(dup_count, 1, "expected second cross-shard split to fail GroupAlreadyExists");

    // Direct save_fresh_seed must refuse AlreadyExists without overwriting existing seed_kv.bin.
    let err = save_fresh_seed(&dir.0, GroupId(42), &Kv::default(), &GroupMeta::default()).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(seed_kv_path(&dir.0, GroupId(42)).exists());
    handle.shutdown();
}

#[test]
fn p0_3_merge_parent_rejected_while_child_split_seed_in_flight() {
    let dir = TempDir::new("p0-3-merge-inflight");
    let left = KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) };
    let right = KeyRange { start: b"m".to_vec(), end: None };
    let (mut worker, wal) = make_worker(&dir.0, &[(GroupId(1), left), (GroupId(2), right)]);

    worker.in_flight_child_splits.insert((GroupId(2), GroupId(3)));
    let (tx, mut rx) = oneshot::channel();
    worker.step(ShardEv::MergeGroup { source: GroupId(2), target: GroupId(1), reply: tx });
    assert_eq!(rx.try_recv(), Ok(Err(MultiError::LifecycleConflict(GroupId(2)))));
    wal.shutdown();
}

#[test]
fn p0_4_reply_unknown_returns_explicit_err_on_line_protocol() {
    let text = line(Reply::Unknown { revision: 42 });
    assert!(text.starts_with("ERR outcome unknown"), "unexpected line reply: {text}");
    assert!(text.contains("42"));
}

#[test]
fn p1_6_partial_bootstrap_recovers_missing_initial_groups_from_genesis_manifest() {
    let dir = TempDir::new("p1-6-genesis-manifest");
    save_genesis_manifest(&dir.0, 4).unwrap();
    assert_eq!(load_genesis_manifest(&dir.0).unwrap(), Some(4));

    // Simulate crash where only Group 1 persisted to WAL before exit (groups 2..=4 missing from WAL).
    let bcfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let mut cfg = MultiNodeConfig::new(2, 4, dir.0.clone(), bcfg.clone());
    cfg.bootstrap = false;
    cfg.wal.prefer_io_uring = false;
    let handle = start_multi_node(cfg, Arc::new(Peers::default())).unwrap();
    let mut active = handle.active_groups();
    active.sort();
    assert_eq!(active, vec![GroupId(1), GroupId(2), GroupId(3), GroupId(4)]);
    handle.shutdown();

    // Corrupting genesis_manifest.bin must fail closed with InvalidData.
    let mpath = genesis_manifest_path(&dir.0);
    let mut bytes = std::fs::read(&mpath).unwrap();
    bytes[10] ^= 0xFF;
    std::fs::write(&mpath, bytes).unwrap();
    assert_eq!(load_genesis_manifest(&dir.0).unwrap_err().kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn p1_7_peer_snapshot_reconciles_absorbed_sources_and_completed_splits() {
    let dir = TempDir::new("p1-7-peer-snap-reconcile");
    let r1 = KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) };
    let r2 = KeyRange { start: b"g".to_vec(), end: Some(b"m".to_vec()) };
    let (mut worker, wal) = make_worker(&dir.0, &[(GroupId(1), r1), (GroupId(2), r2)]);

    // Build a valid donor core state for Group 1 at Slot(0).
    let donor_cfg = group_config_for(&worker.base_cfg, GroupId(1));
    let mut donor = Replica::bootstrap(donor_cfg, Timestamp(0)).unwrap();
    drive_replica(&mut donor, 1);
    donor.propose(Timestamp(2), Bytes::from_static(b"noop")).unwrap();
    drive_replica(&mut donor, 3);
    let core0 = donor.core_state();

    let mut snap_meta =
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }, ..Default::default() };
    snap_meta.absorbed_sources.insert(2, 0);
    snap_meta.completed_splits.insert(
        3,
        CompletedSplit {
            slot: 0,
            range: KeyRange { start: b"m".to_vec(), end: None },
            members: vec![NodeId(0)],
            seed_kv: Kv::default(),
        },
    );

    let (tx, mut rx) = tmpsc::channel(32);
    worker.set_io_offload(Arc::new(IoOffloader::new(
        dir.0.clone(),
        Arc::new(Vec::new()),
        Arc::new(vec![tx]),
    )));
    worker.step(ShardEv::PeerSnapshotSaved {
        group: GroupId(1),
        through: Slot(0),
        core: core0,
        kv: Kv::default(),
        meta: snap_meta,
        bytes: Bytes::from_static(b"snap"),
        saved: Ok(true),
    });
    worker.io_offload.shutdown();
    while let Ok(ev) = rx.try_recv() {
        worker.step(ev);
    }

    assert!(!worker.shard.contains_group(GroupId(2)), "absorbed source 2 must be retired");
    assert!(!worker.applier.contains_group(GroupId(2)));
    assert!(worker.shard.contains_group(GroupId(3)), "split child 3 must be created");
    assert!(seed_kv_path(&dir.0, GroupId(3)).exists(), "catch-up child seed_kv.bin must be persisted");
    assert_eq!(worker.applier.group_range(GroupId(3)), Some(KeyRange { start: b"m".to_vec(), end: None }));
    wal.shutdown();
}

#[test]
fn p1_8_oversized_member_split_rejected_before_commit_and_seed_never_deleted() {
    let dir = TempDir::new("p1-8-max-members");
    let (mut worker, wal) = make_worker(&dir.0, &[(GroupId(1), KeyRange::default())]);

    let too_many: Vec<NodeId> = (0..1025).map(NodeId).collect();
    let (tx, mut rx) = oneshot::channel();
    worker.step(ShardEv::SplitGroup {
        parent: GroupId(1),
        child: GroupId(9),
        split_key: b"m".to_vec(),
        members: too_many,
        reply: tx,
    });
    assert!(matches!(
        rx.try_recv(),
        Ok(Err(MultiError::Replica(quepaxa::Error::InvalidMembership(
            quepaxa::MembershipError::TooManyMembers
        ))))
    ));
    assert_eq!(worker.applier.group_range(GroupId(1)), Some(KeyRange::default()));

    // Post-commit registration error in handle_split_seed_saved must NOT delete seed_kv.bin.
    save_fresh_seed(&dir.0, GroupId(77), &Kv::default(), &GroupMeta::default()).unwrap();
    let mut bad_cfg = group_config_for(&worker.base_cfg, GroupId(77));
    bad_cfg.members.clear();
    let spec = GroupSpec::new(GroupId(77), bad_cfg);
    let (tx2, mut rx2) = oneshot::channel();
    worker.step(ShardEv::SplitSeedSaved {
        now: Timestamp(5),
        spec: Box::new(spec),
        kv: Kv::default(),
        meta: GroupMeta::default(),
        marker: None,
        parent_group: GroupId(1),
        fence_parent_on_err: true,
        ok: true,
        reply: Some(tx2),
    });
    assert!(rx2.try_recv().unwrap().is_err());
    worker.io_offload.shutdown();
    assert!(seed_kv_path(&dir.0, GroupId(77)).exists(), "committed child seed must never be deleted");
    wal.shutdown();
}

#[test]
fn p1_11_oversized_compaction_snapshot_skipped_without_fencing_or_wal_truncation() {
    let dir = TempDir::new("p1-11-snap-cap");
    let (tx, mut rx) = tmpsc::channel(8);
    let offload = IoOffloader::new(dir.0.clone(), Arc::new(Vec::new()), Arc::new(vec![tx]));
    offload.set_max_snapshot_bytes(32);

    let mut kv = Kv::default();
    kv.put(b"big-key", &[b'x'; 256], 1);
    offload.submit(IoJob::SaveCompactSnapshot {
        shard_id: 0,
        group: GroupId(1),
        through: Slot(5),
        core: Bytes::from_static(b"core-state"),
        kv,
        meta: GroupMeta::default(),
    });
    offload.shutdown();

    let ev = rx.try_recv().expect("SnapshotSaved event");
    match ev {
        ShardEv::SnapshotSaved { group, saved, .. } => {
            assert_eq!(group, GroupId(1));
            assert_eq!(saved, Ok(false), "oversized snapshot must return Ok(false) so WAL is not compacted");
        }
        other => panic!("unexpected event: {other:?}"),
    }
    assert!(!dir.0.join("groups/g-0000000000000001/snapshot.bin").exists());
}

#[test]
fn p2_14_snapshot_coordinator_revalidates_and_requeues_oversized_permit() {
    let mut bcfg = SnapshotBudgetConfig::default();
    bcfg.max_concurrent = 2;
    bcfg.max_inflight_bytes = 500;
    let coord = SnapshotCoordinator::new(bcfg);
    let (tx, mut rx) = tmpsc::channel(8);
    let txs = vec![tx];
    let p1 = coord
        .request(SnapshotRequest {
            group: GroupId(1),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: 350,
        })
        .unwrap();
    let p2 = coord
        .request(SnapshotRequest {
            group: GroupId(2),
            peer: NodeId(2),
            through: Slot(1),
            estimated_bytes: 100,
        })
        .unwrap();
    // Actual snapshot for Group 2 grew to 300 bytes (350 + 300 > 500): must requeue, not overshoot!
    assert!(!coord.revalidate_or_requeue(p2.id, Slot(9), 300, &txs));
    assert_eq!(coord.stats(), (1, 350, 1));

    // Releasing p1 admits the re-queued 300-byte permit for Group 2 at Slot(9).
    coord.release_and_notify(p1.id, &txs);
    match rx.try_recv().unwrap() {
        ShardEv::SnapshotPermitReady { permit } => {
            assert_eq!(permit.group, GroupId(2));
            assert_eq!(permit.through, Slot(9));
            assert_eq!(permit.reserved_bytes, 300);
        }
        other => panic!("expected SnapshotPermitReady, got {other:?}"),
    }
}
