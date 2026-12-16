//! Regression tests for multi-group merge/split lifecycle, HRW/range routing,
//! split-seed fencing, and retirement cleanup (H1, H2, M1, M2, L3, K8, C1).

use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Config, NodeId, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::audit_tests::{TempDir, make_worker};
use super::inbox::WalMailbox;
use super::snapshot_coord::SnapshotCoordinator;
use super::worker::ShardWorker;
use super::{MultiNodeConfig, ShardRouter, start_multi_node};
use crate::client::{Cmd, Reply};
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, KeyRange, MultiApplier};
use crate::ops::{Applied, Request, Response};
use crate::peer_io::{PeerFrame, Peers};
use crate::sync::Arc;
use crate::wal::{WalConfig, WalEngine};

#[tokio::test]
async fn k8_and_c1_shard_router_drops_full_shard_and_spoofed_sender() {
    use crate::peer_io::router::InboundSink;

    let (tx0, mut rx0) = tmpsc::channel(1);
    let (tx1, mut rx1) = tmpsc::channel(4);
    let router = ShardRouter::new(vec![tx0, tx1]);

    let mut cid_shard0 = None;
    let mut cid_shard1 = None;
    for c in 1..256u64 {
        let cid = GroupId(c).to_cluster_id();
        match quepaxa_multi::shard_for(cid, 2) {
            0 if cid_shard0.is_none() => cid_shard0 = Some(cid),
            1 if cid_shard1.is_none() => cid_shard1 = Some(cid),
            _ => {}
        }
    }
    let f0 = PeerFrame::GroupSnapshotRequest { cluster_id: cid_shard0.unwrap(), slot: 1 };
    assert_eq!(ShardRouter::target_shard(&f0, 2), Some(0));
    assert!(router.dispatch(0, f0.clone()).await);
    assert!(router.dispatch(0, f0).await);
    assert_eq!(router.dropped_inbound(), 1);

    let f1 = PeerFrame::GroupSnapshotRequest { cluster_id: cid_shard1.unwrap(), slot: 2 };
    assert!(router.dispatch(0, f1).await);
    assert!(rx1.try_recv().is_ok());
    assert!(rx0.try_recv().is_ok());

    let mut buf = vec![0u8; 50];
    buf[0..2].copy_from_slice(b"QP");
    buf[2] = 5;
    buf[8..24].copy_from_slice(&cid_shard0.unwrap());
    buf[24..28].copy_from_slice(&99u32.to_le_bytes());
    buf[48..50].copy_from_slice(&1u16.to_le_bytes());
    let spoof = PeerFrame::Msg(quepaxa::Frame::from_bytes(Bytes::from(buf)));
    assert!(router.deliver(1, spoof).await);
    assert!(rx0.try_recv().is_err());
    assert_eq!(router.dropped_inbound(), 2);
}

#[test]
fn h1_m1_non_adjacent_and_unbounded_merge_rejected_without_freezing_and_abort_unfreezes() {
    let dir = TempDir::new("h1-m1-merge");
    let (mut worker, wal, _rx) = make_worker(&dir.0, &[1, 2, 3]);
    let ranges = Arc::new(crate::sync::Mutex::new(std::collections::BTreeMap::new()));
    let frozen = Arc::new(crate::sync::Mutex::new(std::collections::BTreeSet::new()));
    worker.set_group_ranges(ranges.clone());
    worker.set_frozen_groups(frozen.clone());

    // 1. Two unbounded HRW groups (1 and 2) are NOT adjacent -> rejected without freezing.
    {
        let mut g = ranges.lock().unwrap();
        g.insert(GroupId(1), KeyRange::default());
        g.insert(GroupId(2), KeyRange::default());
        g.insert(GroupId(3), KeyRange::default());
    }
    let (tx, mut rx) = oneshot::channel();
    worker.step(super::ShardEv::MergeGroup { source: GroupId(2), target: GroupId(1), reply: tx });
    assert!(matches!(rx.try_recv().unwrap(), Err(MultiError::Replica(quepaxa::Error::OutOfRange(_)))));
    assert_eq!(worker.applier.frozen_merge_target(GroupId(2)), None);

    // 2. Non-adjacent finite ranges (["", "g") and ["m", "z")) -> rejected without freezing.
    let r1 = KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) };
    let r2 = KeyRange { start: b"m".to_vec(), end: Some(b"z".to_vec()) };
    let r3 = KeyRange { start: b"g".to_vec(), end: Some(b"m".to_vec()) };
    assert!(!r1.is_adjacent_to(&r2));
    assert!(r1.is_adjacent_to(&r3));
    assert!(r3.is_adjacent_to(&r2));
    worker.applier.register_group_with_meta(
        GroupId(1),
        NodeId(0),
        None,
        GroupMeta { range: r1.clone(), ..Default::default() },
    );
    worker.applier.register_group_with_meta(
        GroupId(2),
        NodeId(0),
        None,
        GroupMeta { range: r2.clone(), ..Default::default() },
    );
    {
        let mut g = ranges.lock().unwrap();
        g.insert(GroupId(1), r1);
        g.insert(GroupId(2), r2);
        g.insert(GroupId(3), r3.clone());
    }
    let (tx, mut rx) = oneshot::channel();
    worker.step(super::ShardEv::MergeGroup { source: GroupId(2), target: GroupId(1), reply: tx });
    assert!(matches!(rx.try_recv().unwrap(), Err(MultiError::Replica(quepaxa::Error::OutOfRange(_)))));
    assert_eq!(worker.applier.frozen_merge_target(GroupId(2)), None);

    // 3. Aborted adjacent merge proposes MergeUnfreeze and restores writability on source.
    wal.shutdown();
    let dir3 = TempDir::new("h1-m1-abort-unfreeze");
    let mb3 = WalMailbox::default();
    let mb3_cb = mb3.clone();
    let mut wcfg3 = WalConfig::new(dir3.0.join("wal"));
    wcfg3.prefer_io_uring = false;
    let (wal3, _) = WalEngine::open(wcfg3, move |_, bid, ok| mb3_cb.push(bid, ok)).unwrap();
    let mut shard3 = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut applier3 = MultiApplier::new();
    let base_cfg3 = Config::new(GroupId(1).to_cluster_id(), NodeId(0), vec![NodeId(0)], [1; 32]);
    for &raw in &[1u64, 3u64] {
        let gid = GroupId(raw);
        let cfg = Config::new(gid.to_cluster_id(), NodeId(0), vec![NodeId(0)], [raw as u8; 32]);
        shard3.create_group(Timestamp(0), GroupSpec::new(gid, cfg)).unwrap();
    }
    applier3.register_group_with_meta(
        GroupId(1),
        NodeId(0),
        None,
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) }, ..Default::default() },
    );
    applier3.register_group_with_meta(
        GroupId(3),
        NodeId(0),
        None,
        GroupMeta { range: r3, ..Default::default() },
    );
    let (tx3, _rx3) = tmpsc::channel(16);
    let mut worker = ShardWorker::new(
        ShardId(0),
        1,
        shard3,
        applier3,
        wal3.clone(),
        mb3,
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        Arc::new(vec![tx3]),
        dir3.0.clone(),
        base_cfg3,
    );
    let ranges3 = Arc::new(crate::sync::Mutex::new(std::collections::BTreeMap::new()));
    let frozen3 = Arc::new(crate::sync::Mutex::new(std::collections::BTreeSet::new()));
    {
        let mut g = ranges3.lock().unwrap();
        g.insert(GroupId(1), worker.applier.group_range(GroupId(1)).unwrap());
        g.insert(GroupId(3), worker.applier.group_range(GroupId(3)).unwrap());
    }
    worker.set_group_ranges(ranges3);
    worker.set_frozen_groups(frozen3.clone());
    // Fence target GroupId(1) so AbsorbChunk proposal fails and triggers natural abort_merge -> MergeUnfreeze!
    worker.shard.fence_group(Timestamp(1), GroupId(1)).unwrap();
    let (m_tx, mut m_rx) = oneshot::channel();
    worker.step(super::ShardEv::MergeGroup { source: GroupId(3), target: GroupId(1), reply: m_tx });
    // Wait for MergeFreeze -> begin_merge_drain(Fenced) -> abort_merge -> MergeUnfreeze to finish.
    let mut got_err = None;
    for _ in 0..80 {
        std::thread::sleep(Duration::from_millis(5));
        worker.drain_wal_and_actions();
        if let Ok(res) = m_rx.try_recv() {
            got_err = Some(res);
            break;
        }
    }
    assert_eq!(got_err, Some(Err(MultiError::Fenced)));
    assert_eq!(worker.applier.frozen_merge_target(GroupId(3)), None);
    assert!(!frozen3.lock().unwrap().contains(&GroupId(3)));

    let (w_tx, mut w_rx) = oneshot::channel();
    worker.step(super::ShardEv::Client {
        group: GroupId(3),
        cmd: Cmd::Write(Request::Put { key: b"h".to_vec(), value: b"ok".to_vec(), prev_kv: false }),
        reply: w_tx,
    });
    for _ in 0..40 {
        std::thread::sleep(Duration::from_millis(5));
        worker.drain_wal_and_actions();
        if let Ok(r) = w_rx.try_recv() {
            assert!(
                matches!(r, Reply::Done(Applied { response: Response::Put { .. }, .. })),
                "expected Put Done after MergeUnfreeze, got {r:?}"
            );
            wal3.shutdown();
            return;
        }
    }
    panic!("post-abort write did not commit after MergeUnfreeze");
}

#[test]
fn h2_route_key_handles_empty_single_unbounded_disjoint_and_overlapping_ranges() {
    let dir = TempDir::new("h2-route-key");
    let bcfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let mut cfg = MultiNodeConfig::new(1, 1, dir.0.clone(), bcfg);
    cfg.bootstrap = true;
    cfg.wal.prefer_io_uring = false;
    let handle = start_multi_node(cfg, Arc::new(Peers::default())).unwrap();

    // 1. Single group always routes to that group.
    assert_eq!(handle.route_key(b"anything"), Ok(GroupId(1)));

    // 2. Empty active groups -> Err("no active groups").
    {
        let mut g = handle.group_ranges.lock().unwrap();
        g.clear();
    }
    assert_eq!(handle.route_key(b"anything"), Err("no active groups"));

    // 3. Split gap (0 matches) -> Err("no group covers key").
    {
        let mut g = handle.group_ranges.lock().unwrap();
        g.insert(GroupId(1), KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) });
        g.insert(GroupId(2), KeyRange { start: b"m".to_vec(), end: None });
    }
    assert_eq!(handle.route_key(b"a"), Ok(GroupId(1)));
    assert_eq!(handle.route_key(b"z"), Ok(GroupId(2)));
    assert_eq!(handle.route_key(b"j"), Err("no group covers key"));

    // 4. Overlapping unbounded + split group (>1 match) -> Err("ambiguous key route...").
    {
        let mut g = handle.group_ranges.lock().unwrap();
        g.insert(GroupId(3), KeyRange::default());
    }
    assert_eq!(handle.route_key(b"a"), Err("ambiguous key route across overlapping groups; use @<gid>"));
    handle.shutdown();
}

#[test]
fn m2_split_seed_save_failure_fences_parent_and_preserves_in_flight_compaction_guard() {
    let dir = TempDir::new("m2-seed-fail");
    let (mut worker, wal, _rx) = make_worker(&dir.0, &[1]);

    // Case 1: local shard parent (shard_for_group(parent) == 0, num_shards == 1).
    let parent = GroupId(1);
    let child = GroupId(2);
    worker.in_flight_child_splits.insert((parent, child));
    let mut spec =
        GroupSpec::new(child, Config::new(child.to_cluster_id(), NodeId(0), vec![NodeId(0)], [2; 32]));
    spec.config.members = vec![NodeId(0)];
    let (tx, mut rx) = oneshot::channel();
    worker.handle_split_seed_saved(
        Timestamp(10),
        spec.clone(),
        Kv::default(),
        GroupMeta::default(),
        None,
        Some(parent),
        parent,
        false,
        Some(tx),
    );
    assert_eq!(rx.try_recv().unwrap(), Err(MultiError::Fenced));
    assert!(
        worker.in_flight_child_splits.contains(&(parent, child)),
        "in_flight_child_splits guard must stay intact on !ok"
    );
    assert!(
        matches!(
            worker.shard.propose(Timestamp(20), parent, Bytes::from_static(b"x")),
            Err(MultiError::Fenced)
        ),
        "parent must be fenced on split seed save failure"
    );
    wal.shutdown();

    // Case 2: cross-shard parent (num_shards == 2, parent on shard != child shard).
    let dir2 = TempDir::new("m2-seed-fail-cross");
    let (mut worker2, wal2, mut rx2) = make_worker(&dir2.0, &[1]);
    worker2.num_shards = 2;
    let cross_parent = (1..100u64).map(GroupId).find(|&g| quepaxa_multi::shard_for_group(g, 2) == 1).unwrap();
    let (tx2, mut reply2) = oneshot::channel();
    worker2.handle_split_seed_saved(
        Timestamp(10),
        spec,
        Kv::default(),
        GroupMeta::default(),
        None,
        None,
        cross_parent,
        false,
        Some(tx2),
    );
    assert_eq!(reply2.try_recv().unwrap(), Err(MultiError::Fenced));
    let ev = rx2.try_recv();
    drop(ev);
    wal2.shutdown();

    let mut wcfg = WalConfig::new(dir2.0.join("wal2"));
    wcfg.prefer_io_uring = false;
    let (wal3, _) = WalEngine::open(wcfg, |_, _, _| {}).unwrap();
    let shard3 = MultiShard::new(MultiShardConfig::new(ShardId(0), 2)).unwrap();
    let (tx_s0, _rx_s0) = tmpsc::channel(8);
    let (tx_s1, mut rx_s1) = tmpsc::channel(8);
    let mut w3 = ShardWorker::new(
        ShardId(0),
        2,
        shard3,
        MultiApplier::new(),
        wal3.clone(),
        WalMailbox::default(),
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        Arc::new(vec![tx_s0, tx_s1]),
        dir2.0.clone(),
        Config::new([1; 16], NodeId(0), vec![NodeId(0)], [1; 32]),
    );
    let c2 = GroupId(2);
    let spec2 = GroupSpec::new(c2, Config::new(c2.to_cluster_id(), NodeId(0), vec![NodeId(0)], [2; 32]));
    w3.handle_split_seed_saved(
        Timestamp(10),
        spec2,
        Kv::default(),
        GroupMeta::default(),
        None,
        None,
        cross_parent,
        false,
        None,
    );
    assert!(matches!(rx_s1.try_recv(), Ok(super::ShardEv::FenceGroup { group }) if group == cross_parent));
    wal3.shutdown();
}

#[test]
fn l3_retire_local_group_drains_pending_splits_and_pending_merges() {
    let dir = TempDir::new("l3-retire-drain");
    let (mut worker, wal, _rx) = make_worker(&dir.0, &[1, 2]);
    let (sp_tx, mut sp_rx) = oneshot::channel();
    worker.pending_splits.insert(
        GroupId(1),
        super::lifecycle::PendingSplit { child: GroupId(9), members: vec![NodeId(0)], reply: sp_tx },
    );
    let (mg_tx, mut mg_rx) = oneshot::channel();
    worker.pending_merges.insert(GroupId(1), mg_tx);

    let _ = worker.shard.remove_group(GroupId(1));
    assert!(worker.retire_local_group(Timestamp(100), GroupId(1)));
    assert_eq!(sp_rx.try_recv().unwrap(), Err(MultiError::Fenced));
    assert_eq!(mg_rx.try_recv().unwrap(), Err(MultiError::Fenced));
    assert!(worker.pending_splits.is_empty());
    assert!(worker.pending_merges.is_empty());
    wal.shutdown();
}

#[test]
fn split_group_validates_known_child_and_members_before_begin_split() {
    let dir = TempDir::new("split-validation");
    let (mut worker, wal, _rx) = make_worker(&dir.0, &[1]);
    worker.known_groups.insert(GroupId(99));

    let mut send_split = |child: GroupId, members: Vec<NodeId>| {
        let (tx, mut rx) = oneshot::channel();
        worker.step(super::ShardEv::SplitGroup {
            parent: GroupId(1),
            child,
            split_key: b"m".to_vec(),
            members,
            reply: tx,
        });
        rx.try_recv().expect("validation reply must be sent synchronously")
    };

    assert!(matches!(
        send_split(GroupId(99), vec![NodeId(0)]),
        Err(MultiError::GroupAlreadyExists(GroupId(99)))
    ));
    assert!(matches!(
        send_split(GroupId(2), Vec::new()),
        Err(MultiError::Replica(quepaxa::Error::InvalidMembership(quepaxa::MembershipError::EmptyMembers)))
    ));
    assert!(matches!(
        send_split(GroupId(2), vec![NodeId(0), NodeId(1), NodeId(0)]),
        Err(MultiError::Replica(quepaxa::Error::InvalidMembership(
            quepaxa::MembershipError::DuplicateMember
        )))
    ));
    assert!(worker.pending_splits.is_empty());
    assert_eq!(worker.applier.group_range(GroupId(1)), Some(KeyRange::default()));

    // Valid split still succeeds cleanly (parent was not mutated or stuck in LifecycleConflict).
    let (tx, mut rx) = oneshot::channel();
    worker.step(super::ShardEv::SplitGroup {
        parent: GroupId(1),
        child: GroupId(2),
        split_key: b"m".to_vec(),
        members: vec![NodeId(0)],
        reply: tx,
    });
    assert!(rx.try_recv().is_err(), "valid split should enter pending_splits awaiting commit");
    assert_eq!(worker.pending_splits.len(), 1);
    wal.shutdown();
}
