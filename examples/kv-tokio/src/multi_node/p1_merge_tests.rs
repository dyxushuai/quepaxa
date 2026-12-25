//! Targeted P1 regression tests for KV-H1 (merge unfreeze/abort & cross-shard freeze
//! deadlock recovery), KV-H4 (non-member split child skip), and KV-M (incoming snapshot
//! chunk cleanup & placement RTT source under mTLS/QUIC).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{
    Action, Config, Entry, Input, NodeId, PlacementConfig, ProposalId, Replica, RttSource, Slot, Timestamp,
};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId, shard_for_group};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::audit_tests::TempDir;
use super::cli::configure_placement_rtt;
use super::inbox::WalMailbox;
use super::io_offload::seed_kv_path;
use super::snapshot_coord::SnapshotCoordinator;
use super::worker::ShardWorker;
use super::{ShardEv, group_config_for};
use crate::client::{Cmd, Reply};
use crate::kv::Kv;
use crate::multi_apply::{GroupMeta, KeyRange, MultiApplier};
use crate::ops::{Applied, Request, Response};
use crate::peer_io::{PeerFrame, Peers};
use crate::sync::{Arc, Mutex};
use crate::wal::{WalConfig, WalEngine};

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

fn make_live_worker(
    dir: &std::path::Path,
    groups: &[(GroupId, KeyRange)],
) -> (ShardWorker, WalEngine, tmpsc::Receiver<ShardEv>, Arc<Mutex<BTreeSet<GroupId>>>) {
    let mb = WalMailbox::default();
    let mb_cb = mb.clone();
    let mut wcfg = WalConfig::new(dir.join("wal"));
    wcfg.prefer_io_uring = false;
    let (wal, _) = WalEngine::open(wcfg, move |_, bid, ok| mb_cb.push(bid, ok)).unwrap();
    let base_cfg = Config::new(GroupId(1).to_cluster_id(), NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut applier = MultiApplier::new();
    let ranges = Arc::new(Mutex::new(BTreeMap::new()));
    let frozen = Arc::new(Mutex::new(BTreeSet::new()));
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
    let (tx, rx) = tmpsc::channel(32);
    let mut worker = ShardWorker::new(
        ShardId(0),
        1,
        shard,
        applier,
        wal.clone(),
        mb,
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        Arc::new(vec![tx]),
        dir.to_path_buf(),
        base_cfg,
    );
    worker.set_group_ranges(ranges);
    worker.set_frozen_groups(frozen.clone());
    worker.set_known_groups(known);
    (worker, wal, rx, frozen)
}

fn poll_reply<T>(worker: &mut ShardWorker, rx: &mut oneshot::Receiver<T>) -> T {
    for _ in 0..100 {
        std::thread::sleep(Duration::from_millis(5));
        worker.drain_wal_and_actions();
        if let Ok(v) = rx.try_recv() {
            return v;
        }
    }
    panic!("timed out waiting for worker reply");
}

fn wait_until(worker: &mut ShardWorker, mut pred: impl FnMut(&mut ShardWorker) -> bool) {
    for _ in 0..100 {
        worker.drain_wal_and_actions();
        if pred(worker) {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for worker condition");
}

#[test]
fn kv_h1_already_frozen_source_aborts_and_unfreezes_when_target_splits_or_retires() {
    // Part A: target splits after source was frozen for merge -> MergeGroup aborts & unfreezes source.
    let dir = TempDir::new("h1-split-target");
    let left = KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) };
    let right = KeyRange { start: b"m".to_vec(), end: None };
    let (mut worker, wal, _rx, frozen) = make_live_worker(&dir.0, &[(GroupId(1), left), (GroupId(2), right)]);

    let freeze = Request::MergeFreeze { target: 1, source_start: b"m".to_vec(), source_end: None };
    worker.shard.propose(Timestamp(10), GroupId(2), Bytes::from(freeze.encode())).unwrap();
    wait_until(&mut worker, |w| w.applier.frozen_merge_info(GroupId(2)).is_some());
    assert!(frozen.lock().unwrap().contains(&GroupId(2)));

    // Simulate target GroupId(1) splitting to ["", "g") so it is no longer adjacent to ["m", None).
    let split = Request::Split { key: b"g".to_vec(), child: 3, members: vec![0] };
    worker.shard.propose(Timestamp(11), GroupId(1), Bytes::from(split.encode())).unwrap();
    wait_until(&mut worker, |w| {
        w.applier.group_range(GroupId(1)) == Some(KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) })
    });
    worker.update_group_range(GroupId(1), Some(KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) }));

    let (m_tx, mut m_rx) = oneshot::channel();
    worker.step(ShardEv::MergeGroup { source: GroupId(2), target: GroupId(1), reply: m_tx });
    let err = poll_reply(&mut worker, &mut m_rx).unwrap_err();
    assert!(matches!(err, MultiError::Replica(quepaxa::Error::OutOfRange(_))), "got {err:?}");
    assert_eq!(worker.applier.frozen_merge_target(GroupId(2)), None);
    assert!(!frozen.lock().unwrap().contains(&GroupId(2)));
    assert!(worker.applier.is_merge_aborted(GroupId(1), GroupId(2), 0));

    let (w_tx, mut w_rx) = oneshot::channel();
    worker.step(ShardEv::Client {
        group: GroupId(2),
        cmd: Cmd::Write(Request::Put { key: b"n".to_vec(), value: b"ok".to_vec(), prev_kv: false }),
        reply: w_tx,
    });
    assert!(matches!(
        poll_reply(&mut worker, &mut w_rx),
        Reply::Done(Applied { response: Response::Put { .. }, .. })
    ));
    wal.shutdown();

    // Part B: target is retired & tombstoned after source froze -> MergeGroup aborts & unfreezes source.
    let dir2 = TempDir::new("h1-retired-target");
    let left = KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) };
    let right = KeyRange { start: b"m".to_vec(), end: None };
    let (mut worker2, wal2, _rx2, frozen2) =
        make_live_worker(&dir2.0, &[(GroupId(1), left), (GroupId(2), right)]);

    worker2.shard.propose(Timestamp(10), GroupId(2), Bytes::from(freeze.encode())).unwrap();
    wait_until(&mut worker2, |w| w.applier.frozen_merge_info(GroupId(2)).is_some());
    worker2.shard.remove_group(GroupId(1)).unwrap();
    assert!(worker2.retire_local_group(Timestamp(11), GroupId(1)));
    assert!(worker2.shard.is_group_tombstoned(GroupId(1)));

    let (m_tx, mut m_rx) = oneshot::channel();
    worker2.step(ShardEv::MergeGroup { source: GroupId(2), target: GroupId(1), reply: m_tx });
    assert_eq!(poll_reply(&mut worker2, &mut m_rx), Err(MultiError::UnknownGroup(GroupId(1))));
    assert_eq!(worker2.applier.frozen_merge_target(GroupId(2)), None);
    assert!(!frozen2.lock().unwrap().contains(&GroupId(2)));

    let (w_tx, mut w_rx) = oneshot::channel();
    worker2.step(ShardEv::Client {
        group: GroupId(2),
        cmd: Cmd::Write(Request::Put { key: b"n".to_vec(), value: b"ok".to_vec(), prev_kv: false }),
        reply: w_tx,
    });
    assert!(matches!(
        poll_reply(&mut worker2, &mut w_rx),
        Reply::Done(Applied { response: Response::Put { .. }, .. })
    ));
    wal2.shutdown();
}

#[test]
fn kv_h1_cross_shard_pending_freeze_blocks_bidirectional_and_propose_during_merge_recovers() {
    // Part A: Cross-shard in-flight pending_merge_freezes blocks concurrent merge(B, A) and releases on drop.
    let g0 = (1..100u64).map(GroupId).find(|&g| shard_for_group(g, 2) == 0).unwrap();
    let g1 = (1..100u64).map(GroupId).find(|&g| shard_for_group(g, 2) == 1).unwrap();
    let dir = TempDir::new("h1-cross-shard");
    let mb0 = WalMailbox::default();
    let mb1 = WalMailbox::default();
    let mut wcfg = WalConfig::new(dir.0.join("wal"));
    wcfg.prefer_io_uring = false;
    let (wal, _) = WalEngine::open(wcfg, |_, _, _| {}).unwrap();
    let bcfg = Config::new(GroupId(1).to_cluster_id(), NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let mut s0 = MultiShard::new(MultiShardConfig::new(ShardId(0), 2)).unwrap();
    let mut s1 = MultiShard::new(MultiShardConfig::new(ShardId(1), 2)).unwrap();
    s0.create_group(Timestamp(0), GroupSpec::new(g0, group_config_for(&bcfg, g0))).unwrap();
    s1.create_group(Timestamp(0), GroupSpec::new(g1, group_config_for(&bcfg, g1))).unwrap();

    let r0 = KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) };
    let r1 = KeyRange { start: b"m".to_vec(), end: None };
    let mut a0 = MultiApplier::new();
    let mut a1 = MultiApplier::new();
    a0.register_group_with_meta(g0, NodeId(0), None, GroupMeta { range: r0.clone(), ..Default::default() });
    a1.register_group_with_meta(g1, NodeId(0), None, GroupMeta { range: r1.clone(), ..Default::default() });

    let (tx0, _rx0) = tmpsc::channel(16);
    let (tx1, _rx1) = tmpsc::channel(16);
    let txs = Arc::new(vec![tx0, tx1]);
    let ranges = Arc::new(Mutex::new(BTreeMap::from([(g0, r0), (g1, r1)])));
    let frozen = Arc::new(Mutex::new(BTreeSet::new()));

    let mut w0 = ShardWorker::new(
        ShardId(0),
        2,
        s0,
        a0,
        wal.clone(),
        mb0,
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        txs.clone(),
        dir.0.clone(),
        bcfg.clone(),
    );
    let mut w1 = ShardWorker::new(
        ShardId(1),
        2,
        s1,
        a1,
        wal.clone(),
        mb1,
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        txs,
        dir.0.clone(),
        bcfg,
    );
    w0.set_group_ranges(ranges.clone());
    w1.set_group_ranges(ranges);
    w0.set_frozen_groups(frozen.clone());
    w1.set_frozen_groups(frozen.clone());

    let (tx_a, mut rx_a) = oneshot::channel();
    w0.step(ShardEv::MergeGroup { source: g0, target: g1, reply: tx_a });
    assert!(rx_a.try_recv().is_err(), "g0 MergeFreeze should be in flight");
    assert!(frozen.lock().unwrap().contains(&g0), "pending_merge_freezes must reserve g0 in frozen_groups");

    let (tx_b, mut rx_b) = oneshot::channel();
    w1.step(ShardEv::MergeGroup { source: g1, target: g0, reply: tx_b });
    assert_eq!(rx_b.try_recv(), Ok(Err(MultiError::GroupMerging(g0))));
    assert!(!frozen.lock().unwrap().contains(&g1));

    drop(w0);
    assert!(!frozen.lock().unwrap().contains(&g0), "dropping worker releases pending freeze reservation");
    drop(w1);
    wal.shutdown();

    // Part B: If both groups are already frozen/merging in MultiShard, propose_during_merge commits MergeAbort.
    let dir2 = TempDir::new("h1-bidir-abort");
    let left = KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) };
    let right = KeyRange { start: b"m".to_vec(), end: None };
    let (mut worker, wal2, _rx2, frozen2) =
        make_live_worker(&dir2.0, &[(GroupId(1), left), (GroupId(2), right)]);

    let f1 = Request::MergeFreeze { target: 2, source_start: Vec::new(), source_end: Some(b"m".to_vec()) };
    let f2 = Request::MergeFreeze { target: 1, source_start: b"m".to_vec(), source_end: None };
    worker.shard.propose(Timestamp(10), GroupId(1), Bytes::from(f1.encode())).unwrap();
    worker.shard.propose(Timestamp(11), GroupId(2), Bytes::from(f2.encode())).unwrap();
    wait_until(&mut worker, |w| {
        w.applier.frozen_merge_info(GroupId(1)).is_some() && w.applier.frozen_merge_info(GroupId(2)).is_some()
    });
    worker.shard.begin_merge_drain(Timestamp(12), GroupId(1), GroupId(2)).unwrap();

    let (m_tx, mut m_rx) = oneshot::channel();
    worker.step(ShardEv::MergeGroup { source: GroupId(2), target: GroupId(1), reply: m_tx });
    assert_eq!(poll_reply(&mut worker, &mut m_rx), Err(MultiError::GroupMerging(GroupId(1))));
    assert_eq!(worker.applier.frozen_merge_target(GroupId(2)), None);
    assert!(!frozen2.lock().unwrap().contains(&GroupId(2)));
    assert!(worker.applier.is_merge_aborted(GroupId(1), GroupId(2), 0));
    wal2.shutdown();
}

#[test]
fn kv_h4_non_member_split_skips_ghost_child_in_coordinator_and_follower() {
    // Part A: Coordinator split where base_cfg.id (NodeId(0)) is not in child members [1, 2].
    let dir = TempDir::new("h4-coord");
    let (mut worker, wal, mut rx, _frozen) = make_live_worker(&dir.0, &[(GroupId(1), KeyRange::default())]);
    let (tx, mut reply_rx) = oneshot::channel();
    worker.step(ShardEv::SplitGroup {
        parent: GroupId(1),
        child: GroupId(2),
        split_key: b"m".to_vec(),
        members: vec![NodeId(1), NodeId(2)],
        reply: tx,
    });
    assert_eq!(poll_reply(&mut worker, &mut reply_rx), Ok(()));
    worker.io_offload.shutdown();
    while let Ok(ev) = rx.try_recv() {
        worker.step(ev);
    }
    assert!(!worker.shard.contains_group(GroupId(2)));
    assert!(!worker.applier.contains_group(GroupId(2)));
    assert!(!seed_kv_path(&dir.0, GroupId(2)).exists());
    assert!(worker.reserve_known_group(GroupId(2)), "known_groups(2) must be released for non-member");
    assert!(worker.shard.cancel_split(GroupId(1)).is_ok(), "parent lifecycle must be Idle");
    wal.shutdown();

    // Part B: Follower split where Request::Split commits with members [1, 2] excluding NodeId(0).
    let dir2 = TempDir::new("h4-follower");
    let (mut worker2, wal2, mut rx2, _frozen2) =
        make_live_worker(&dir2.0, &[(GroupId(1), KeyRange::default())]);
    let split = Request::Split { key: b"m".to_vec(), child: 3, members: vec![1, 2] };
    let evs = worker2.applier.on_commit(GroupId(1), 0, &[entry(1, &split)]);
    worker2.handle_commit_events(Timestamp(10), evs);
    worker2.io_offload.shutdown();
    while let Ok(ev) = rx2.try_recv() {
        worker2.step(ev);
    }
    assert!(!worker2.shard.contains_group(GroupId(3)));
    assert!(!worker2.applier.contains_group(GroupId(3)));
    assert!(!seed_kv_path(&dir2.0, GroupId(3)).exists());
    assert!(worker2.reserve_known_group(GroupId(3)), "known_groups(3) must be released for follower");
    wal2.shutdown();
}

#[test]
fn kv_m_clears_incoming_snap_chunks_on_install_and_preserves_placement_rtt_source() {
    let dir = TempDir::new("m-snap-chunks");
    let (mut worker, wal, _rx, _frozen) = make_live_worker(&dir.0, &[(GroupId(1), KeyRange::default())]);
    worker.snap_fetches.insert(GroupId(1), (1, std::time::Instant::now()));

    worker.step(ShardEv::Peer {
        from: 1,
        frame: PeerFrame::GroupSnapshotChunk {
            cluster_id: GroupId(1).to_cluster_id(),
            through: 5,
            offset: 0,
            total_len: 100,
            data: Bytes::from_static(b"partial"),
        },
    });
    assert!(worker.incoming_snap_chunks.contains_key(&GroupId(1)));

    let mut donor = Replica::bootstrap(group_config_for(&worker.base_cfg, GroupId(1)), Timestamp(0)).unwrap();
    drive_replica(&mut donor, 1);
    donor.propose(Timestamp(2), Bytes::from_static(b"x")).unwrap();
    drive_replica(&mut donor, 3);
    let core = donor.core_state();

    worker.step(ShardEv::PeerSnapshotSaved {
        group: GroupId(1),
        through: Slot(0),
        core,
        kv: Kv::default(),
        meta: GroupMeta::default(),
        bytes: Bytes::from_static(b"snap"),
        saved: Ok(true),
    });
    assert!(!worker.incoming_snap_chunks.contains_key(&GroupId(1)));
    wal.shutdown();

    let mut cfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
    cfg.placement = Some(PlacementConfig::default());
    assert_eq!(group_config_for(&cfg, GroupId(1)).placement.unwrap().rtt_source, RttSource::Probe);

    configure_placement_rtt(&mut cfg, false);
    assert_eq!(cfg.placement.unwrap().rtt_source, RttSource::Probe);
    assert_eq!(group_config_for(&cfg, GroupId(1)).placement.unwrap().rtt_source, RttSource::Probe);

    configure_placement_rtt(&mut cfg, true);
    assert_eq!(cfg.placement.unwrap().rtt_source, RttSource::Injected);
    assert_eq!(group_config_for(&cfg, GroupId(1)).placement.unwrap().rtt_source, RttSource::Injected);
}
