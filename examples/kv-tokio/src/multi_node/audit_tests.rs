//! Targeted unit tests for `ShardWorker` `GroupRetired` ordering and WAL tombstone fencing (K4, K14).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Config, Entry, NodeId, ProposalId, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId};
use tokio::sync::{mpsc as tmpsc, oneshot};

use super::inbox::{CtrlMailbox, RecvStatus, ShardInbox, WalMailbox};
use super::snapshot_coord::SnapshotCoordinator;
use super::worker::ShardWorker;
use super::{MultiNodeConfig, start_multi_node};
use crate::client::{Cmd, Failure, Reply};
use crate::kv::Kv;
use crate::multi_apply::{
    CommitLifecycleEvent, GroupMeta, KeyRange, MultiApplier, decode_group_meta, encode_group_meta,
    encode_group_snapshot_from_kv,
};
use crate::ops::{Applied, Cmp, Compare, RangeReq, Request, Response, Target};
use crate::peer_io::{PeerFrame, Peers};
use crate::sync::Arc;
use crate::wal::{WalConfig, WalEngine};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

pub(super) struct TempDir(pub(super) PathBuf);
impl TempDir {
    pub(super) fn new(tag: &str) -> Self {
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
    let cfg1 = Config::new(GroupId(1).to_cluster_id(), NodeId(0), vec![NodeId(0)], [1; 32]);
    let cfg2 = Config::new(GroupId(2).to_cluster_id(), NodeId(0), vec![NodeId(0)], [2; 32]);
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

    // Plant a snapshot file to confirm RemoveGroupFiles is not queued when mark_group_removed fails.
    let snap_dir = super::io_offload::group_dir(&dir.0, GroupId(2));
    std::fs::create_dir_all(&snap_dir).unwrap();
    let snap_file = snap_dir.join("snapshot.bin");
    std::fs::write(&snap_file, b"keep-until-tombstone").unwrap();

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
    assert!(snap_file.exists(), "snapshot.bin must remain intact when WAL tombstone fails");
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
    let on_disk = std::fs::read(super::io_offload::group_dir(&dir.0, gid).join("snapshot.bin"))
        .expect("snapshot on disk");
    assert_eq!(on_disk, b"snap-100");
}

fn entry(id: u64, origin: u32, incarnation: u64, req: &Request) -> Entry {
    Entry::new(NodeId(origin), incarnation, ProposalId(id), Bytes::from(req.encode()))
}

pub(super) fn make_worker(
    dir: &std::path::Path,
    groups: &[u64],
) -> (ShardWorker, WalEngine, tmpsc::Receiver<super::ShardEv>) {
    let mut wcfg = WalConfig::new(dir.join("wal"));
    wcfg.prefer_io_uring = false;
    let (wal, _) = WalEngine::open(wcfg, |_, _, _| {}).unwrap();
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let mut applier = MultiApplier::new();
    let base_cfg = Config::new(GroupId(1).to_cluster_id(), NodeId(0), vec![NodeId(0)], [1; 32]);
    for &raw in groups {
        let gid = GroupId(raw);
        let cfg = Config::new(gid.to_cluster_id(), NodeId(0), vec![NodeId(0)], [raw as u8; 32]);
        shard.create_group(Timestamp(0), GroupSpec::new(gid, cfg)).unwrap();
        applier.register_group(gid, NodeId(0), None);
    }
    let (tx, rx) = tmpsc::channel(16);
    let worker = ShardWorker::new(
        ShardId(0),
        1,
        shard,
        applier,
        wal.clone(),
        WalMailbox::default(),
        Arc::new(Peers::default()),
        Arc::new(SnapshotCoordinator::new(Default::default())),
        Arc::new(vec![tx]),
        dir.to_path_buf(),
        base_cfg,
    );
    (worker, wal, rx)
}

#[test]
fn c4_merge_freeze_rejects_post_freeze_writes_and_absorb_retires_follower_source() {
    let dir = TempDir::new("c4-freeze-absorb");
    let (mut worker, wal, _rx) = make_worker(&dir.0, &[1, 2]);
    let (target, source) = (GroupId(1), GroupId(2));

    let target_meta =
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }, ..Default::default() };
    let source_meta = GroupMeta { range: KeyRange { start: b"m".to_vec(), end: None }, ..Default::default() };
    worker.applier.register_group_with_meta(target, NodeId(0), None, target_meta);
    worker.applier.register_group_with_meta(source, NodeId(0), None, source_meta);

    let freeze_req = Request::MergeFreeze { target: target.0, source_start: b"m".to_vec(), source_end: None };
    let evs = worker.applier.on_commit(source, 0, &[entry(1, 0, 1, &freeze_req)]);
    assert!(matches!(
        evs.as_slice(),
        [CommitLifecycleEvent::MergeFrozen { source: GroupId(2), target: GroupId(1), .. }]
    ));
    let put_req = Request::Put { key: b"n".to_vec(), value: b"v".to_vec(), prev_kv: false };
    assert_eq!(worker.applier.validate_write_range(source, &put_req), Some(false));
    assert_eq!(worker.applier.can_split(source, b"z"), Some(false));

    let (tx, mut rx) = oneshot::channel();
    worker.applier.on_proposed(source, ProposalId(2), put_req.encode(), tx);
    let _ = worker.applier.on_commit(source, 1, &[entry(2, 0, 1, &put_req)]);
    worker.applier.on_committed(source, ProposalId(2), 1);
    assert!(matches!(
        rx.try_recv().unwrap(),
        Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("group frozen for merge")))
    ));

    let meta = GroupMeta { frozen_for_merge: Some((target.0, 0)), ..Default::default() };
    assert_eq!(decode_group_meta(&encode_group_meta(&meta)), Some(meta));

    // Follower applies Request::AbsorbChunk on target without pending_merges -> retires & tombstones source.
    let absorb = Request::AbsorbChunk {
        source: source.0,
        attempt: 0,
        part: 0,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: None,
        entries: vec![(b"n2".to_vec(), b"v2".to_vec())],
    };
    let evs = worker.applier.on_commit(target, 0, &[entry(3, 1, 1, &absorb)]);
    worker.handle_commit_events(Timestamp(1_000), evs);
    assert!(!worker.shard.contains_group(source));
    assert!(!worker.applier.contains_group(source));
    assert!(matches!(
        worker.shard.propose(Timestamp(2_000), source, Bytes::from_static(b"x")),
        Err(MultiError::UnknownGroup(g)) if g == source
    ));
    wal.shutdown();
    let rec = crate::wal::format::recover_dir(&dir.0.join("wal")).unwrap();
    assert!(rec.tombstones.contains(&source), "follower must WAL-tombstone absorbed source");
}

#[test]
fn h6_concurrent_out_of_range_split_rejected_and_multisplit_absorb_preserves_sibling_bound() {
    let mut applier = MultiApplier::new();
    let (g1, g2, g3) = (GroupId(1), GroupId(2), GroupId(3));
    applier.register_group(g1, NodeId(0), None);

    // Split g1 -> ["", "m"), g2 -> ["m", None).
    let s1 = Request::Split { key: b"m".to_vec(), child: g2.0, members: vec![0] };
    let _ = applier.on_commit(g1, 0, &[entry(1, 0, 1, &s1)]);
    let seed2 = applier.take_ready_split(g1, g2).unwrap();
    applier.register_fresh_group_with_meta(g2, NodeId(0), seed2.kv, seed2.meta);

    // Split g2 -> ["m", "z"), g3 -> ["z", None).
    let s2 = Request::Split { key: b"z".to_vec(), child: g3.0, members: vec![0] };
    let _ = applier.on_commit(g2, 0, &[entry(2, 0, 1, &s2)]);
    let seed3 = applier.take_ready_split(g2, g3).unwrap();
    applier.register_fresh_group_with_meta(g3, NodeId(0), seed3.kv, seed3.meta);

    // Concurrent out-of-range split at "z" on g1 (whose range is ["", "m")) must be rejected!
    let bad_split = Request::Split { key: b"z".to_vec(), child: 4, members: vec![0] };
    let (tx, mut rx) = oneshot::channel();
    applier.on_proposed(g1, ProposalId(3), bad_split.encode(), tx);
    let _ = applier.on_commit(g1, 1, &[entry(3, 0, 1, &bad_split)]);
    applier.on_committed(g1, ProposalId(3), 1);
    assert!(matches!(
        rx.try_recv().unwrap(),
        Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("split key outside parent range")))
    ));
    assert!(applier.take_ready_split(g1, GroupId(4)).is_none());
    assert_eq!(applier.group_range(g1), Some(KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }));

    // g1 absorbs g2 (["m", "z")): must widen to ["", "z"), NOT None (g3 owns ["z", None))!
    let absorb = Request::AbsorbChunk {
        source: g2.0,
        attempt: 0,
        part: 0,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: Some(b"z".to_vec()),
        entries: vec![(b"n".to_vec(), b"vn".to_vec())],
    };
    let _ = applier.on_commit(g1, 2, &[entry(4, 0, 1, &absorb)]);
    assert_eq!(applier.group_range(g1), Some(KeyRange { start: Vec::new(), end: Some(b"z".to_vec()) }));
    assert_eq!(
        applier.validate_write_range(
            g1,
            &Request::Put { key: b"zz".to_vec(), value: b"x".to_vec(), prev_kv: false }
        ),
        Some(false)
    );
    assert_eq!(
        applier.validate_write_range(
            g1,
            &Request::Put { key: b"n2".to_vec(), value: b"x".to_vec(), prev_kv: false }
        ),
        Some(true)
    );

    // M1: non-adjacent absorb is rejected at apply time without widening range or marking absorbed.
    let g_left = GroupId(5);
    applier.register_group_with_meta(
        g_left,
        NodeId(0),
        None,
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) }, ..Default::default() },
    );
    let absorb_non_adj = Request::AbsorbChunk {
        source: 6,
        attempt: 0,
        part: 0,
        is_last: true,
        source_start: b"m".to_vec(),
        source_end: Some(b"z".to_vec()),
        entries: vec![(b"n".to_vec(), b"v".to_vec())],
    };
    let (tx_na, mut rx_na) = oneshot::channel();
    applier.on_proposed(g_left, ProposalId(5), absorb_non_adj.encode(), tx_na);
    let _ = applier.on_commit(g_left, 0, &[entry(5, 0, 1, &absorb_non_adj)]);
    applier.on_committed(g_left, ProposalId(5), 0);
    assert!(matches!(
        rx_na.try_recv().unwrap(),
        Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("non-adjacent merge range")))
    ));
    assert_eq!(applier.group_range(g_left), Some(KeyRange { start: Vec::new(), end: Some(b"g".to_vec()) }));
    assert!(!applier.has_absorbed_source(g_left, GroupId(6)));
}

#[test]
fn h5_seal_recovered_incarnations_blocks_stale_incarnation_reply_hijack() {
    let mut applier = MultiApplier::new();
    let gid = GroupId(1);
    applier.register_group(gid, NodeId(0), None);
    applier.seal_recovered_incarnations(gid, 3);

    let put = Request::Put { key: b"k".to_vec(), value: b"v".to_vec(), prev_kv: false };
    let (tx, mut rx) = oneshot::channel();
    applier.on_proposed(gid, ProposalId(1), put.encode(), tx);

    // Incarnation-2 entry reuses ProposalId(1) and identical payload: must NOT hijack slot 0 result!
    let _ = applier.on_commit(gid, 0, &[entry(1, 0, 2, &put)]);
    let _ = applier.on_commit(gid, 1, &[entry(1, 0, 3, &put)]);
    applier.on_committed(gid, ProposalId(1), 1);
    assert_eq!(
        rx.try_recv().unwrap(),
        Reply::Done(Applied { revision: 2, response: Response::Put { prev: None } })
    );

    // Also verify committing at slot 0 with incarnation 2 leaves no hijacked result for slot 0.
    let (tx2, mut rx2) = oneshot::channel();
    applier.on_proposed(gid, ProposalId(2), put.encode(), tx2);
    let _ = applier.on_commit(gid, 2, &[entry(2, 0, 2, &put)]);
    applier.on_committed(gid, ProposalId(2), 2);
    assert!(matches!(rx2.try_recv().unwrap(), Reply::Unknown { .. }));
}

#[test]
fn opus_h2_out_of_range_read_returns_invalid_config() {
    let dir = TempDir::new("h2-read-range");
    let (mut worker, wal, _rx) = make_worker(&dir.0, &[1]);
    let split = Request::Split { key: b"m".to_vec(), child: 2, members: vec![0] };
    let _ = worker.applier.on_commit(GroupId(1), 0, &[entry(1, 0, 1, &split)]);

    let bad_point = worker.applier.read(GroupId(1), &RangeReq::key(b"z"));
    assert_eq!(
        bad_point,
        Some(Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("key outside group range"))))
    );
    let bad_span =
        RangeReq { key: b"a".to_vec(), end: b"z".to_vec(), limit: 0, count_only: false, keys_only: false };
    assert_eq!(worker.applier.validate_read_range(GroupId(1), &bad_span), Some(false));
    let ok_span = RangeReq { end: b"m".to_vec(), ..bad_span };
    assert!(matches!(worker.applier.read(GroupId(1), &ok_span), Some(Reply::Done(_))));

    let (tx, mut rx) = oneshot::channel();
    worker.step(super::ShardEv::Client {
        group: GroupId(1),
        cmd: Cmd::Read { range: RangeReq::key(b"z"), linearizable: true },
        reply: tx,
    });
    assert_eq!(
        rx.try_recv().unwrap(),
        Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("key outside group range")))
    );
    wal.shutdown();
}

#[test]
fn opus_h3_shard_inbox_fires_due_deadline_even_with_queued_events() {
    let (tx, rx) = tmpsc::channel(16);
    tx.try_send(super::ShardEv::WalReady).unwrap();
    let mut inbox = ShardInbox::with_ctrl(rx, CtrlMailbox::default());
    let mut out = Vec::new();
    let past = std::time::Instant::now() - Duration::from_millis(1);
    assert_eq!(inbox.recv(Some(past), &mut out), RecvStatus::Timeout);
    assert!(out.is_empty());
    assert_eq!(inbox.recv(None, &mut out), RecvStatus::Events);
    assert_eq!(out.len(), 1);
}

#[test]
fn h3_peer_snapshot_rejects_invalid_core_state_without_mutating_disk() {
    let dir = TempDir::new("h3-bad-core");
    let (mut worker, wal, _rx) = make_worker(&dir.0, &[1]);
    let snap_dir = super::io_offload::group_dir(&dir.0, GroupId(1));
    std::fs::create_dir_all(&snap_dir).unwrap();
    let snap_file = snap_dir.join("snapshot.bin");
    std::fs::write(&snap_file, b"sentinel-snapshot").unwrap();

    worker.snap_fetches.insert(GroupId(1), (1, std::time::Instant::now()));
    let bad_snap = Bytes::from(encode_group_snapshot_from_kv(
        10,
        b"corrupt-core-state",
        &Kv::default(),
        &GroupMeta::default(),
    ));
    worker.step(super::ShardEv::Peer {
        from: 1,
        frame: PeerFrame::GroupSnapshot { cluster_id: GroupId(1).to_cluster_id(), data: bad_snap },
    });
    assert!(!worker.snap_save_in_flight.contains(&GroupId(1)));
    worker.io_offload.shutdown();
    assert_eq!(std::fs::read(&snap_file).unwrap(), b"sentinel-snapshot");
    wal.shutdown();
}

#[test]
fn opus_h1_hrw_route_key_preserves_surviving_groups_and_rejects_cross_group_txn() {
    let dir = TempDir::new("h1-hrw");
    let bcfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let mut cfg = MultiNodeConfig::new(2, 3, dir.0.clone(), bcfg);
    cfg.bootstrap = true;
    cfg.wal.prefer_io_uring = false;
    let handle = start_multi_node(cfg, Arc::new(Peers::default())).unwrap();

    let before: Vec<(Vec<u8>, GroupId)> = (0..200)
        .map(|i| {
            let k = format!("key-{i}").into_bytes();
            let g = handle.route_key(&k).unwrap();
            (k, g)
        })
        .collect();
    handle.group_ranges.lock().unwrap().remove(&GroupId(2));
    for (k, g) in &before {
        if *g != GroupId(2) {
            assert_eq!(handle.route_key(k), Ok(*g), "HRW reshuffled surviving group key");
        }
    }

    let k1 = before.iter().find(|(_, g)| *g == GroupId(1)).unwrap().0.clone();
    let k3 = before.iter().find(|(_, g)| *g == GroupId(3)).unwrap().0.clone();
    let cross_txn = Cmd::Write(Request::Txn {
        compares: vec![Compare { key: k1.clone(), cmp: Cmp::Equal, target: Target::Version(0) }],
        success: vec![Request::Put { key: k3, value: b"v".to_vec(), prev_kv: false }],
        failure: Vec::new(),
    });
    assert_eq!(super::cli::route_client_cmd(&handle, &cross_txn), Err("ERR cross-group txn not supported"));

    let same_txn = Cmd::Write(Request::Txn {
        compares: vec![Compare { key: k1.clone(), cmp: Cmp::Equal, target: Target::Version(0) }],
        success: vec![Request::Put { key: k1, value: b"v".to_vec(), prev_kv: false }],
        failure: Vec::new(),
    });
    assert_eq!(super::cli::route_client_cmd(&handle, &same_txn), Ok(GroupId(1)));
    handle.shutdown();
}

#[test]
fn group_meta_encodes_members_with_frozen_flag_and_rejects_unknown_flags() {
    let mut meta = GroupMeta {
        range: KeyRange { start: b"a".to_vec(), end: Some(b"z".to_vec()) },
        frozen_for_merge: Some((7, 11)),
        members: vec![NodeId(2), NodeId(0), NodeId(1)],
        ..Default::default()
    };
    meta.completed_splits.insert(
        2,
        crate::multi_apply::CompletedSplit {
            slot: 10,
            range: KeyRange { start: b"m".to_vec(), end: Some(b"z".to_vec()) },
            members: vec![NodeId(0), NodeId(1)],
            seed_kv: Kv::default(),
        },
    );
    meta.absorbed_sources.insert(3, 20);
    meta.aborted_merges.insert((4, 9));

    let mut encoded = encode_group_meta(&meta);
    assert_eq!(decode_group_meta(&encoded), Some(meta.clone()));

    // Flip an unknown flag bit in body[7] and recompute trailing CRC32C: decoder must reject it.
    let crc_off = encoded.len() - 4;
    encoded[7] |= 1 << 5;
    let new_crc = crc32c::crc32c(&encoded[..crc_off]);
    encoded[crc_off..].copy_from_slice(&new_crc.to_le_bytes());
    assert_eq!(decode_group_meta(&encoded), None);

    let empty = GroupMeta::default();
    assert_eq!(decode_group_meta(&encode_group_meta(&empty)), Some(empty));

    let seed_dir = TempDir::new("seed-core-check");
    super::io_offload::save_fresh_seed(&seed_dir.0, GroupId(9), &Kv::default(), &meta).unwrap();
    match super::recovery::load_group_state(&seed_dir.0, GroupId(9)).unwrap() {
        Some(super::recovery::RestoredGroupState::FreshSeed { meta: got, .. }) => {
            assert_eq!(got, meta);
        }
        _ => panic!("expected FreshSeed with GroupMeta"),
    }
    let bad_seed = encode_group_snapshot_from_kv(0, b"non-empty-core", &Kv::default(), &meta);
    std::fs::write(super::io_offload::seed_kv_path(&seed_dir.0, GroupId(9)), &bad_seed).unwrap();
    let err = match super::recovery::load_group_state(&seed_dir.0, GroupId(9)) {
        Err(e) => e,
        Ok(_) => panic!("non-empty seed_kv.bin core payload must fail"),
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn start_multi_node_rejects_empty_wal_with_snapshot_and_restores_custom_split_wire_cluster_id()
-> turmoil::Result {
    // Part 1: empty WAL + existing groups/g-.../snapshot.bin returns InvalidData instead of genesis.
    {
        let dir = TempDir::new("empty-wal-snap");
        let snap_dir = super::io_offload::group_dir(&dir.0, GroupId(1));
        std::fs::create_dir_all(&snap_dir).unwrap();
        std::fs::write(snap_dir.join("snapshot.bin"), b"stale-snapshot").unwrap();
        let bcfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
        let mut cfg = MultiNodeConfig::new(1, 1, dir.0.clone(), bcfg);
        cfg.wal.prefer_io_uring = false;
        let err = start_multi_node(cfg, Arc::new(Peers::default())).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    // Part 2: custom-member split child compacted to snapshot.bin preserves members / wire_cluster_id.
    let dir = TempDir::new("custom-split-wire-id");
    let (parent, child) = (GroupId(1), GroupId(3));
    let base_members = vec![NodeId(0), NodeId(1)];
    let custom_members = vec![NodeId(0), NodeId(1), NodeId(2)];

    let node_base_cfg = |id: u32| {
        let mut cfg = Config::new([1; 16], NodeId(id), base_members.clone(), [id as u8 + 21; 32]);
        cfg.retransmit_interval = std::time::Duration::from_millis(25);
        cfg.hedge_min = std::time::Duration::from_millis(10);
        cfg.hedge_max = std::time::Duration::from_millis(40);
        cfg.follow_interval = Some(std::time::Duration::from_millis(50));
        cfg
    };

    let mut expected_cfg = super::group_config_for(&node_base_cfg(0), child);
    expected_cfg.members = custom_members.clone();
    expected_cfg.leader_order = quepaxa_multi::balanced_leader_order(child, &custom_members);
    let mut probe_shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    probe_shard.create_group(Timestamp(0), GroupSpec::new(child, expected_cfg)).unwrap();
    let expected_wire_cid = probe_shard.group_wire_cluster_id(child).unwrap();
    let mut default_probe = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    default_probe
        .create_group(Timestamp(0), GroupSpec::new(child, super::group_config_for(&node_base_cfg(0), child)))
        .unwrap();
    let default_wire_cid = default_probe.group_wire_cluster_id(child).unwrap();
    assert_ne!(expected_wire_cid, default_wire_cid);

    let handles: Arc<crate::sync::Mutex<Vec<Option<super::MultiNodeHandle>>>> =
        Arc::new(crate::sync::Mutex::new(vec![None, None]));
    let mut b = turmoil::Builder::new();
    b.min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(5))
        .simulation_duration(Duration::from_secs(60))
        .tick_duration(Duration::from_millis(2));
    let mut sim = b.build();

    for id in 0..2u32 {
        let d = dir.0.join(format!("n{id}"));
        let cfg = node_base_cfg(id);
        let hs = handles.clone();
        sim.host(format!("n{id}"), move || {
            let d = d.clone();
            let cfg = cfg.clone();
            let hs = hs.clone();
            async move {
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", 7210)).await?;
                let mut peers = Peers::default();
                let peer_id = 1 - id;
                peers.insert(
                    peer_id,
                    crate::peer_io::peer_link(id, move || {
                        turmoil::net::TcpStream::connect((format!("n{peer_id}"), 7210))
                    }),
                );
                let mut mcfg = MultiNodeConfig::new(2, 1, d, cfg);
                mcfg.bootstrap = true;
                mcfg.wal.segment_size = 64 * 1024;
                mcfg.wal.prefer_io_uring = false;
                mcfg.straggler_durable_bytes = Some(8 * 1024);
                mcfg.straggler_cooldown_ns = Some(0);
                let handle = start_multi_node(mcfg, Arc::new(peers))?;
                crate::peer_io::tcp::spawn_turmoil_inbound_sink(listener, handle.router());
                hs.lock().unwrap()[id as usize] = Some(handle);
                std::future::pending::<turmoil::Result>().await
            }
        });
    }

    let root = dir.0.clone();
    let hs = handles.clone();
    let split_members = custom_members.clone();
    sim.client("driver", async move {
        while hs.lock().unwrap().iter().any(Option::is_none) {
            tokio::time::sleep(Duration::from_millis(10)).await;
            std::thread::sleep(Duration::from_millis(2));
        }
        tokio::time::sleep(Duration::from_millis(35)).await;
        let mut split_rx =
            hs.lock().unwrap()[0].as_ref().unwrap().split_group(parent, child, b"m".to_vec(), split_members);
        let split_res = loop {
            match split_rx.try_recv() {
                Ok(res) => break res,
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => panic!("split waiter dropped"),
            }
        };
        assert!(split_res.is_ok(), "split failed: {split_res:?}");

        let val = vec![b'V'; 12 * 1024];
        for k in [b"z-1".as_slice(), b"z-2".as_slice()] {
            'retry: loop {
                let mut rx = hs.lock().unwrap()[0].as_ref().unwrap().submit_client(
                    child,
                    Cmd::Write(Request::Put { key: k.to_vec(), value: val.clone(), prev_kv: false }),
                );
                for _ in 0..200 {
                    match rx.try_recv() {
                        Ok(Reply::Done(Applied { response: Response::Put { .. }, .. })) => break 'retry,
                        Ok(_) => break,
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(tokio::sync::oneshot::error::TryRecvError::Closed) => break,
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
                std::thread::sleep(Duration::from_millis(2));
            }
        }

        let snap0 = root.join("n0/groups/g-0000000000000003/snapshot.bin");
        let seed0 = root.join("n0/groups/g-0000000000000003/seed_kv.bin");
        for _ in 0..80 {
            if snap0.exists() && !seed0.exists() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("child snapshot.bin never created (snap={} seed={})", snap0.exists(), seed0.exists());
    });
    sim.run()?;
    for h in handles.lock().unwrap().iter_mut().flatten() {
        h.shutdown();
    }

    let n0_dir = dir.0.join("n0");
    match super::recovery::load_group_state(&n0_dir, child).unwrap() {
        Some(super::recovery::RestoredGroupState::Snapshot { meta, .. }) => {
            assert_eq!(meta.members, custom_members);
        }
        _ => panic!("expected compacted Snapshot with custom members"),
    }

    let (ctrl_tx, _ctrl_rx) = tmpsc::channel(16);
    let (msg_tx, _msg_rx) = tmpsc::channel(64);
    let (data_tx, _data_rx) = tmpsc::channel(16);
    let (bulk_tx, mut bulk_rx) = tmpsc::channel(16);
    let mut peers = Peers::default();
    peers.insert(1, crate::peer_io::PeerLink::new(ctrl_tx, msg_tx, data_tx, bulk_tx));
    let mut restart_cfg = MultiNodeConfig::new(2, 1, n0_dir, node_base_cfg(0));
    restart_cfg.wal.prefer_io_uring = false;
    let restarted = start_multi_node(restart_cfg, Arc::new(peers)).unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let frame = rt.block_on(async {
        restarted
            .router()
            .dispatch(1, PeerFrame::GroupSnapshotRequest { cluster_id: expected_wire_cid, slot: 0 })
            .await;
        tokio::time::timeout(Duration::from_secs(5), bulk_rx.recv())
            .await
            .expect("timed out awaiting GroupSnapshot")
            .expect("bulk channel closed")
    });
    restarted.shutdown();
    match frame {
        PeerFrame::GroupSnapshot { cluster_id, .. } => assert_eq!(cluster_id, expected_wire_cid),
        other => panic!("expected GroupSnapshot with custom wire_cluster_id, got {other:?}"),
    }
    Ok(())
}
