//! P0 audit regression tests for KV-C1 (anti-amnesia), KV-C2 (split child seed &
//! range/membership durability), and KV-C3 (absorbed split-child zombie prevention).

use std::collections::BTreeSet;
use std::io;
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Action, Config, Entry, Input, NodeId, ProposalId, Replica, Slot, Timestamp};
use quepaxa_multi::{GroupId, ShardId};

use super::audit_tests::{TempDir, make_worker};
use super::io_offload::{group_dir, seed_kv_path};
use super::recovery::{
    genesis_manifest_path, has_any_group_state, load_genesis_manifest, load_group_state,
    save_genesis_manifest,
};
use super::{MultiNodeConfig, ShardEv, group_config_for, start_multi_node};
use crate::client::{Cmd, Reply};
use crate::kv::Kv;
use crate::multi_apply::{
    CompletedSplit, GroupMeta, KeyRange, MultiApplier, decode_group_meta, encode_group_meta,
    encode_group_snapshot_from_kv,
};
use crate::ops::{Applied, RangeReq, Request, Response};
use crate::peer_io::Peers;
use crate::sync::{Arc, Mutex};
use crate::wal::{WalConfig, WalEngine};

fn entry(id: u64, req: &Request) -> Entry {
    Entry::new(NodeId(0), 1, ProposalId(id), Bytes::from(req.encode()))
}

fn drive_replica(r: &mut Replica, ts: u64) -> Vec<Bytes> {
    let mut durable = Vec::new();
    let mut out = Vec::new();
    loop {
        out.clear();
        r.poll_actions(&mut out);
        let mut progressed = false;
        for a in out.drain(..) {
            if let Action::Persist { id, records, .. } = a {
                durable.extend(records.into_iter().map(quepaxa::Frame::into_bytes));
                r.handle(Timestamp(ts), Input::Persisted(id)).unwrap();
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    durable
}

fn base_cfg(id: u32, members: Vec<NodeId>) -> Config {
    Config::new([1u8; 16], NodeId(id), members, [id as u8 + 11; 32])
}

#[test]
fn kv_c1_completed_genesis_fails_closed_on_wiped_wal_and_rejects_unknown_flags() {
    let dir = TempDir::new("c1-completed-wipe");
    let mut cfg = MultiNodeConfig::new(2, 3, dir.0.clone(), base_cfg(0, vec![NodeId(0)]));
    cfg.bootstrap = true;
    cfg.wal.prefer_io_uring = false;

    let handle = start_multi_node(cfg.clone(), Arc::new(Peers::default())).unwrap();
    // Wait until all 3 initial groups persist their WAL batch and QGEN flips to flags=1.
    let mut sealed = false;
    for _ in 0..100 {
        if matches!(load_genesis_manifest(&dir.0), Ok(None)) {
            sealed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(sealed, "QGEN manifest must seal to GENESIS_FLAG_COMPLETE once initial groups persist");
    assert!(has_any_group_state(&dir.0));
    handle.shutdown();

    // Wipe wal/ completely while keeping genesis_manifest.bin (flags = 1): restart MUST fail closed!
    std::fs::remove_dir_all(dir.0.join("wal")).unwrap();
    std::fs::create_dir_all(dir.0.join("wal")).unwrap();

    cfg.bootstrap = false;
    let err = start_multi_node(cfg.clone(), Arc::new(Peers::default())).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);

    cfg.bootstrap = true;
    let err_boot = start_multi_node(cfg, Arc::new(Peers::default())).unwrap_err();
    assert_eq!(err_boot.kind(), io::ErrorKind::AlreadyExists);

    // Unknown flag value in QGEN must fail closed with InvalidData.
    let mpath = genesis_manifest_path(&dir.0);
    let mut raw = std::fs::read(&mpath).unwrap();
    raw[6..8].copy_from_slice(&2u16.to_le_bytes());
    let crc = crc32c::crc32c(&raw[..16]);
    raw[16..20].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&mpath, raw).unwrap();
    assert_eq!(load_genesis_manifest(&dir.0).unwrap_err().kind(), io::ErrorKind::InvalidData);
}

#[test]
fn kv_c1_in_progress_genesis_recovers_missing_groups_but_fails_with_group_files_and_empty_wal() {
    // 1. Interrupted genesis (flags = 0, no group files) recovers all groups and seals flags = 1.
    let dir = TempDir::new("c1-in-progress");
    save_genesis_manifest(&dir.0, 3).unwrap();
    assert_eq!(load_genesis_manifest(&dir.0).unwrap(), Some(3));

    let mut cfg = MultiNodeConfig::new(2, 3, dir.0.clone(), base_cfg(0, vec![NodeId(0)]));
    cfg.bootstrap = false;
    cfg.wal.prefer_io_uring = false;
    let handle = start_multi_node(cfg.clone(), Arc::new(Peers::default())).unwrap();
    let mut groups = handle.active_groups();
    groups.sort();
    assert_eq!(groups, vec![GroupId(1), GroupId(2), GroupId(3)]);
    for _ in 0..100 {
        if matches!(load_genesis_manifest(&dir.0), Ok(None)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(load_genesis_manifest(&dir.0).unwrap(), None);
    handle.shutdown();

    // 2. Empty WAL + flags = 0 + existing snapshot.bin must fail closed with InvalidData.
    let dir2 = TempDir::new("c1-in-progress-with-snap");
    save_genesis_manifest(&dir2.0, 2).unwrap();
    let gdir = group_dir(&dir2.0, GroupId(1));
    std::fs::create_dir_all(&gdir).unwrap();
    std::fs::write(gdir.join("snapshot.bin"), b"existing-snap").unwrap();
    let mut cfg2 = MultiNodeConfig::new(1, 2, dir2.0.clone(), base_cfg(0, vec![NodeId(0)]));
    cfg2.wal.prefer_io_uring = false;
    let err = start_multi_node(cfg2, Arc::new(Peers::default())).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn kv_c2_snapshot_catchup_persists_seed_kv_and_failure_does_not_fence_parent() {
    let dir = TempDir::new("c2-catchup-seed");
    let (mut worker, wal, mut rx) = make_worker(&dir.0, &[1]);
    worker.set_known_groups(Arc::new(Mutex::new([GroupId(1)].into_iter().collect())));
    worker.set_group_ranges(Arc::new(Mutex::new([(GroupId(1), KeyRange::default())].into_iter().collect())));

    // Build parent state with keys on both sides of "m" and apply Split(key="m", child=2).
    let mut parent_applier = MultiApplier::new();
    parent_applier.register_group(GroupId(1), NodeId(0), None);
    for (slot, (k, v)) in [(0, (b"a-1", b"va")), (1, (b"m-1", b"vm")), (2, (b"z-1", b"vz"))] {
        let req = Request::Put { key: k.to_vec(), value: v.to_vec(), prev_kv: false };
        let _ = parent_applier.on_commit(GroupId(1), slot, &[entry(slot + 1, &req)]);
    }
    let split = Request::Split { key: b"m".to_vec(), child: 2, members: vec![0, 1, 2] };
    let _ = parent_applier.on_commit(GroupId(1), 3, &[entry(4, &split)]);
    let (_, parent_meta) = parent_applier.group_metas().into_iter().next().unwrap();

    // Verify QRNG round-trip preserves CompletedSplit::seed_kv.
    let decoded = decode_group_meta(&encode_group_meta(&parent_meta)).unwrap();
    assert_eq!(decoded, parent_meta);
    let cs2 = decoded.completed_splits.get(&2).unwrap();
    assert_eq!(cs2.seed_kv.get(b"m-1").map(|e| &*e.value), Some(b"vm".as_slice()));
    assert_eq!(cs2.seed_kv.get(b"z-1").map(|e| &*e.value), Some(b"vz".as_slice()));
    assert_eq!(cs2.seed_kv.get(b"a-1"), None);

    // Donor CoreState for Group 1.
    let donor_cfg = group_config_for(&worker.base_cfg, GroupId(1));
    let mut donor = Replica::bootstrap(donor_cfg, Timestamp(0)).unwrap();
    drive_replica(&mut donor, 1);
    donor.propose(Timestamp(2), Bytes::from_static(b"x")).unwrap();
    drive_replica(&mut donor, 3);
    let core = donor.core_state();

    worker.step(ShardEv::PeerSnapshotSaved {
        group: GroupId(1),
        through: Slot(0),
        core,
        kv: Kv::default(),
        meta: parent_meta,
        bytes: Bytes::from_static(b"snap"),
        saved: Ok(true),
    });

    // Offloaded SaveSplitSeed emits SplitSeedSaved back to worker channel.
    worker.io_offload.shutdown();
    while let Ok(ev) = rx.try_recv() {
        worker.step(ev);
    }

    assert!(seed_kv_path(&dir.0, GroupId(2)).exists(), "catch-up child must persist seed_kv.bin");
    assert!(worker.shard.contains_group(GroupId(2)));
    assert_eq!(worker.applier.group_range(GroupId(2)), Some(KeyRange { start: b"m".to_vec(), end: None }));
    match worker.applier.read(GroupId(2), &RangeReq::key(b"z-1")) {
        Some(Reply::Done(Applied { response: Response::Range { kvs, .. }, .. })) => {
            assert_eq!(kvs.len(), 1);
            assert_eq!(&*kvs[0].1.value, b"vz");
        }
        other => panic!("expected split child key z-1 from seed_kv, got {other:?}"),
    }
    match load_group_state(&dir.0, GroupId(2)).unwrap() {
        Some(super::recovery::RestoredGroupState::FreshSeed { kv, meta }) => {
            assert_eq!(meta.members, vec![NodeId(0), NodeId(1), NodeId(2)]);
            assert_eq!(kv.get(b"m-1").map(|e| &*e.value), Some(b"vm".as_slice()));
        }
        _ => panic!("expected FreshSeed on disk for child 2"),
    }

    // Failure during catch-up SaveSplitSeed must release known_groups and NOT fence parent Group 1.
    let g9 = group_dir(&dir.0, GroupId(9));
    std::fs::create_dir_all(&g9).unwrap();
    std::fs::write(g9.join("snapshot.bin"), b"stale-snap").unwrap();
    let mut bad_meta = GroupMeta::default();
    bad_meta.completed_splits.insert(
        9,
        CompletedSplit {
            slot: 0,
            range: KeyRange { start: b"z".to_vec(), end: None },
            members: vec![NodeId(0)],
            seed_kv: Kv::default(),
        },
    );
    let mut spec9 = group_config_for(&worker.base_cfg, GroupId(9));
    spec9.members = vec![NodeId(0)];
    worker.step(ShardEv::SplitSeedSaved {
        now: Timestamp(10),
        spec: Box::new(quepaxa_multi::GroupSpec::new(GroupId(9), spec9)),
        kv: Kv::default(),
        meta: bad_meta,
        marker: None,
        parent_group: GroupId(1),
        fence_parent_on_err: false,
        ok: false,
        reply: None,
    });
    assert!(
        worker.shard.propose(Timestamp(20), GroupId(1), Bytes::from_static(b"ok")).is_ok(),
        "parent Group 1 must not be fenced on catch-up SaveSplitSeed error"
    );
    assert!(worker.reserve_known_group(GroupId(9)), "known_groups(9) must be released on catch-up err");
    wal.shutdown();
}

#[test]
fn kv_c2_reconcile_recovered_lifecycles_persists_seed_kv_and_survives_restart() {
    let dir = TempDir::new("c2-restart-reconcile");
    let bcfg = base_cfg(0, vec![NodeId(0)]);

    // Prepare WAL + snapshot.bin for Group 1 containing CompletedSplit(child=2, seed_kv, members).
    let g1_cfg = group_config_for(&bcfg, GroupId(1));
    let mut r1 = Replica::bootstrap(g1_cfg, Timestamp(0)).unwrap();
    let durable = drive_replica(&mut r1, 1);
    r1.propose(Timestamp(2), Bytes::from_static(b"s")).unwrap();
    let mut durable_all = durable;
    durable_all.extend(drive_replica(&mut r1, 3));
    let core = r1.core_state();

    let mut wcfg = WalConfig::new(dir.0.join("wal"));
    wcfg.prefer_io_uring = false;
    let (wal, _) = WalEngine::open(wcfg, |_, _, _| {}).unwrap();
    let frames: Vec<quepaxa::Frame> = durable_all.into_iter().map(quepaxa::Frame::from_bytes).collect();
    let batch = quepaxa_multi::PersistBatch {
        id: quepaxa_multi::BatchPersistId(1),
        groups: vec![quepaxa_multi::GroupPersist {
            group: GroupId(1),
            persist_id: quepaxa::PersistId(1),
            records: frames,
            mode: quepaxa::PersistMode::Append,
        }],
    };
    wal.submit_batch(ShardId(0), batch).unwrap();
    wal.shutdown();

    let mut child_kv = Kv::default();
    let rev = child_kv.next_revision();
    child_kv.put(b"z-key", b"z-val", rev);
    let mut meta1 =
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }, ..Default::default() };
    meta1.completed_splits.insert(
        2,
        CompletedSplit {
            slot: 0,
            range: KeyRange { start: b"m".to_vec(), end: None },
            members: vec![NodeId(0), NodeId(2)],
            seed_kv: child_kv,
        },
    );
    let g1_dir = group_dir(&dir.0, GroupId(1));
    std::fs::create_dir_all(&g1_dir).unwrap();
    std::fs::write(
        g1_dir.join("snapshot.bin"),
        encode_group_snapshot_from_kv(0, &core, &Kv::default(), &meta1),
    )
    .unwrap();

    // First restart reconciles Group 2 and persists its seed_kv.bin before registration.
    let mut cfg = MultiNodeConfig::new(2, 1, dir.0.clone(), bcfg.clone());
    cfg.wal.prefer_io_uring = false;
    let handle1 = start_multi_node(cfg.clone(), Arc::new(Peers::default())).unwrap();
    assert!(seed_kv_path(&dir.0, GroupId(2)).exists());
    match handle1
        .submit_client(GroupId(2), Cmd::Read { range: RangeReq::key(b"z-key"), linearizable: false })
        .blocking_recv()
        .unwrap()
    {
        Reply::Done(Applied { response: Response::Range { kvs, .. }, .. }) => {
            assert_eq!(kvs.len(), 1);
            assert_eq!(&*kvs[0].1.value, b"z-val");
        }
        other => panic!("expected z-key after reconcile restart, got {other:?}"),
    }
    handle1.shutdown();

    // Second restart loads Group 2 cleanly with keys, range, and custom members intact.
    let handle2 = start_multi_node(cfg, Arc::new(Peers::default())).unwrap();
    assert_eq!(handle2.route_key(b"a"), Ok(GroupId(1)));
    assert_eq!(handle2.route_key(b"z-key"), Ok(GroupId(2)));
    match handle2
        .submit_client(GroupId(2), Cmd::Read { range: RangeReq::key(b"z-key"), linearizable: false })
        .blocking_recv()
        .unwrap()
    {
        Reply::Done(Applied { response: Response::Range { kvs, .. }, .. }) => {
            assert_eq!(&*kvs[0].1.value, b"z-val");
        }
        other => panic!("expected z-key on second restart, got {other:?}"),
    }
    match load_group_state(&dir.0, GroupId(2)).unwrap() {
        Some(super::recovery::RestoredGroupState::FreshSeed { meta, .. }) => {
            assert_eq!(meta.members, vec![NodeId(0), NodeId(2)]);
        }
        _ => panic!("expected FreshSeed preserving custom members"),
    }
    handle2.shutdown();
}

#[test]
fn kv_c3_absorbed_split_child_never_resurrects_on_snapshot_or_restart() {
    // Part A: Peer snapshot carrying both completed_splits[2] and absorbed_sources[2] + late
    // parent snapshot after !had_group retire never resurrects child.
    let dir = TempDir::new("c3-snap-zombie");
    let (mut worker, wal, mut rx) = make_worker(&dir.0, &[1]);
    worker.set_known_groups(Arc::new(Mutex::new(BTreeSet::from([GroupId(1)]))));

    let mut donor = Replica::bootstrap(group_config_for(&worker.base_cfg, GroupId(1)), Timestamp(0)).unwrap();
    drive_replica(&mut donor, 1);
    donor.propose(Timestamp(2), Bytes::from_static(b"k")).unwrap();
    drive_replica(&mut donor, 3);
    let core = donor.core_state();

    // Retire Group 4 when !had_group first, then replay parent snapshot listing completed_splits[4].
    worker.step(ShardEv::RetireAbsorbedSource { source: GroupId(4) });
    let mut meta = GroupMeta::default();
    meta.absorbed_sources.insert(2, 5);
    meta.completed_splits.insert(
        2,
        CompletedSplit {
            slot: 1,
            range: KeyRange { start: b"m".to_vec(), end: None },
            members: vec![NodeId(0)],
            seed_kv: Kv::default(),
        },
    );
    meta.completed_splits.insert(
        4,
        CompletedSplit {
            slot: 2,
            range: KeyRange { start: b"z".to_vec(), end: None },
            members: vec![NodeId(0)],
            seed_kv: Kv::default(),
        },
    );
    worker.step(ShardEv::PeerSnapshotSaved {
        group: GroupId(1),
        through: Slot(0),
        core,
        kv: Kv::default(),
        meta,
        bytes: Bytes::from_static(b"snap"),
        saved: Ok(true),
    });
    worker.io_offload.shutdown();
    while let Ok(ev) = rx.try_recv() {
        worker.step(ev);
    }
    assert!(!worker.shard.contains_group(GroupId(2)));
    assert!(!worker.shard.contains_group(GroupId(4)));
    assert!(!seed_kv_path(&dir.0, GroupId(2)).exists());
    assert!(!seed_kv_path(&dir.0, GroupId(4)).exists());
    wal.shutdown();

    let rec = crate::wal::format::recover_dir(&dir.0.join("wal")).unwrap();
    assert!(rec.tombstones.contains(&GroupId(2)));
    assert!(rec.tombstones.contains(&GroupId(4)));

    // Part B: Startup two-pass reconcile_recovered_lifecycles across Group 1 (completed_splits[2])
    // and Group 3 (absorbed_sources[2]) must retire/tombstone Group 2 without resurrecting it.
    let dir2 = TempDir::new("c3-restart-zombie");
    let bcfg = base_cfg(0, vec![NodeId(0)]);
    let mut wcfg2 = WalConfig::new(dir2.0.join("wal"));
    wcfg2.prefer_io_uring = false;
    let (wal2, _) = WalEngine::open(wcfg2, |_, _, _| {}).unwrap();
    for (bid, raw_g) in [(1u64, 1u64), (2, 3)] {
        let gid = GroupId(raw_g);
        let mut r = Replica::bootstrap(group_config_for(&bcfg, gid), Timestamp(0)).unwrap();
        let d = drive_replica(&mut r, 1);
        let frames: Vec<quepaxa::Frame> = d.into_iter().map(quepaxa::Frame::from_bytes).collect();
        wal2.submit_batch(
            ShardId(0),
            quepaxa_multi::PersistBatch {
                id: quepaxa_multi::BatchPersistId(bid),
                groups: vec![quepaxa_multi::GroupPersist {
                    group: gid,
                    persist_id: quepaxa::PersistId(1),
                    records: frames,
                    mode: quepaxa::PersistMode::Append,
                }],
            },
        )
        .unwrap();
    }
    wal2.shutdown();

    let mut m1 =
        GroupMeta { range: KeyRange { start: Vec::new(), end: Some(b"m".to_vec()) }, ..Default::default() };
    m1.completed_splits.insert(
        2,
        CompletedSplit {
            slot: 0,
            range: KeyRange { start: b"m".to_vec(), end: Some(b"z".to_vec()) },
            members: vec![NodeId(0)],
            seed_kv: Kv::default(),
        },
    );
    let mut m3 = GroupMeta { range: KeyRange { start: b"m".to_vec(), end: None }, ..Default::default() };
    m3.absorbed_sources.insert(2, 1);
    for (raw_g, meta) in [(1u64, m1), (3, m3)] {
        let gid = GroupId(raw_g);
        let mut r = Replica::bootstrap(group_config_for(&bcfg, gid), Timestamp(0)).unwrap();
        drive_replica(&mut r, 1);
        r.propose(Timestamp(2), Bytes::from_static(b"x")).unwrap();
        drive_replica(&mut r, 3);
        let gdir = group_dir(&dir2.0, gid);
        std::fs::create_dir_all(&gdir).unwrap();
        std::fs::write(
            gdir.join("snapshot.bin"),
            encode_group_snapshot_from_kv(0, &r.core_state(), &Kv::default(), &meta),
        )
        .unwrap();
    }

    let mut cfg2 = MultiNodeConfig::new(2, 1, dir2.0.clone(), bcfg);
    cfg2.wal.prefer_io_uring = false;
    let h = start_multi_node(cfg2, Arc::new(Peers::default())).unwrap();
    let mut active = h.active_groups();
    active.sort();
    assert_eq!(active, vec![GroupId(1), GroupId(3)]);
    assert!(!seed_kv_path(&dir2.0, GroupId(2)).exists());
    h.shutdown();

    let rec2 = crate::wal::format::recover_dir(&dir2.0.join("wal")).unwrap();
    assert!(rec2.tombstones.contains(&GroupId(2)));
}

#[test]
fn kv_c1_empty_wal_with_orphan_split_seed_fails_closed() {
    for flags in [0u16, 1u16] {
        let dir = TempDir::new("c1-empty-wal-seed");
        save_genesis_manifest(&dir.0, 1).unwrap();
        if flags == 1 {
            super::recovery::complete_genesis_manifest(&dir.0, 1).unwrap();
        }
        super::io_offload::save_fresh_seed(&dir.0, GroupId(2), &Kv::default(), &GroupMeta::default())
            .unwrap();
        let mut cfg = MultiNodeConfig::new(1, 1, dir.0.clone(), base_cfg(0, vec![NodeId(0)]));
        cfg.wal.prefer_io_uring = false;
        let err = start_multi_node(cfg, Arc::new(Peers::default())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
