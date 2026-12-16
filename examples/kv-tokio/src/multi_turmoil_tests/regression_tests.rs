//! Regression tests for split-child Slot(0) apply/persistence and snapshot permit cleanup.

use std::sync::Arc;
use std::time::Duration;

use quepaxa::{NodeId, Slot};
use quepaxa_multi::{GroupId, SnapshotBudgetConfig, SnapshotRequest};
use tokio::sync::mpsc as tmpsc;

use super::{
    NodeSlots, TempDir, await_lifecycle, await_reply, base_cfg, get_eq, host_start_node, large_payload_cfg,
    put_ok, sim,
};
use crate::client::{Cmd, Reply};
use crate::multi_node::{MultiNodeConfig, ShardEv, SnapshotCoordinator, start_multi_node};
use crate::ops::{Applied, RangeReq, Request, Response};
use crate::peer_io::Peers;

#[test]
fn split_child_first_write_at_slot_zero_is_applied() -> turmoil::Result {
    let dir = TempDir::new("reg-split-slot0");
    let slots = NodeSlots::new(3);
    let mut sim = sim(1, 5);
    for id in 0..3u32 {
        host_start_node(&mut sim, id, 3, 2, 1, dir.path().join(format!("n{id}")), slots.clone());
    }

    let c_slots = slots.clone();
    sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        let (parent, child) = (GroupId(1), GroupId(10));
        let members = vec![NodeId(0), NodeId(1), NodeId(2)];

        put_ok(&c_slots, 0, parent, b"a-1", b"va").await;
        put_ok(&c_slots, 0, parent, b"m-1", b"vm").await;

        for rx in c_slots.split_all(parent, child, b"m", &members) {
            assert!(await_lifecycle(rx).await.is_ok());
        }
        tokio::time::sleep(Duration::from_millis(30)).await;

        let reply = await_reply(c_slots.submit(
            0,
            child,
            Cmd::Write(Request::Put { key: b"n-1".to_vec(), value: b"vn".to_vec(), prev_kv: false }),
        ))
        .await;
        assert!(
            matches!(reply, Reply::Done(Applied { response: Response::Put { .. }, .. })),
            "first write at Slot(0) on split child must apply cleanly, got {reply:?}"
        );
        get_eq(&c_slots, 1, child, b"n-1", Some(b"vn")).await;
        Ok(())
    });

    let res = sim.run();
    slots.shutdown_all();
    res
}

#[test]
fn split_child_kv_survives_restart_before_compaction() -> turmoil::Result {
    let dir = TempDir::new("reg-split-restart");
    let slots = NodeSlots::new(3);
    let mut sim = sim(1, 5);
    for id in 0..3u32 {
        host_start_node(&mut sim, id, 3, 2, 1, dir.path().join(format!("n{id}")), slots.clone());
    }

    let c_slots = slots.clone();
    sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        let (parent, child) = (GroupId(1), GroupId(10));
        let members = vec![NodeId(0), NodeId(1), NodeId(2)];

        put_ok(&c_slots, 0, parent, b"m-1", b"vm").await;
        for rx in c_slots.split_all(parent, child, b"m", &members) {
            assert!(await_lifecycle(rx).await.is_ok());
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        get_eq(&c_slots, 0, child, b"m-1", Some(b"vm")).await;
        Ok(())
    });

    let res = sim.run();
    slots.shutdown_all();
    res?;

    let restart = start_multi_node(
        MultiNodeConfig::new(2, 1, dir.path().join("n0"), base_cfg(0, 3)),
        Arc::new(Peers::default()),
    )?;
    let reply = restart
        .submit_client(GroupId(10), Cmd::Read { range: RangeReq::key(b"m-1"), linearizable: false })
        .blocking_recv()
        .unwrap();
    restart.shutdown();
    match reply {
        Reply::Done(Applied { response: Response::Range { kvs, .. }, .. })
            if kvs.first().is_some_and(|kv| kv.1.value.as_ref() == b"vm") => {}
        other => panic!("split child lost split KV state across restart: {other:?}"),
    }
    Ok(())
}

#[test]
fn snapshot_coordinator_releases_permit_when_shard_channel_full_or_closed() {
    let coord = SnapshotCoordinator::new(SnapshotBudgetConfig::new(1, 1024));
    let (tx0, mut rx0) = tmpsc::channel::<ShardEv>(1);
    let (tx1, rx1) = tmpsc::channel::<ShardEv>(1);
    drop(rx1);
    tx0.try_send(ShardEv::WalReady).unwrap();

    let p1 = coord
        .request(SnapshotRequest {
            group: GroupId(2),
            peer: NodeId(1),
            through: Slot(1),
            estimated_bytes: 256,
        })
        .unwrap();
    assert!(
        coord
            .request(SnapshotRequest {
                group: GroupId(0),
                peer: NodeId(2),
                through: Slot(1),
                estimated_bytes: 256,
            })
            .is_none()
    );
    assert!(
        coord
            .request(SnapshotRequest {
                group: GroupId(1),
                peer: NodeId(3),
                through: Slot(1),
                estimated_bytes: 256,
            })
            .is_none()
    );

    coord.release_and_notify(p1.id, &[tx0, tx1]);
    let _ = rx0.try_recv();
    assert_eq!(coord.stats(), (0, 0, 0), "SnapshotCoordinator leaked permit when try_send failed");
}

#[test]
fn compacted_snapshot_kv_survives_restart_when_wal_already_compacted() {
    use quepaxa::{Config, Timestamp};
    use quepaxa_multi::{GroupSpec, MultiAction, MultiShard, MultiShardConfig, ShardId};

    let dir = TempDir::new("reg-compact-restart");
    let gid = GroupId(1);
    let bcfg = Config::new([1u8; 16], NodeId(0), vec![NodeId(0)], [7u8; 32]);
    let gcfg = crate::multi_node::group_config_for(&bcfg, gid);

    // Build a compacted group state on disk: WAL holds the post-compact checkpoint (`replace: true`)
    // and `snapshot.bin` holds the compacted KV at `through`.
    let (wal, _) =
        crate::wal::WalEngine::open(crate::wal::WalConfig::new(dir.path().join("wal")), |_, _, _| {})
            .unwrap();
    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    shard.create_group(Timestamp(0), GroupSpec::new(gid, gcfg)).unwrap();
    let mut applier = crate::multi_apply::MultiApplier::new();
    applier.register_group(gid, NodeId(0), None);

    let mut acts = Vec::new();
    let mut drain = |shard: &mut MultiShard, applier: &mut crate::multi_apply::MultiApplier| loop {
        acts.clear();
        shard.poll_actions(&mut acts);
        if acts.is_empty() {
            break;
        }
        for a in acts.drain(..) {
            match a {
                MultiAction::Persist(b) => {
                    let bid = b.id;
                    wal.submit_batch(ShardId(0), b).unwrap();
                    let _ = shard.handle_persisted(Timestamp(1), bid);
                }
                MultiAction::Commit { group, slot, entries } => {
                    applier.on_commit(group, slot.0, &entries);
                }
                MultiAction::Committed { group, id, slot } => applier.on_committed(group, id, slot.0),
                _ => {}
            }
        }
    };
    drain(&mut shard, &mut applier);

    for i in 0..3u8 {
        let req = Request::Put { key: vec![b'k', i], value: vec![b'v', i], prev_kv: false };
        let id = shard.propose(Timestamp(10 + u64::from(i)), gid, bytes::Bytes::from(req.encode())).unwrap();
        let (tx, _rx) = tokio::sync::oneshot::channel();
        applier.on_proposed(gid, id, req.encode(), tx);
        drain(&mut shard, &mut applier);
    }

    let (through, core) = shard.group_core_state(gid).unwrap();
    let snap_bytes = applier.encode_group_snapshot(gid, through.0, &core).unwrap();
    let snap_dir = dir.path().join("groups").join(format!("g-{:016x}", gid.0));
    std::fs::create_dir_all(&snap_dir).unwrap();
    assert!(crate::storage::SnapshotWriter::new(&snap_dir).save(through.0, &snap_bytes).unwrap());
    shard.compact_group(Timestamp(20), gid, through, core).unwrap();
    drain(&mut shard, &mut applier);
    wal.shutdown();

    // Restart with `start_multi_node`: WAL already reflects `compact_group` (`emitted_index > through`),
    // so `install_snapshot` returns `Ok(false)`. `snapshot.bin` KV MUST still be loaded!
    let restart = start_multi_node(
        MultiNodeConfig::new(1, 1, dir.path().to_path_buf(), bcfg),
        Arc::new(Peers::default()),
    )
    .unwrap();
    let reply = restart
        .submit_client(gid, Cmd::Read { range: RangeReq::key(b"k\x00"), linearizable: false })
        .blocking_recv()
        .unwrap();
    restart.shutdown();

    match reply {
        Reply::Done(Applied { response: Response::Range { kvs, .. }, .. })
            if kvs.first().is_some_and(|kv| kv.1.value.as_ref() == b"v\x00") => {}
        other => panic!("compacted snapshot KV wiped on restart when WAL already compacted: {other:?}"),
    }
}

#[test]
fn h1_merge_source_over_1_5_mib_kv_data_chunks_cleanly() -> turmoil::Result {
    let dir = TempDir::new("reg-merge-large");
    let slots = NodeSlots::new(3);
    let mut sim = sim(1, 5);
    for id in 0..3u32 {
        let d = dir.path().join(format!("n{id}"));
        let sl = slots.clone();
        sim.host(format!("n{id}"), move || {
            let d = d.clone();
            let sl = sl.clone();
            async move {
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", super::PORT)).await?;
                let peers = super::turmoil_peers(id, 3);
                let mut mcfg = MultiNodeConfig::new(2, 1, d, large_payload_cfg(id, 3));
                mcfg.bootstrap = true;
                mcfg.wal.segment_size = 256 * 1024;
                mcfg.wal.prefer_io_uring = false;
                let handle = start_multi_node(mcfg, peers)?;
                crate::peer_io::tcp::spawn_turmoil_inbound_sink(listener, handle.router());
                sl.set(id as usize, handle);
                std::future::pending::<turmoil::Result>().await
            }
        });
    }

    let c_slots = slots.clone();
    sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        let (parent, child) = (GroupId(1), GroupId(10));
        let members = vec![NodeId(0), NodeId(1), NodeId(2)];

        put_ok(&c_slots, 0, parent, b"a-keep", b"va").await;
        for rx in c_slots.split_all(parent, child, b"m", &members) {
            assert!(await_lifecycle(rx).await.is_ok());
        }
        tokio::time::sleep(Duration::from_millis(30)).await;

        // Write ~1.92 MiB (> 1.5 MiB and > max_batch_bytes) into `child` before merging into `parent`.
        let big_val = vec![b'B'; 96 * 1024];
        for i in 0..20u32 {
            let k = format!("m-big-{i:02}");
            put_ok(&c_slots, (i % 3) as usize, child, k.as_bytes(), &big_val).await;
        }

        let merge_res = await_lifecycle(c_slots.merge_one(0, child, parent)).await;
        assert!(merge_res.is_ok(), "large >1.5 MiB merge failed: {merge_res:?}");

        get_eq(&c_slots, 2, parent, b"a-keep", Some(b"va")).await;
        get_eq(&c_slots, 1, parent, b"m-big-00", Some(&big_val)).await;
        get_eq(&c_slots, 2, parent, b"m-big-19", Some(&big_val)).await;
        Ok(())
    });

    let res = sim.run();
    slots.shutdown_all();
    res
}
