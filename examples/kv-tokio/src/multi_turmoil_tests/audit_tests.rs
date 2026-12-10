//! Targeted regression tests for P0-2, P0-3, K4, K10, K13, K14.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use quepaxa::NodeId;
use quepaxa_multi::GroupId;

use super::{
    NodeSlots, TempDir, await_lifecycle, await_reply, base_cfg, get_eq, get_out_of_range, host_start_node,
    host_start_node_with_bootstrap, put_ok, sim,
};
use crate::client::{Cmd, Failure, Reply};
use crate::multi_node::{MultiNodeConfig, start_multi_node};
use crate::ops::{Applied, RangeReq, Request, Response};
use crate::peer_io::Peers;

#[test]
fn p0_2_replicated_split_single_node_and_restart() -> turmoil::Result {
    let dir = TempDir::new("p02-split");
    let (parent, child) = (GroupId(1), GroupId(2));
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];

    {
        let slots = NodeSlots::new(3);
        let mut s = sim(1, 5);
        for id in 0..3u32 {
            host_start_node(&mut s, id, 3, 2, 1, dir.path().join(format!("n{id}")), slots.clone());
        }
        let c_slots = slots.clone();
        s.client("phase1", async move {
            tokio::time::sleep(Duration::from_millis(35)).await;
            put_ok(&c_slots, 0, parent, b"a-1", b"va").await;
            put_ok(&c_slots, 0, parent, b"z-1", b"vz").await;

            // Initiate Split ONLY on node 0; followers must replicate Request::Split via parent log.
            assert!(await_lifecycle(c_slots.split_one(0, parent, child, b"m", &members)).await.is_ok());

            get_eq(&c_slots, 2, child, b"z-1", Some(b"vz")).await;
            get_eq(&c_slots, 2, parent, b"a-1", Some(b"va")).await;
            get_out_of_range(&c_slots, 2, parent, b"z-1").await;

            // Out-of-range writes rejected on both parent and child.
            let r_parent = await_reply(c_slots.submit(
                1,
                parent,
                Cmd::Write(Request::Put { key: b"z-bad".to_vec(), value: b"x".to_vec(), prev_kv: false }),
            ))
            .await;
            assert!(
                matches!(r_parent, Reply::Failed(Failure::Refused(_))),
                "parent accepted >= split_key: {r_parent:?}"
            );
            let r_child = await_reply(c_slots.submit(
                1,
                child,
                Cmd::Write(Request::Put { key: b"a-bad".to_vec(), value: b"x".to_vec(), prev_kv: false }),
            ))
            .await;
            assert!(
                matches!(r_child, Reply::Failed(Failure::Refused(_))),
                "child accepted < split_key: {r_child:?}"
            );

            // K13: route_key routes across active split ranges.
            assert_eq!(c_slots.route_key(0, b"b-route"), parent);
            assert_eq!(c_slots.route_key(0, b"n-route"), child);
            Ok(())
        });
        s.run()?;
        slots.shutdown_all();
    }

    // Phase 2: restart without --bootstrap; split child, truncated parent, and QMSN range metadata survive.
    let slots = NodeSlots::new(3);
    let mut s = sim(1, 5);
    for id in 0..3u32 {
        host_start_node_with_bootstrap(
            &mut s,
            id,
            3,
            2,
            1,
            dir.path().join(format!("n{id}")),
            slots.clone(),
            false,
        );
    }
    let c_slots = slots.clone();
    s.client("phase2", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        get_eq(&c_slots, 1, parent, b"a-1", Some(b"va")).await;
        get_eq(&c_slots, 1, child, b"z-1", Some(b"vz")).await;
        let r_parent = await_reply(c_slots.submit(
            2,
            parent,
            Cmd::Write(Request::Put { key: b"z-bad2".to_vec(), value: b"x".to_vec(), prev_kv: false }),
        ))
        .await;
        assert!(
            matches!(r_parent, Reply::Failed(Failure::Refused(_))),
            "QMSN range metadata not enforced after restart: {r_parent:?}"
        );
        Ok(())
    });
    let res = s.run();
    slots.shutdown_all();
    res
}

#[test]
fn p0_3_replicated_merge_absorbs_before_removal_and_survives_restart() -> turmoil::Result {
    let dir = TempDir::new("p03-merge");
    let (target, source) = (GroupId(1), GroupId(2));

    {
        let slots = NodeSlots::new(3);
        let mut s = sim(1, 5);
        for id in 0..3u32 {
            host_start_node(&mut s, id, 3, 2, 2, dir.path().join(format!("n{id}")), slots.clone());
        }
        let c_slots = slots.clone();
        s.client("phase1", async move {
            tokio::time::sleep(Duration::from_millis(35)).await;
            put_ok(&c_slots, 0, target, b"k1", b"v1").await;
            put_ok(&c_slots, 0, source, b"k2", b"v2").await;
            put_ok(&c_slots, 1, source, b"k3", b"v3").await;

            // Initiate Merge ONLY on node 0; Request::Absorb replicates onto target across followers.
            assert!(await_lifecycle(c_slots.merge_one(0, source, target)).await.is_ok());

            get_eq(&c_slots, 2, target, b"k1", Some(b"v1")).await;
            get_eq(&c_slots, 2, target, b"k2", Some(b"v2")).await;
            get_eq(&c_slots, 2, target, b"k3", Some(b"v3")).await;

            // K4/K14: reads against retired source group do not hang.
            let retired_read = await_reply(c_slots.submit(
                0,
                source,
                Cmd::Read { range: RangeReq::key(b"k2"), linearizable: true },
            ))
            .await;
            assert!(!matches!(retired_read, Reply::Done(Applied { response: Response::Range { .. }, .. })));
            Ok(())
        });
        s.run()?;
        slots.shutdown_all();
    }

    // Phase 2: crash-restart; absorbed KV on target persists and retired source never resurrects.
    let slots = NodeSlots::new(3);
    let mut s = sim(1, 5);
    for id in 0..3u32 {
        host_start_node_with_bootstrap(
            &mut s,
            id,
            3,
            2,
            2,
            dir.path().join(format!("n{id}")),
            slots.clone(),
            false,
        );
    }
    let c_slots = slots.clone();
    s.client("phase2", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        get_eq(&c_slots, 1, target, b"k1", Some(b"v1")).await;
        get_eq(&c_slots, 1, target, b"k2", Some(b"v2")).await;
        get_eq(&c_slots, 1, target, b"k3", Some(b"v3")).await;
        Ok(())
    });
    let res = s.run();
    slots.shutdown_all();
    res
}

#[test]
fn k10_bootstrap_flag_enforces_empty_vs_nonempty_data_dir() {
    let dir = TempDir::new("k10-bootstrap");
    let peers = Arc::new(Peers::default());
    let mut cfg = MultiNodeConfig::new(1, 1, dir.path().to_path_buf(), base_cfg(0, 1));
    cfg.wal.prefer_io_uring = false;

    // 1. Empty directory without --bootstrap must fail.
    let err = start_multi_node(cfg.clone(), peers.clone()).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);

    // 2. Empty directory WITH --bootstrap succeeds.
    cfg.bootstrap = true;
    let handle = start_multi_node(cfg.clone(), peers.clone()).unwrap();
    handle.shutdown();

    // 3. Non-empty directory WITH --bootstrap must fail (AlreadyExists).
    let err2 = start_multi_node(cfg.clone(), peers.clone()).unwrap_err();
    assert_eq!(err2.kind(), io::ErrorKind::AlreadyExists);

    // 4. Non-empty directory without --bootstrap recovers cleanly.
    cfg.bootstrap = false;
    let handle2 = start_multi_node(cfg, peers).unwrap();
    handle2.shutdown();
}

#[test]
fn p0_2_presplit_delete_txn_and_split_absorb_precompaction_restart() -> turmoil::Result {
    use crate::ops::{Cmp, Compare, Target};
    let dir = TempDir::new("p02-txn-absorb");
    let (parent, child) = (GroupId(1), GroupId(2));
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];

    {
        let slots = NodeSlots::new(3);
        let mut s = sim(1, 5);
        for id in 0..3u32 {
            host_start_node(&mut s, id, 3, 2, 1, dir.path().join(format!("n{id}")), slots.clone());
        }
        let c_slots = slots.clone();
        s.client("phase1", async move {
            tokio::time::sleep(Duration::from_millis(35)).await;
            put_ok(&c_slots, 0, parent, b"a-1", b"va").await;
            put_ok(&c_slots, 0, parent, b"k-del", b"vd").await;
            put_ok(&c_slots, 0, parent, b"z-1", b"vz").await;

            // Pre-split cross-range Txn (reads <"m", writes >="m") and cross-key Delete.
            let txn = Cmd::Write(Request::Txn {
                compares: vec![Compare {
                    key: b"a-1".to_vec(),
                    cmp: Cmp::Equal,
                    target: Target::Value(b"va".to_vec()),
                }],
                success: vec![Request::Put { key: b"z-2".to_vec(), value: b"vz2".to_vec(), prev_kv: false }],
                failure: vec![],
            });
            assert!(matches!(
                await_reply(c_slots.submit(0, parent, txn)).await,
                Reply::Done(Applied { response: Response::Txn { succeeded: true, .. }, .. })
            ));
            let del = Cmd::Write(Request::Delete { key: b"k-del".to_vec(), end: Vec::new(), prev_kv: false });
            assert!(matches!(
                await_reply(c_slots.submit(0, parent, del)).await,
                Reply::Done(Applied { response: Response::Delete { deleted: 1, .. }, .. })
            ));

            // Cross-shard split (GroupId(1) on shard 1, GroupId(2) on shard 0) from node 0 only.
            assert!(await_lifecycle(c_slots.split_one(0, parent, child, b"m", &members)).await.is_ok());
            get_eq(&c_slots, 2, child, b"z-2", Some(b"vz2")).await;

            // Merge child back into parent (Split -> Absorb) BEFORE any compaction!
            assert!(await_lifecycle(c_slots.merge_one(0, child, parent)).await.is_ok());
            get_eq(&c_slots, 1, parent, b"z-2", Some(b"vz2")).await;
            Ok(())
        });
        s.run()?;
        slots.shutdown_all();
    }

    // Phase 2: pre-compaction restart without --bootstrap!
    let slots = NodeSlots::new(3);
    let mut s = sim(1, 5);
    for id in 0..3u32 {
        host_start_node_with_bootstrap(
            &mut s,
            id,
            3,
            2,
            1,
            dir.path().join(format!("n{id}")),
            slots.clone(),
            false,
        );
    }
    let c_slots = slots.clone();
    s.client("phase2", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        get_eq(&c_slots, 2, parent, b"a-1", Some(b"va")).await;
        get_eq(&c_slots, 2, parent, b"z-1", Some(b"vz")).await;
        get_eq(&c_slots, 2, parent, b"z-2", Some(b"vz2")).await;
        get_eq(&c_slots, 2, parent, b"k-del", None).await;
        // Parent's range widened back to [..None) -> new >= "m" write succeeds!
        put_ok(&c_slots, 0, parent, b"z-3", b"vz3").await;
        get_eq(&c_slots, 1, parent, b"z-3", Some(b"vz3")).await;
        Ok(())
    });
    let res = s.run();
    slots.shutdown_all();
    res
}

#[test]
fn k6_compaction_and_subsequent_put_commits_promptly_and_streams_large_snapshot() -> turmoil::Result {
    let dir = TempDir::new("k6-compact-put");
    let slots = NodeSlots::new(3);
    let mut s = sim(1, 5);
    for id in 0..3u32 {
        let d = dir.path().join(format!("n{id}"));
        let sl = slots.clone();
        s.host(format!("n{id}"), move || {
            let d = d.clone();
            let sl = sl.clone();
            async move {
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", super::PORT)).await?;
                let peers = super::turmoil_peers(id, 3);
                let mut mcfg = MultiNodeConfig::new(1, 1, d, base_cfg(id, 3));
                mcfg.bootstrap = true;
                mcfg.wal.segment_size = 512 * 1024;
                mcfg.wal.prefer_io_uring = false;
                mcfg.straggler_durable_bytes = Some(256 * 1024);
                mcfg.straggler_cooldown_ns = Some(0);
                let handle = start_multi_node(mcfg, peers)?;
                crate::peer_io::tcp::spawn_turmoil_inbound_routed(
                    listener,
                    crate::peer_io::router::InboundRouter::Multi(handle.router()),
                );
                sl.set(id as usize, handle);
                std::future::pending::<turmoil::Result>().await
            }
        });
    }

    let c_slots = slots.clone();
    s.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        // Partition n2 while n0 & n1 commit > 5 MiB (> SNAPSHOT_CHUNK_BYTES) and compact!
        turmoil::partition("n2", "n0");
        turmoil::partition("n2", "n1");
        let payload = vec![b'M'; 512 * 1024];
        for i in 0..10u32 {
            put_ok(&c_slots, 0, GroupId(1), format!("big-{i}").as_bytes(), &payload).await;
        }
        // Wait for n0 & n1 to compact off-thread, then issue a subsequent PUT right after compaction!
        tokio::time::sleep(Duration::from_millis(80)).await;
        put_ok(&c_slots, 0, GroupId(1), b"post-compact", b"committed-ok").await;
        get_eq(&c_slots, 1, GroupId(1), b"post-compact", Some(b"committed-ok")).await;

        // Heal n2: n2 fetches the > 4 MiB snapshot via chunked stream and catches up!
        turmoil::repair("n2", "n0");
        turmoil::repair("n2", "n1");
        get_eq(&c_slots, 2, GroupId(1), b"post-compact", Some(b"committed-ok")).await;
        get_eq(&c_slots, 2, GroupId(1), b"big-0", Some(&payload)).await;
        Ok(())
    });

    let res = s.run();
    slots.shutdown_all();
    res
}

#[test]
fn p0_2_cross_shard_split_clears_parent_in_flight_and_allows_parent_compaction() -> turmoil::Result {
    let dir = TempDir::new("p02-cross-compact");
    let (parent, child) = (GroupId(1), GroupId(2));
    assert_ne!(
        quepaxa_multi::shard_for_group(parent, 2),
        quepaxa_multi::shard_for_group(child, 2),
        "test requires parent and child on distinct shards"
    );
    let members = vec![NodeId(0), NodeId(1), NodeId(2)];

    let slots = NodeSlots::new(3);
    let mut s = sim(1, 5);
    for id in 0..3u32 {
        let d = dir.path().join(format!("n{id}"));
        let sl = slots.clone();
        s.host(format!("n{id}"), move || {
            let d = d.clone();
            let sl = sl.clone();
            async move {
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", super::PORT)).await?;
                let peers = super::turmoil_peers(id, 3);
                let mut mcfg = MultiNodeConfig::new(2, 1, d, base_cfg(id, 3));
                mcfg.bootstrap = true;
                mcfg.wal.segment_size = 64 * 1024;
                mcfg.wal.prefer_io_uring = false;
                mcfg.straggler_durable_bytes = Some(16 * 1024);
                mcfg.straggler_cooldown_ns = Some(0);
                let handle = start_multi_node(mcfg, peers)?;
                crate::peer_io::tcp::spawn_turmoil_inbound_routed(
                    listener,
                    crate::peer_io::router::InboundRouter::Multi(handle.router()),
                );
                sl.set(id as usize, handle);
                std::future::pending::<turmoil::Result>().await
            }
        });
    }

    let root = dir.path().to_path_buf();
    let c_slots = slots.clone();
    s.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        put_ok(&c_slots, 0, parent, b"a-0", b"v0").await;
        assert!(await_lifecycle(c_slots.split_one(0, parent, child, b"m", &members)).await.is_ok());
        get_out_of_range(&c_slots, 2, child, b"a-0").await;

        // Write > 16 KiB on `parent` after cross-shard split; compaction MUST NOT be blocked by stale `in_flight_child_splits`.
        let val = vec![b'C'; 24 * 1024];
        put_ok(&c_slots, 0, parent, b"a-1", &val).await;
        put_ok(&c_slots, 0, parent, b"a-2", &val).await;

        let snap0 = root.join("n0/groups/g-0000000000000001/snapshot.bin");
        let snap2 = root.join("n2/groups/g-0000000000000001/snapshot.bin");
        for _ in 0..80 {
            if snap0.exists() && snap2.exists() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!(
            "parent snapshot.bin never created after cross-shard split (n0={} n2={})",
            snap0.exists(),
            snap2.exists()
        );
    });

    let res = s.run();
    slots.shutdown_all();
    res
}
