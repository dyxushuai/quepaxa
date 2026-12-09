use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quepaxa::{NodeId, Slot, Timestamp};
use quepaxa_multi::{
    GroupId, GroupSpec, MultiShard, MultiShardConfig, ShardId, SnapshotBudgetConfig, SnapshotRequest,
    shard_for_group,
};
use tokio::sync::{mpsc as tmpsc, oneshot};
use turmoil::net::TcpListener;

use super::{
    NodeSlots, PORT, TempDir, await_lifecycle, await_reply, base_cfg, get_eq, get_out_of_range,
    host_start_node, put_ok, sim, turmoil_peers,
};
use crate::client::{Cmd, Reply};
use crate::multi_apply::MultiApplier;
use crate::multi_node::inbox::WalMailbox;
use crate::multi_node::worker::ShardWorker;
use crate::multi_node::{ShardEv, SnapshotCoordinator, group_config_for, start_multi_node};
use crate::ops::{Applied, RangeReq, Request, Response};
use crate::peer_io::PeerFrame;
use crate::peer_io::router::{InboundRouter, ShardRouter};
use crate::peer_io::tcp::spawn_turmoil_inbound_routed;
use crate::wal::{WalConfig, WalEngine};

type CompactSlot = Arc<
    Mutex<
        Option<(
            Arc<SnapshotCoordinator>,
            Vec<tmpsc::Sender<ShardEv>>,
            WalEngine,
            Vec<crate::sync::thread::JoinHandle<()>>,
        )>,
    >,
>;

fn spawn_compact_node(
    sim: &mut turmoil::Sim<'_>,
    id: u32,
    groups: Vec<GroupId>,
    snap_cfg: SnapshotBudgetConfig,
    dir: PathBuf,
    out: CompactSlot,
) {
    const COUNT: u32 = 3;
    const STRAGGLER_SLOTS: u64 = 6;
    sim.host(format!("n{id}"), move || {
        let groups = groups.clone();
        let dir = dir.clone();
        let out = out.clone();
        async move {
            let listener = TcpListener::bind(("0.0.0.0", PORT)).await?;
            let peers = turmoil_peers(id, COUNT);
            let num_shards = 2usize;
            let (mut txs, mut rxs, mut mbs) = (Vec::new(), Vec::new(), Vec::new());
            for _ in 0..num_shards {
                let (tx, rx) = tmpsc::channel(4096);
                txs.push(tx);
                rxs.push(rx);
                mbs.push(WalMailbox::default());
            }
            let shard_txs = Arc::new(txs);
            let (cb_txs, cb_mbs) = (shard_txs.clone(), mbs.clone());
            let mut wcfg = WalConfig::new(dir.join("wal"));
            wcfg.segment_size = 64 * 1024;
            wcfg.prefer_io_uring = false;
            let (wal, _) = WalEngine::open(wcfg, move |s, bid, ok| {
                cb_mbs[s.0 as usize].push(bid, ok);
                let _ = cb_txs[s.0 as usize].try_send(ShardEv::WalReady);
            })?;

            let bcfg = base_cfg(id, COUNT);
            let mut shards: Vec<_> = (0..num_shards)
                .map(|i| {
                    let mut scfg = MultiShardConfig::new(ShardId(i as u32), num_shards);
                    scfg.straggler_retained_slots = STRAGGLER_SLOTS;
                    scfg.straggler_cooldown_ns = 1_000_000;
                    MultiShard::new(scfg).unwrap()
                })
                .collect();
            let mut appliers = vec![MultiApplier::new(), MultiApplier::new()];
            for &g in &groups {
                let idx = shard_for_group(g, num_shards);
                let gcfg = group_config_for(&bcfg, g);
                shards[idx].create_group(Timestamp(0), GroupSpec::new(g, gcfg)).unwrap();
                appliers[idx].register_group(g, NodeId(id), None);
            }
            let coord = Arc::new(SnapshotCoordinator::new(snap_cfg));
            let mut workers = Vec::new();
            for (i, ((shard, applier), rx)) in shards.into_iter().zip(appliers).zip(rxs).enumerate() {
                let w = ShardWorker::new(
                    ShardId(i as u32),
                    num_shards,
                    shard,
                    applier,
                    wal.clone(),
                    mbs[i].clone(),
                    peers.clone(),
                    coord.clone(),
                    shard_txs.clone(),
                    dir.clone(),
                    bcfg.clone(),
                );
                workers.push(crate::sync::thread::spawn(move || w.run(rx)));
            }
            spawn_turmoil_inbound_routed(
                listener,
                InboundRouter::Multi(ShardRouter::new(shard_txs.as_ref().clone())),
            );
            *out.lock().unwrap() = Some((coord, shard_txs.as_ref().clone(), wal, workers));
            std::future::pending::<turmoil::Result>().await
        }
    });
}

fn shutdown_compact(slots: &[&CompactSlot]) {
    for state in slots {
        if let Some((_, txs, wal, workers)) = state.lock().unwrap().take() {
            for tx in &txs {
                let _ = tx.try_send(ShardEv::Shutdown);
            }
            for w in workers {
                let _ = w.join();
            }
            wal.shutdown();
        }
    }
}

#[test]
fn snapshot_budget_throttling_and_lagging_recovery_over_turmoil() -> turmoil::Result {
    let dir = TempDir::new("snap-throttle");
    let g_lag = GroupId(1);
    let target_shard = shard_for_group(g_lag, 2);
    let g_live = (2..50u64).map(GroupId).find(|&g| shard_for_group(g, 2) == target_shard).unwrap();

    let (n0_state, n1_state, n2_state) =
        (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(None)), Arc::new(Mutex::new(None)));

    let mut sim = sim(1, 5);
    let cap = SnapshotBudgetConfig::new(1, 64 * 1024);
    spawn_compact_node(&mut sim, 0, vec![g_lag, g_live], cap, dir.path().join("n0"), n0_state.clone());
    spawn_compact_node(&mut sim, 1, vec![g_lag, g_live], cap, dir.path().join("n1"), n1_state.clone());
    spawn_compact_node(&mut sim, 2, vec![g_lag, g_live], cap, dir.path().join("n2"), n2_state.clone());

    let (n0_c, n2_c) = (n0_state.clone(), n2_state.clone());
    sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        turmoil::partition("n2", "n0");
        turmoil::partition("n2", "n1");

        // Advance g_lag past straggler_retained_slots=6 on {0, 1} so n0 & n1 compact and save snapshot.bin.
        let txs0 = n0_c.lock().unwrap().as_ref().unwrap().1.clone();
        let shard_idx = shard_for_group(g_lag, 2);
        for i in 0..10u32 {
            let (tx, rx) = oneshot::channel();
            txs0[shard_idx]
                .try_send(ShardEv::Client {
                    group: g_lag,
                    cmd: Cmd::Write(Request::Put {
                        key: format!("s{i}").into_bytes(),
                        value: vec![b'x'; 64],
                        prev_kv: false,
                    }),
                    reply: tx,
                })
                .unwrap();
            let _ = await_reply(rx).await;
            std::thread::sleep(Duration::from_millis(3));
        }

        // Hold n0's single snapshot permit to verify throttling while co-located g_live commits freely.
        let coord0 = n0_c.lock().unwrap().as_ref().unwrap().0.clone();
        let held = coord0
            .request(SnapshotRequest {
                group: GroupId(999),
                peer: NodeId(1),
                through: Slot(1),
                estimated_bytes: 1024,
            })
            .expect("first permit must succeed");

        turmoil::repair("n2", "n0");
        for _ in 0..8 {
            let cid = g_lag.to_cluster_id();
            txs0[shard_idx]
                .try_send(ShardEv::Peer {
                    from: 2,
                    frame: PeerFrame::GroupSnapshotRequest { cluster_id: cid, slot: 0 },
                })
                .unwrap();
            let (tx, rx) = oneshot::channel();
            txs0[shard_idx]
                .try_send(ShardEv::Client {
                    group: g_live,
                    cmd: Cmd::Write(Request::Put {
                        key: b"live".to_vec(),
                        value: b"ok".to_vec(),
                        prev_kv: false,
                    }),
                    reply: tx,
                })
                .unwrap();
            let reply = await_reply(rx).await;
            assert!(matches!(reply, Reply::Done(Applied { response: Response::Put { .. }, .. })));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (active, _, queued) = coord0.stats();
        assert_eq!(active, 1);
        assert!(queued >= 1, "expected queued snapshot waiter under SnapshotBudget cap");

        coord0.release_and_notify(held.id, &txs0);
        turmoil::repair("n2", "n1");
        tokio::time::sleep(Duration::from_millis(40)).await;
        for _ in 0..50 {
            if coord0.stats() == (0, 0, 0) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(coord0.stats(), (0, 0, 0));

        let txs2 = n2_c.lock().unwrap().as_ref().unwrap().1.clone();
        for attempt in 0..35 {
            let (tx, rx) = oneshot::channel();
            txs2[shard_idx]
                .try_send(ShardEv::Client {
                    group: g_lag,
                    cmd: Cmd::Read { range: RangeReq::key(b"s0"), linearizable: true },
                    reply: tx,
                })
                .unwrap();
            if let Reply::Done(Applied { response: Response::Range { kvs, .. }, .. }) = await_reply(rx).await
                && kvs.first().is_some_and(|kv| kv.1.value.len() == 64)
            {
                return Ok(());
            }
            if attempt == 34 {
                panic!("lagging node n2 did not recover compacted g_lag via GroupSnapshot");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    });

    let res = sim.run();
    shutdown_compact(&[&n0_state, &n1_state, &n2_state]);
    assert!(dir.path().join("n0/groups").join(format!("g-{:016x}", g_lag.0)).join("snapshot.bin").exists());
    // Also verify start_multi_node restarts cleanly from persisted snapshot.bin + WAL on n0.
    let restart_handle = {
        let mcfg = super::MultiNodeConfig::new(2, 1, dir.path().join("n0"), base_cfg(0, 3));
        start_multi_node(mcfg, Arc::new(crate::peer_io::Peers::default()))?
    };
    restart_handle.shutdown();
    res
}

#[test]
fn split_and_three_phase_merge_over_turmoil_preserves_kv_state() -> turmoil::Result {
    let dir = TempDir::new("split-merge");
    let slots = NodeSlots::new(3);
    let mut sim = sim(1, 6);
    for id in 0..3u32 {
        host_start_node(&mut sim, id, 3, 2, 2, dir.path().join(format!("n{id}")), slots.clone());
    }

    let c_slots = slots.clone();
    sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(35)).await;
        let (parent, child) = (GroupId(1), GroupId(10));
        let members = vec![NodeId(0), NodeId(1), NodeId(2)];

        put_ok(&c_slots, 0, parent, b"a-1", b"va").await;
        put_ok(&c_slots, 0, parent, b"m-1", b"vm").await;
        put_ok(&c_slots, 0, parent, b"z-1", b"vz").await;

        for rx in c_slots.split_all(parent, child, b"m", &members) {
            let res = await_lifecycle(rx).await;
            assert!(res.is_ok(), "split failed: {res:?}");
        }
        tokio::time::sleep(Duration::from_millis(30)).await;

        get_eq(&c_slots, 1, parent, b"a-1", Some(b"va")).await;
        get_out_of_range(&c_slots, 1, parent, b"m-1").await;
        get_eq(&c_slots, 1, child, b"m-1", Some(b"vm")).await;
        get_eq(&c_slots, 2, child, b"z-1", Some(b"vz")).await;
        put_ok(&c_slots, 1, child, b"y-2", b"vy").await;

        for rx in c_slots.merge_all(child, parent) {
            let res = await_lifecycle(rx).await;
            assert!(res.is_ok(), "merge failed: {res:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;

        for (k, v) in
            [(b"a-1".as_slice(), b"va".as_slice()), (b"m-1", b"vm"), (b"y-2", b"vy"), (b"z-1", b"vz")]
        {
            get_eq(&c_slots, 0, parent, k, Some(v)).await;
        }
        Ok(())
    });

    let res = sim.run();
    slots.shutdown_all();
    res
}
