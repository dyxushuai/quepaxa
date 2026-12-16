//! Multi-group `Turmoil` network, snapshot-throttling, WAL torn-tail + `snapshot.bin` crash
//! recovery, and apply-site Split/Merge fault-injection tests over `ShardRouter` + `ShardWorker`.

mod audit_tests;
mod regression_tests;
mod snapshot_and_lifecycle;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quepaxa::{Config, NodeId};
use quepaxa_multi::GroupId;
use tokio::sync::oneshot;
use turmoil::net::{TcpListener, TcpStream};

use crate::client::{Cmd, Failure, Reply};
use crate::multi_node::{MultiNodeConfig, MultiNodeHandle, start_multi_node};
use crate::ops::{Applied, RangeReq, Request, Response};
use crate::peer_io::tcp::spawn_turmoil_inbound_sink;
use crate::peer_io::{Peers, peer_link};
use crate::wal::format::segment_file_name;

const PORT: u16 = 7200;
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-multi-turmoil-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct NodeSlots(Arc<Mutex<Vec<Option<MultiNodeHandle>>>>);

impl NodeSlots {
    fn new(n: usize) -> Self {
        Self(Arc::new(Mutex::new((0..n).map(|_| None).collect())))
    }

    fn set(&self, id: usize, handle: MultiNodeHandle) {
        self.0.lock().unwrap()[id] = Some(handle);
    }

    fn submit(&self, id: usize, group: GroupId, cmd: Cmd) -> oneshot::Receiver<Reply> {
        let guard = self.0.lock().unwrap();
        guard[id].as_ref().expect("node offline").submit_client(group, cmd)
    }

    fn split_all(
        &self,
        parent: GroupId,
        child: GroupId,
        split_key: &[u8],
        members: &[NodeId],
    ) -> Vec<oneshot::Receiver<Result<(), quepaxa_multi::MultiError>>> {
        let guard = self.0.lock().unwrap();
        guard
            .iter()
            .filter_map(|h| {
                h.as_ref().map(|n| n.split_group(parent, child, split_key.to_vec(), members.to_vec()))
            })
            .collect()
    }

    fn merge_all(
        &self,
        source: GroupId,
        target: GroupId,
    ) -> Vec<oneshot::Receiver<Result<(), quepaxa_multi::MultiError>>> {
        let guard = self.0.lock().unwrap();
        guard.iter().filter_map(|h| h.as_ref().map(|n| n.merge_group(source, target))).collect()
    }

    fn split_one(
        &self,
        node: usize,
        parent: GroupId,
        child: GroupId,
        split_key: &[u8],
        members: &[NodeId],
    ) -> oneshot::Receiver<Result<(), quepaxa_multi::MultiError>> {
        let guard = self.0.lock().unwrap();
        guard[node].as_ref().expect("node offline").split_group(
            parent,
            child,
            split_key.to_vec(),
            members.to_vec(),
        )
    }

    fn merge_one(
        &self,
        node: usize,
        source: GroupId,
        target: GroupId,
    ) -> oneshot::Receiver<Result<(), quepaxa_multi::MultiError>> {
        let guard = self.0.lock().unwrap();
        guard[node].as_ref().expect("node offline").merge_group(source, target)
    }

    fn route_key(&self, node: usize, key: &[u8]) -> Result<GroupId, &'static str> {
        let guard = self.0.lock().unwrap();
        guard[node].as_ref().expect("node offline").route_key(key)
    }

    fn shutdown_all(&self) {
        let handles: Vec<Option<MultiNodeHandle>> = self.0.lock().unwrap().drain(..).collect();
        for h in handles.into_iter().flatten() {
            h.shutdown();
        }
    }
}

impl Clone for NodeSlots {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl Drop for NodeSlots {
    fn drop(&mut self) {
        if Arc::strong_count(&self.0) == 1 {
            self.shutdown_all();
        }
    }
}

fn sim(min_lat_ms: u64, max_lat_ms: u64) -> turmoil::Sim<'static> {
    let mut b = turmoil::Builder::new();
    b.min_message_latency(Duration::from_millis(min_lat_ms))
        .max_message_latency(Duration::from_millis(max_lat_ms))
        .simulation_duration(Duration::from_secs(240))
        .tick_duration(Duration::from_millis(2))
        .build()
}

fn base_cfg(id: u32, count: u32) -> Config {
    let members: Vec<NodeId> = (0..count).map(NodeId).collect();
    let mut cfg = Config::new([1; 16], NodeId(id), members, [id as u8 + 11; 32]);
    cfg.retransmit_interval = Duration::from_millis(25);
    cfg.hedge_min = Duration::from_millis(10);
    cfg.hedge_max = Duration::from_millis(40);
    cfg.follow_interval = Some(Duration::from_millis(50));
    cfg
}

/// Relaxed consensus timers for multi-MiB Turmoil tests so debug software CRC-32C
/// on ARM runners without `+crc` does not trigger real-clock retransmit storms.
fn large_payload_cfg(id: u32, count: u32) -> Config {
    let mut cfg = base_cfg(id, count);
    cfg.retransmit_interval = Duration::from_millis(250);
    cfg.hedge_min = Duration::from_millis(100);
    cfg.hedge_max = Duration::from_millis(400);
    cfg.follow_interval = Some(Duration::from_millis(500));
    cfg
}

fn turmoil_peers(me: u32, count: u32) -> Arc<Peers> {
    let mut peers = Peers::default();
    for p in 0..count {
        if p == me {
            continue;
        }
        peers.insert(p, peer_link(me, move || TcpStream::connect((format!("n{p}"), PORT))));
    }
    Arc::new(peers)
}

async fn await_reply(mut rx: oneshot::Receiver<Reply>) -> Reply {
    for _ in 0..6000 {
        if let Ok(r) = rx.try_recv() {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("timed out awaiting client reply in turmoil multi-node test");
}

async fn await_lifecycle(
    mut rx: oneshot::Receiver<Result<(), quepaxa_multi::MultiError>>,
) -> Result<(), quepaxa_multi::MultiError> {
    for _ in 0..6000 {
        if let Ok(r) = rx.try_recv() {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("timed out awaiting lifecycle op in turmoil multi-node test");
}

async fn put_ok(slots: &NodeSlots, node: usize, group: GroupId, key: &[u8], val: &[u8]) {
    for attempt in 0..25 {
        let cmd = Cmd::Write(Request::Put { key: key.to_vec(), value: val.to_vec(), prev_kv: false });
        if let Reply::Done(Applied { response: Response::Put { .. }, .. }) =
            await_reply(slots.submit(node, group, cmd)).await
        {
            return;
        }
        if attempt == 24 {
            panic!("put_ok exhausted retries on node {node} {group:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
}

async fn get_eq(slots: &NodeSlots, node: usize, group: GroupId, key: &[u8], expected: Option<&[u8]>) {
    for attempt in 0..40 {
        let cmd = Cmd::Read { range: RangeReq::key(key), linearizable: true };
        if let Reply::Done(Applied { response: Response::Range { kvs, .. }, .. }) =
            await_reply(slots.submit(node, group, cmd)).await
        {
            let got = kvs.first().map(|kv| kv.1.value.as_ref());
            if got == expected {
                return;
            }
        }
        if attempt == 39 {
            panic!("get_eq mismatch on node {node} {group:?} key={key:?} expected={expected:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
}

async fn get_out_of_range(slots: &NodeSlots, node: usize, group: GroupId, key: &[u8]) {
    for attempt in 0..40 {
        let cmd = Cmd::Read { range: RangeReq::key(key), linearizable: true };
        let resp = await_reply(slots.submit(node, group, cmd)).await;
        if matches!(
            resp,
            Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("key outside group range")))
        ) {
            return;
        }
        if attempt == 39 {
            panic!("expected out-of-range rejection on node {node} {group:?} key={key:?}, got {resp:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn host_start_node(
    sim: &mut turmoil::Sim<'_>,
    id: u32,
    count: u32,
    num_shards: usize,
    initial_groups: u64,
    dir: PathBuf,
    slots: NodeSlots,
) {
    host_start_node_with_bootstrap(sim, id, count, num_shards, initial_groups, dir, slots, true);
}

#[expect(clippy::too_many_arguments, reason = "turmoil host test helper")]
fn host_start_node_with_bootstrap(
    sim: &mut turmoil::Sim<'_>,
    id: u32,
    count: u32,
    num_shards: usize,
    initial_groups: u64,
    dir: PathBuf,
    slots: NodeSlots,
    bootstrap: bool,
) {
    sim.host(format!("n{id}"), move || {
        let dir = dir.clone();
        let slots = slots.clone();
        async move {
            let listener = TcpListener::bind(("0.0.0.0", PORT)).await?;
            let peers = turmoil_peers(id, count);
            let mut mcfg = MultiNodeConfig::new(num_shards, initial_groups, dir, base_cfg(id, count));
            mcfg.bootstrap = bootstrap;
            mcfg.wal.segment_size = 64 * 1024;
            mcfg.wal.prefer_io_uring = false;
            let handle = start_multi_node(mcfg, peers)?;
            spawn_turmoil_inbound_sink(listener, handle.router());
            slots.set(id as usize, handle);
            std::future::pending::<turmoil::Result>().await
        }
    });
}

#[test]
fn multi_shard_linearizable_commits_under_partitions_and_reordering() -> turmoil::Result {
    let dir = TempDir::new("partition");
    let slots = NodeSlots::new(3);
    let mut sim = sim(2, 18);

    for id in 0..3u32 {
        host_start_node(&mut sim, id, 3, 2, 6, dir.path().join(format!("n{id}")), slots.clone());
    }

    let c_slots = slots.clone();
    sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        for g in 1..=6u64 {
            let k = format!("k-{g}").into_bytes();
            let v = format!("v1-{g}").into_bytes();
            put_ok(&c_slots, (g % 3) as usize, GroupId(g), &k, &v).await;
        }

        // Partition node 2 from the majority {0, 1}.
        turmoil::partition("n2", "n0");
        turmoil::partition("n2", "n1");
        tokio::time::sleep(Duration::from_millis(20)).await;

        for g in 1..=6u64 {
            let k = format!("k-{g}").into_bytes();
            let v = format!("v2-{g}").into_bytes();
            put_ok(&c_slots, (g % 2) as usize, GroupId(g), &k, &v).await;
            get_eq(&c_slots, ((g + 1) % 2) as usize, GroupId(g), &k, Some(&v)).await;
        }

        // Heal partition and induce a brief hold/release drop before reading on n2.
        turmoil::repair("n2", "n0");
        turmoil::repair("n2", "n1");
        turmoil::hold("n0", "n2");
        tokio::time::sleep(Duration::from_millis(15)).await;
        turmoil::release("n0", "n2");

        for g in 1..=6u64 {
            let k = format!("k-{g}").into_bytes();
            let v = format!("v2-{g}").into_bytes();
            get_eq(&c_slots, 2, GroupId(g), &k, Some(&v)).await;
        }
        Ok(())
    });

    let res = sim.run();
    slots.shutdown_all();
    res
}

#[test]
fn wal_torn_tail_crash_recovery_and_restart_via_start_multi_node() -> turmoil::Result {
    let dir = TempDir::new("restart");
    // Phase 1: run 3-node cluster, commit across 4 groups on 2 shards, then stop cleanly.
    {
        let slots = NodeSlots::new(3);
        let mut sim = sim(1, 5);
        for id in 0..3u32 {
            host_start_node(&mut sim, id, 3, 2, 4, dir.path().join(format!("n{id}")), slots.clone());
        }
        let c_slots = slots.clone();
        sim.client("phase1", async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            for g in 1..=4u64 {
                put_ok(&c_slots, 0, GroupId(g), b"pre", format!("val-{g}").as_bytes()).await;
                get_eq(&c_slots, 2, GroupId(g), b"pre", Some(format!("val-{g}").as_bytes())).await;
            }
            Ok(())
        });
        sim.run()?;
        slots.shutdown_all();
    }

    // Inject a 2-sector torn tail into n2's WAL segment (only first sector hit disk) and restart.
    let n2_wal = dir.path().join("n2").join("wal").join(segment_file_name(0));
    let mut raw = fs::read(&n2_wal)?;
    let rec = crate::wal::format::recover_dir(&dir.path().join("n2").join("wal"))?;
    let tail = rec.tail_valid_offset as usize;
    let torn_recs = vec![quepaxa::Frame::from_bytes(bytes::Bytes::from(vec![0x51u8; 900]))];
    let enc = crate::wal::format::EncodedBatch::encode(
        quepaxa_multi::ShardId(0),
        999,
        0,
        vec![crate::wal::format::BatchGroupRef {
            group: GroupId(1),
            persist_id: quepaxa::PersistId(999),
            replace: false,
            removed: false,
            records: &torn_recs,
        }],
    )?;
    let mut torn_bytes = Vec::new();
    for s in enc.io_slices() {
        torn_bytes.extend_from_slice(&s);
    }
    raw[tail..tail + crate::wal::format::SECTOR_SIZE]
        .copy_from_slice(&torn_bytes[..crate::wal::format::SECTOR_SIZE]);
    let mut f = OpenOptions::new().write(true).open(&n2_wal)?;
    f.write_all(&raw)?;
    f.sync_data()?;

    // Phase 2: restart all 3 nodes with start_multi_node over the same directories; n2 recovers cleanly.
    let slots = NodeSlots::new(3);
    let mut sim = sim(1, 5);
    for id in 0..3u32 {
        host_start_node_with_bootstrap(
            &mut sim,
            id,
            3,
            2,
            4,
            dir.path().join(format!("n{id}")),
            slots.clone(),
            false,
        );
    }
    let c_slots = slots.clone();
    sim.client("phase2", async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        for g in 1..=4u64 {
            get_eq(&c_slots, 2, GroupId(g), b"pre", Some(format!("val-{g}").as_bytes())).await;
            put_ok(&c_slots, 2, GroupId(g), b"post", format!("after-{g}").as_bytes()).await;
            get_eq(&c_slots, 1, GroupId(g), b"post", Some(format!("after-{g}").as_bytes())).await;
        }
        Ok(())
    });
    let res = sim.run();
    slots.shutdown_all();
    res
}
