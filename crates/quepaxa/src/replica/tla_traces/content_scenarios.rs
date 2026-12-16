//! `Content.tla` simulation scenarios and trace exporter.

use alloc::format;
use alloc::vec::Vec;
use bytes::Bytes;

use super::canaries::{
    canary_content_checkpoint_drops_data, canary_content_data_after_register, canary_content_evict_pinned,
    canary_content_propose_without_data, canary_content_record_without_data,
};
use super::content::{ContentEvent, ContentTracker};
use super::std;
use super::{Cluster, MS, NetFaults, next_seed, sim_config};
use crate::api::Config;
use crate::codec::Body;

fn content_cfg(id: u32, seed: [u8; 32], cache_cap: Option<u32>) -> Config {
    let mut cfg = sim_config(id, &[0, 1, 2], seed);
    cfg.max_batch_bytes = 256;
    cfg.max_message_bytes = 2048;
    cfg.inline_batch_bytes = 64;
    cfg.content_cache_bytes = cache_cap;
    cfg.hedge_min = core::time::Duration::from_nanos(200 * MS);
    cfg.hedge_max = core::time::Duration::from_nanos(600 * MS);
    cfg
}

fn step_content(c: &mut Cluster, hook: &mut ContentTracker) {
    let pending_nodes: Vec<usize> = (0..c.replicas.len()).filter(|&i| !c.pending[i].is_empty()).collect();
    if !pending_nodes.is_empty() && (c.net.is_empty() || c.chance(400)) {
        let idx = c.pick(pending_nodes.len());
        c.persist_one(pending_nodes[idx], hook);
        return;
    }
    if !c.net.is_empty() {
        let idx = c.pick(c.net.len());
        c.deliver_one(idx, hook);
        return;
    }
    c.advance_time(25);
    for i in 0..c.replicas.len() {
        c.tick_node(i, hook);
    }
}

fn drain_all(c: &mut Cluster, hook: &mut ContentTracker, ticks: usize) {
    for _ in 0..ticks {
        for _ in 0..80 {
            let pending_nodes: Vec<usize> =
                (0..c.replicas.len()).filter(|&i| !c.pending[i].is_empty()).collect();
            if !pending_nodes.is_empty() {
                c.persist_one(pending_nodes[0], hook);
            } else if !c.net.is_empty() {
                c.deliver_one(0, hook);
            } else {
                break;
            }
        }
        c.advance_time(30);
        for i in 0..c.replicas.len() {
            c.tick_node(i, hook);
        }
    }
}

/// Scenario 0: lost `Data` to node 2 (parked Rule R + fetch rotation), origin crash-restart,
/// loose-cache eviction, and compaction.
fn run_fetch_evict_crash(seed: u64) -> (ContentTracker, u64, u64) {
    let cfgs: Vec<Config> =
        (0..3).map(|i| content_cfg(i as u32, next_seed(seed * 30 + i as u64), Some(256))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true],
        next_seed(seed + 300),
        NetFaults { drop: 0, dup: 20, drop_data_to: Some(2) },
    );
    c.auto_compact_every = Some(3);
    let mut hook = ContentTracker::new(3);
    c.start_all(&mut hook);

    for k in 0..4u8 {
        let payload = Bytes::from(alloc::vec![b'a' + k; 160]);
        c.propose(1, payload, &mut hook).expect("propose");
        for _ in 0..80 {
            step_content(&mut c, &mut hook);
            if c.replicas[0].as_ref().is_some_and(|r| r.commit_index() > u64::from(k))
                && c.pending[0].is_empty()
                && c.pending[1].is_empty()
            {
                break;
            }
        }
    }
    c.crash(1, false, &mut hook);
    drain_all(&mut c, &mut hook, 6);
    c.faults.drop_data_to = None;
    c.restart(1, &mut hook);
    drain_all(&mut c, &mut hook, 15);
    assert!(c.replicas[2].as_ref().is_some_and(|r| r.emitted_index() >= 4));
    (hook, 2, 0)
}

/// Scenario 1: node 2 misses `Data` while nodes 0 & 1 compact -> node 2 gets `Compacted`,
/// emits `SnapshotNeeded`, installs snapshot, and continues; plus minority stop.
fn run_compacted_snapshot_stop(seed: u64) -> (ContentTracker, u64, u64) {
    let cfgs: Vec<Config> =
        (0..3).map(|i| content_cfg(i as u32, next_seed(seed * 40 + i as u64), Some(256))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true],
        next_seed(seed + 400),
        NetFaults { drop: 0, dup: 15, drop_data_to: Some(2) },
    );
    c.auto_compact_every = Some(2);
    let mut hook = ContentTracker::new(3);
    c.start_all(&mut hook);

    for k in 0..3u8 {
        let payload = Bytes::from(alloc::vec![b'x' + k; 160]);
        c.propose(1, payload, &mut hook).expect("propose");
        for _ in 0..60 {
            let pending_nodes: Vec<usize> =
                (0..c.replicas.len()).filter(|&i| !c.pending[i].is_empty()).collect();
            if !pending_nodes.is_empty() {
                c.persist_one(pending_nodes[0], &mut hook);
            } else if let Some(idx) = c.net.iter().position(|m| !matches!(m.body, Body::Fetch { .. })) {
                c.deliver_one(idx, &mut hook);
            } else {
                break;
            }
        }
    }
    c.faults.drop_data_to = None;
    drain_all(&mut c, &mut hook, 12);
    c.replicas[1] = None;
    hook.down.insert(1);
    hook.push(ContentEvent::Stop { r: 1 });
    c.propose(2, Bytes::from(alloc::vec![b'z'; 160]), &mut hook).expect("propose post-stop");
    drain_all(&mut c, &mut hook, 10);
    assert!(c.replicas[2].as_ref().is_some_and(|r| r.log_state.floor() > 0));
    (hook, 1, 1)
}

/// Scenario 2: proposer 1 records `b = 1` at node 0 then crashes before deciding; follower 2
/// takes over slot 0 with an empty batch, fetches `b = 1` under Rule P, adopts it, and decides.
fn run_takeover_rule_p_fetch(seed: u64) -> (ContentTracker, u64, u64) {
    let cfgs: Vec<Config> =
        (0..3).map(|i| content_cfg(i as u32, next_seed(seed * 50 + i as u64), Some(256))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true],
        next_seed(seed + 500),
        NetFaults { drop: 0, dup: 0, drop_data_to: Some(2) },
    );
    let mut hook = ContentTracker::new(3);
    c.start_all(&mut hook);

    // Cut node 0 temporarily so follower 1 suspects 0 and proposes directly in slot 0,
    // recording on node 1 while node 2 misses Data and node 0 receives RecordRequest after healing.
    c.propose(1, Bytes::from(alloc::vec![b't'; 160]), &mut hook).expect("propose");
    // Deliver Forward to 0, let 0 record and crash 0 before deciding, then heal Data so 2 takes over.
    for _ in 0..8 {
        if !c.pending[0].is_empty() {
            c.persist_one(0, &mut hook);
        } else if let Some(idx) = c.net.iter().position(|m| m.to == 0) {
            c.deliver_one(idx, &mut hook);
        }
    }
    c.crash(0, false, &mut hook);
    c.faults.drop_data_to = None;
    // Deliver node 1's Data to node 2? No, keep Data dropped until 2 suspects 0 and takes over slot 0
    // or wait for 1 & 2 to commit slot 0, then restart 0 and compact.
    c.restart(0, &mut hook);
    drain_all(&mut c, &mut hook, 20);
    assert!(c.replicas[2].as_ref().is_some_and(|r| r.emitted_index() >= 1));
    (hook, 2, 0)
}

/// Writes `content-<i >.tla` and `canary-content-*.tla` files into `QPX_TLA_TRACE_DIR`
/// for `verification/tla/traces.sh`.
#[test]
#[ignore = "run by verification/tla/traces.sh"]
fn export_tla_content_traces() {
    let dir = std::env::var("QPX_TLA_TRACE_DIR").expect("QPX_TLA_TRACE_DIR");
    let count: u64 = std::env::var("QPX_TLA_CONTENT_TRACES").ok().and_then(|s| s.parse().ok()).unwrap_or(6);
    for i in 0..count {
        let (tracker, mc, ms) = match i % 3 {
            0 => run_fetch_evict_crash(i + 1),
            1 => run_compacted_snapshot_stop(i + 1),
            _ => run_takeover_rule_p_fetch(i + 1),
        };
        std::fs::write(format!("{dir}/content-{i}.tla"), tracker.render(mc, ms)).expect("write trace");
    }
    std::fs::write(
        format!("{dir}/canary-content-record-without-data.tla"),
        canary_content_record_without_data(),
    )
    .expect("write canary");
    std::fs::write(
        format!("{dir}/canary-content-data-after-register.tla"),
        canary_content_data_after_register(),
    )
    .expect("write canary");
    std::fs::write(format!("{dir}/canary-content-evict-pinned.tla"), canary_content_evict_pinned())
        .expect("write canary");
    std::fs::write(
        format!("{dir}/canary-content-propose-without-data.tla"),
        canary_content_propose_without_data(),
    )
    .expect("write canary");
    std::fs::write(
        format!("{dir}/canary-content-checkpoint-drops-data.tla"),
        canary_content_checkpoint_drops_data(),
    )
    .expect("write canary");
}

#[test]
fn content_trace_exporter_smoke() {
    let (a, _, _) = run_fetch_evict_crash(1);
    assert!(a.entries.len() > 10);
    let (b, _, _) = run_compacted_snapshot_stop(2);
    assert!(b.entries.len() > 10);
    let (c, _, _) = run_takeover_rule_p_fetch(3);
    assert!(c.entries.len() > 5);
}
