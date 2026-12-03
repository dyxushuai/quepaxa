//! `Entries.tla` simulation scenarios, trace exporter, and smoke tests.

use alloc::format;
use alloc::vec::Vec;
use bytes::Bytes;

use super::canaries::{
    canary_entries_double_apply, canary_entries_dropped_downstream, canary_entries_handed_requeue_foreign,
    canary_entries_silent_loss,
};
use super::entries::{EntriesTracker, ORIGIN};
use super::std;
use super::{Cluster, NetFaults, next_seed, sim_config};
use crate::api::Config;
use crate::codec::Body;
use crate::types::NodeId;

fn entries_cfg(id: u32, order: &[u32], seed: [u8; 32]) -> Config {
    let mut cfg = sim_config(id, order, seed);
    cfg.leader_order = order.iter().copied().map(NodeId).collect();
    cfg.inline_batch_bytes = u32::MAX;
    cfg.max_batch_bytes = 4096;
    cfg
}

fn ids(v: &[usize]) -> Vec<NodeId> {
    v.iter().copied().map(|i| NodeId(i as u32)).collect()
}

fn drain_cluster(c: &mut Cluster, hook: &mut EntriesTracker, rounds: usize) {
    for _ in 0..rounds {
        let mut did = false;
        for _ in 0..64 {
            let pending_nodes: Vec<usize> =
                (0..c.replicas.len()).filter(|&i| !c.pending[i].is_empty()).collect();
            if !pending_nodes.is_empty() {
                c.persist_one(pending_nodes[0], hook);
                did = true;
            } else if !c.net.is_empty() {
                c.deliver_one(0, hook);
                did = true;
            } else {
                break;
            }
        }
        if !did {
            break;
        }
    }
}

fn deliver_non_forwards_and_persists(c: &mut Cluster, hook: &mut EntriesTracker, skip_node: Option<usize>) {
    for _ in 0..64 {
        let pending_nodes: Vec<usize> =
            (0..c.replicas.len()).filter(|&i| Some(i) != skip_node && !c.pending[i].is_empty()).collect();
        if !pending_nodes.is_empty() {
            c.persist_one(pending_nodes[0], hook);
            continue;
        }
        if let Some(idx) = c.net.iter().position(|m| Some(m.to) != skip_node && Some(m.from) != skip_node) {
            c.deliver_one(idx, hook);
        } else {
            break;
        }
    }
}

/// Scenario 0: forward, explicit drop + v0.10 resend, late hedge while leader talks,
/// target suspicion to deputy, and recovery (`Hear`).
fn run_entries_forward_hedge_suspect(seed: u64) -> EntriesTracker {
    let order1 = [1usize, 2, 0];
    let order2 = [0usize, 1, 2];
    let order_ids = [1u32, 2, 0];
    let cfgs: Vec<Config> =
        (0..3).map(|i| entries_cfg(i as u32, &order_ids, next_seed(seed * 90 + i as u64))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true],
        next_seed(seed + 900),
        NetFaults { drop: 0, dup: 0, drop_data_to: None },
    );
    let mut hook = EntriesTracker::new(order1, order2);
    c.start_all(&mut hook);
    drain_cluster(&mut c, &mut hook, 4);

    // 1. Origin proposes "a", forwards to leader 1 -> drop forward once -> resend -> commit.
    c.propose(ORIGIN, Bytes::from_static(b"a"), &mut hook).expect("propose a");
    let fwd_idx = c
        .net
        .iter()
        .position(|m| m.from == ORIGIN && m.to == 1 && matches!(m.body, Body::Forward { .. }))
        .expect("forward in net");
    c.drop_net_msg(fwd_idx, &mut hook);
    for _ in 0..8 {
        c.advance_time(25);
        c.tick_node(ORIGIN, &mut hook);
        if c.net.iter().any(|m| m.from == ORIGIN && matches!(m.body, Body::Forward { .. })) {
            break;
        }
    }
    drain_cluster(&mut c, &mut hook, 12);
    assert!(c.replicas[ORIGIN].as_ref().is_some_and(|r| r.commit_index() >= 1));

    // 2. Origin proposes "b"; deliver Forward to 1 (and Ack back so 1 talks), then stall 1
    //    until Origin runs `Late` hedge and proposes in contention with 1.
    c.propose(ORIGIN, Bytes::from_static(b"b"), &mut hook).expect("propose b");
    while let Some(idx) = c.net.iter().position(|m| m.to == 1 && matches!(m.body, Body::Forward { .. })) {
        c.deliver_one(idx, &mut hook);
    }
    while let Some(idx) =
        c.net.iter().position(|m| m.to == ORIGIN && matches!(m.body, Body::ForwardAck { .. }))
    {
        c.deliver_one(idx, &mut hook);
    }
    c.cut.insert(1);
    c.advance_time(550);
    c.tick_node(ORIGIN, &mut hook);
    c.cut.remove(&1);
    drain_cluster(&mut c, &mut hook, 16);
    assert!(c.replicas[ORIGIN].as_ref().is_some_and(|r| r.commit_index() >= 2));

    // 3. Origin proposes "c"; silence leader 1 so Origin suspects it, routes "c" to deputy 2,
    //    deputy commits "c", then 1 speaks again (`Hear`).
    c.cut.insert(1);
    c.propose(ORIGIN, Bytes::from_static(b"c"), &mut hook).expect("propose c");
    if let Some(idx) = c.net.iter().position(|m| m.to == 1 && matches!(m.body, Body::Forward { .. })) {
        c.drop_net_msg(idx, &mut hook);
    }
    for _ in 0..20 {
        deliver_non_forwards_and_persists(&mut c, &mut hook, Some(1));
        c.advance_time(30);
        c.tick_node(ORIGIN, &mut hook);
        c.tick_node(2, &mut hook);
        if c.replicas[ORIGIN].as_ref().is_some_and(|r| r.commit_index() >= 3) {
            break;
        }
    }
    c.cut.remove(&1);
    drain_cluster(&mut c, &mut hook, 12);
    assert!(c.replicas[ORIGIN].as_ref().is_some_and(|r| r.commit_index() >= 3));
    assert!(hook.left_drop >= 1);
    hook
}

/// Scenario 1: stalled leader disk -> StepAside + D2 losing batch + Back, then leader-order
/// Handover `[1, 2, 0] -> [0, 1, 2]` + DeputyHandBack (D3).
fn run_entries_step_aside_and_handover(seed: u64) -> EntriesTracker {
    let order1 = [1usize, 2, 0];
    let order2 = [0usize, 1, 2];
    let order_ids = [1u32, 2, 0];
    let cfgs: Vec<Config> =
        (0..3).map(|i| entries_cfg(i as u32, &order_ids, next_seed(seed * 95 + i as u64))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true],
        next_seed(seed + 950),
        NetFaults { drop: 0, dup: 0, drop_data_to: None },
    );
    let mut hook = EntriesTracker::new(order1, order2);
    c.start_all(&mut hook);
    drain_cluster(&mut c, &mut hook, 4);

    // Warm up commit latency on 0 and 1.
    c.propose(ORIGIN, Bytes::from_static(b"w0"), &mut hook).expect("w0");
    drain_cluster(&mut c, &mut hook, 8);

    // 1. Stall leader 1's disk while proposing "s1"; 0 & 2 decide the slot while 1 stays stalled,
    //    then advance past 4*delta so 1 triggers `StepAside`, followed by `Back`.
    c.propose(ORIGIN, Bytes::from_static(b"s1"), &mut hook).expect("s1");
    while let Some(idx) = c.net.iter().position(|m| m.to == 1 && matches!(m.body, Body::Forward { .. })) {
        c.deliver_one(idx, &mut hook);
    }
    c.advance_time(550);
    c.tick_node(ORIGIN, &mut hook);
    for _ in 0..8 {
        deliver_non_forwards_and_persists(&mut c, &mut hook, Some(1));
        if c.replicas[ORIGIN].as_ref().is_some_and(|r| r.commit_index() >= 2) {
            break;
        }
        c.advance_time(40);
        c.tick_node(ORIGIN, &mut hook);
        c.tick_node(2, &mut hook);
    }
    // Deliver Decided to 1 (decided_elsewhere) and trigger `StepAside(1)`.
    for _ in 0..4 {
        if let Some(idx) = c.net.iter().position(|m| m.to == 1) {
            c.deliver_one(idx, &mut hook);
        }
    }
    c.advance_time((4 * 120) + 20);
    c.tick_node(1, &mut hook);
    drain_cluster(&mut c, &mut hook, 12);
    assert!(hook.left_aside >= 1, "seed {seed}: leader 1 must step aside");
    assert!(!hook.aside[1], "seed {seed}: leader 1 must recover Back");

    // 2. Propose leader-order change `[1, 2, 0] -> [0, 1, 2]` from leader 1, advance cleanly
    //    to `from - 1`, propose "h1" right across handover so 1 hands back to Origin (D3).
    c.propose_leader_order(1, ids(&[0, 1, 2]), &mut hook).expect("order change");
    drain_cluster(&mut c, &mut hook, 8);
    let from = c.replicas[1].as_ref().expect("live").log_state.schedule().epoch().1;
    while c.replicas[1].as_ref().is_some_and(|r| r.commit_index() + 1 < from) {
        c.propose(1, Bytes::from_static(b"pad"), &mut hook).expect("pad");
        drain_cluster(&mut c, &mut hook, 6);
    }
    // Synchronize all nodes at `from - 1`, then send final slot and commit on 1 first,
    // followed by 0 and 2 before forwarding D3 back to Origin.
    c.propose(1, Bytes::from_static(b"handover-trig"), &mut hook).expect("trig");
    c.propose(ORIGIN, Bytes::from_static(b"h1"), &mut hook).expect("h1");
    drain_cluster(&mut c, &mut hook, 12);
    assert!(c.replicas[ORIGIN].as_ref().is_some_and(|r| r.commit_index() > from));
    hook
}

/// Writes `entries-<i >.tla` and `canary-entries-*.tla` files into `QPX_TLA_TRACE_DIR`
/// for `verification/tla/traces.sh`.
#[test]
#[ignore = "run by verification/tla/traces.sh"]
fn export_tla_entries_traces() {
    let dir = std::env::var("QPX_TLA_TRACE_DIR").expect("QPX_TLA_TRACE_DIR");
    let count: u64 = std::env::var("QPX_TLA_ENTRIES_TRACES").ok().and_then(|s| s.parse().ok()).unwrap_or(6);
    for i in 0..count {
        let tracker = if i % 2 == 0 {
            run_entries_forward_hedge_suspect(i + 1)
        } else {
            run_entries_step_aside_and_handover(i + 1)
        };
        std::fs::write(format!("{dir}/entries-{i}.tla"), tracker.render()).expect("write trace");
    }
    for (name, body) in [
        ("canary-entries-silent-loss.tla", canary_entries_silent_loss()),
        ("canary-entries-double-apply.tla", canary_entries_double_apply()),
        ("canary-entries-dropped-downstream.tla", canary_entries_dropped_downstream()),
        ("canary-entries-handed-requeue-foreign.tla", canary_entries_handed_requeue_foreign()),
    ] {
        std::fs::write(format!("{dir}/{name}"), body).expect("write canary");
    }
}

#[test]
fn entries_trace_exporter_smoke() {
    let a = run_entries_forward_hedge_suspect(1);
    assert!(a.entries.len() > 20 && a.left_drop >= 1);
    let b = run_entries_step_aside_and_handover(2);
    assert!(b.entries.len() > 20 && b.left_aside >= 1);
}
