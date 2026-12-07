//! `Reads.tla` simulation scenarios, trace exporter, and planted-deviation canaries.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use bytes::Bytes;

use super::canaries::{
    canary_reads_drop_undurable_reg, canary_reads_observer_records, canary_reads_ready_before_k,
    canary_reads_ready_without_majority,
};
use super::membership::{SlotVal, render_val};
use super::reads::{RdSt, RdState, ReadEntry, ReadEvent, ReadsTracker};
use super::std;
use super::{Cluster, NetFaults, TraceHook, next_seed, sim_config};
use crate::api::Config;
use crate::types::NodeId;

fn ids(v: &[usize]) -> Vec<NodeId> {
    v.iter().copied().map(|i| NodeId(i as u32)).collect()
}

fn step_reads(c: &mut Cluster, hook: &mut ReadsTracker, active: &[usize], allow_crashes: bool) {
    if allow_crashes && c.chance(8) {
        let live: Vec<usize> =
            active.iter().copied().filter(|&i| c.replicas[i].is_some() && !c.retired.contains(&i)).collect();
        if live.len() > 2 {
            let victim = live[c.pick(live.len())];
            c.crash(victim, true, hook);
            return;
        }
    }
    let down: Vec<usize> =
        active.iter().copied().filter(|&i| c.replicas[i].is_none() && !c.retired.contains(&i)).collect();
    if !down.is_empty() && c.chance(180) {
        let idx = c.pick(down.len());
        c.restart(down[idx], hook);
        return;
    }
    let pending_nodes: Vec<usize> = (0..c.replicas.len()).filter(|&i| !c.pending[i].is_empty()).collect();
    if !pending_nodes.is_empty() && (c.net.is_empty() || c.chance(360)) {
        let idx = c.pick(pending_nodes.len());
        c.persist_one(pending_nodes[idx], hook);
        return;
    }
    if !c.net.is_empty() && (c.net.len() > 32 || c.chance(940)) {
        let idx = c.pick(c.net.len());
        c.deliver_one(idx, hook);
        return;
    }
    c.advance_time(25);
    for i in 0..c.replicas.len() {
        c.tick_node(i, hook);
    }
}

struct ReadRun<'a> {
    proposers: &'a [usize],
    readers: &'a [usize],
    active: &'a [usize],
    allow_crashes: bool,
    tag: &'a str,
}

fn drive_reads_until(
    c: &mut Cluster,
    hook: &mut ReadsTracker,
    run: ReadRun<'_>,
    mut done: impl FnMut(&Cluster) -> bool,
) {
    let mut seq = 0u64;
    let mut reads_issued = 0usize;
    const MAX_READS: usize = 4;
    for step in 0..20_000 {
        if done(c) {
            return;
        }
        if step % 9 == 0 {
            let live: Vec<usize> = run
                .proposers
                .iter()
                .copied()
                .filter(|&p| c.replicas[p].as_ref().is_some_and(|r| r.entries.own_len() < 4))
                .collect();
            if !live.is_empty() {
                let p = live[(seq as usize) % live.len()];
                let _ = c.propose(p, Bytes::from(format!("{}-{seq}", run.tag)), hook);
                seq += 1;
            }
        }
        if step % 23 == 7 && !run.readers.is_empty() && reads_issued < MAX_READS {
            let r_node = run.readers[(step / 23) % run.readers.len()];
            if !c.retiring[r_node]
                && !c.retired.contains(&r_node)
                && c.replicas[r_node].as_ref().is_some_and(|r| r.reads.len() == 0)
                && c.read_barrier(r_node, hook).is_ok()
            {
                reads_issued += 1;
            }
        }
        step_reads(c, hook, run.active, run.allow_crashes);
    }
    assert!(done(c), "{}: did not finish within budget", run.tag);
}

impl Cluster {
    pub(super) fn settle(&mut self, hook: &mut dyn TraceHook, active: &[usize], ticks: usize) {
        self.cut.clear();
        for &i in active {
            if self.replicas[i].is_none() && !self.retired.contains(&i) {
                self.restart(i, hook);
            }
        }
        for _ in 0..ticks {
            for _ in 0..120 {
                let pending_nodes: Vec<usize> =
                    (0..self.replicas.len()).filter(|&i| !self.pending[i].is_empty()).collect();
                if !pending_nodes.is_empty() {
                    self.persist_one(pending_nodes[0], hook);
                } else if !self.net.is_empty() {
                    self.deliver_one(0, hook);
                } else {
                    break;
                }
            }
            self.advance_time(35);
            for i in 0..self.replicas.len() {
                self.tick_node(i, hook);
            }
        }
    }
}

fn compact_aligned(c: &mut Cluster, hook: &mut ReadsTracker, nodes: &[usize]) {
    c.settle(hook, nodes, 6);
    for step in 0..20_000 {
        let target = nodes
            .iter()
            .filter_map(|&i| c.replicas[i].as_ref().map(|r| r.emitted_index()))
            .max()
            .unwrap_or(0);
        if target > 0
            && nodes.iter().all(|&i| {
                c.pending[i].is_empty() && c.replicas[i].as_ref().is_some_and(|r| r.emitted_index() == target)
            })
        {
            for &i in nodes {
                c.compact_to(i, target - 1, hook);
            }
            c.settle(hook, nodes, 4);
            return;
        }
        if step % 23 == 7 {
            for &i in nodes {
                if !c.retiring[i]
                    && !c.retired.contains(&i)
                    && c.replicas[i]
                        .as_ref()
                        .is_some_and(|r| r.emitted_index() < target && r.reads.len() == 0)
                {
                    let _ = c.read_barrier(i, hook);
                }
            }
        }
        step_reads(c, hook, nodes, false);
    }
    panic!("rcatch: did not align emitted_index within budget");
}

/// Scenario 0: `{0,1,2} -> {1,2,3}` + permanent observer `4`, reads across change, retire `0` and compact.
fn run_reads_replace_and_retire(seed: u64) -> ReadsTracker {
    let cfgs: Vec<Config> =
        (0..5).map(|i| sim_config(i as u32, &[0, 1, 2], next_seed(seed * 70 + i as u64))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true, true, true],
        next_seed(seed + 700),
        NetFaults { drop: 20, dup: 20, drop_data_to: None },
    );
    let mut hook = ReadsTracker::new(5, alloc::vec![0, 1, 2]);
    c.start_all(&mut hook);

    let _ = c.read_barrier(4, &mut hook);
    drive_reads_until(
        &mut c,
        &mut hook,
        ReadRun {
            proposers: &[0, 1, 2],
            readers: &[1, 4],
            active: &[0, 1, 2, 3, 4],
            allow_crashes: false,
            tag: "r0",
        },
        |c| c.replicas[4].as_ref().is_some_and(|r| r.commit_index() >= 4 && r.reads.len() == 0),
    );

    c.propose_reconfiguration(0, ids(&[1, 2, 3]), ids(&[1, 2, 3]), &mut hook).expect("replace");
    drive_reads_until(
        &mut c,
        &mut hook,
        ReadRun {
            proposers: &[1, 2, 3],
            readers: &[3, 4],
            active: &[0, 1, 2, 3, 4],
            allow_crashes: false,
            tag: "rr",
        },
        |c| c.retired.contains(&0) && c.replicas[4].as_ref().is_some_and(|r| r.reads.len() == 0),
    );
    compact_aligned(&mut c, &mut hook, &[1, 2, 3, 4]);
    let _ = c.read_barrier(4, &mut hook);
    drive_reads_until(
        &mut c,
        &mut hook,
        ReadRun {
            proposers: &[1, 2, 3],
            readers: &[2, 4],
            active: &[1, 2, 3, 4],
            allow_crashes: false,
            tag: "rcmp",
        },
        |c| c.replicas[4].as_ref().is_some_and(|r| r.log_state.floor() > 0 && r.reads.len() == 0),
    );
    assert!(c.retired.contains(&0), "seed {seed}: node 0 must retire");
    hook
}

/// Scenario 1: `{0,1,2} -> {0,1,2,3}` + observer `4` with crashes + torn writes during reads.
fn run_reads_grow_and_crash(seed: u64) -> ReadsTracker {
    let cfgs: Vec<Config> =
        (0..5).map(|i| sim_config(i as u32, &[0, 1, 2], next_seed(seed * 75 + i as u64))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true, true, true],
        next_seed(seed + 750),
        NetFaults { drop: 20, dup: 20, drop_data_to: None },
    );
    let mut hook = ReadsTracker::new(5, alloc::vec![0, 1, 2]);
    c.start_all(&mut hook);

    c.propose_reconfiguration(0, ids(&[0, 1, 2, 3]), ids(&[0, 1, 2, 3]), &mut hook).expect("grow");
    drive_reads_until(
        &mut c,
        &mut hook,
        ReadRun {
            proposers: &[0, 1, 2],
            readers: &[2, 4],
            active: &[0, 1, 2, 3, 4],
            allow_crashes: true,
            tag: "rg",
        },
        |c| {
            c.replicas[3].as_ref().is_some_and(|r| {
                let (ep, from) = r.log_state.schedule().epoch();
                ep >= 1 && r.commit_index() >= from + 2 && r.reads.len() == 0
            })
        },
    );
    c.settle(&mut hook, &[0, 1, 2, 3, 4], 12);
    hook
}

/// Scenario 2: `{0,1,2}` members + observer `3`: rotation, compaction and reads.
fn run_reads_rotate_and_compact(seed: u64) -> ReadsTracker {
    let cfgs: Vec<Config> =
        (0..4).map(|i| sim_config(i as u32, &[0, 1, 2], next_seed(seed * 80 + i as u64))).collect();
    let mut c = Cluster::new(
        cfgs,
        &[true, true, true, true],
        next_seed(seed + 800),
        NetFaults { drop: 20, dup: 20, drop_data_to: None },
    );
    let mut hook = ReadsTracker::new(4, alloc::vec![0, 1, 2]);
    c.start_all(&mut hook);

    c.cut.insert(0);
    drive_reads_until(
        &mut c,
        &mut hook,
        ReadRun {
            proposers: &[1, 2],
            readers: &[1, 3],
            active: &[1, 2, 3],
            allow_crashes: false,
            tag: "rrot",
        },
        |c| {
            c.replicas[1]
                .as_ref()
                .is_some_and(|r| r.commit_index() >= 10 && r.log_state.schedule().generation() >= 1)
        },
    );
    c.settle(&mut hook, &[0, 1, 2, 3], 14);
    compact_aligned(&mut c, &mut hook, &[0, 1, 2, 3]);
    let _ = c.read_barrier(3, &mut hook);
    drive_reads_until(
        &mut c,
        &mut hook,
        ReadRun {
            proposers: &[0, 1, 2],
            readers: &[3],
            active: &[0, 1, 2, 3],
            allow_crashes: false,
            tag: "rfin",
        },
        |c| c.replicas[3].as_ref().is_some_and(|r| r.reads.len() == 0 && r.log_state.floor() > 0),
    );
    hook
}

/// Writes `reads-<i >.tla` and `canary-reads-*.tla` files into `QPX_TLA_TRACE_DIR`
/// for `verification/tla/traces.sh`.
#[test]
#[ignore = "run by verification/tla/traces.sh"]
fn export_tla_reads_traces() {
    let dir = std::env::var("QPX_TLA_TRACE_DIR").expect("QPX_TLA_TRACE_DIR");
    let count: u64 = std::env::var("QPX_TLA_READS_TRACES").ok().and_then(|s| s.parse().ok()).unwrap_or(6);
    for i in 0..count {
        let tracker = match i % 3 {
            0 => run_reads_replace_and_retire(i + 1),
            1 => run_reads_grow_and_crash(i + 1),
            _ => run_reads_rotate_and_compact(i + 1),
        };
        std::fs::write(format!("{dir}/reads-{i}.tla"), tracker.render()).expect("write trace");
    }
    for (name, body) in [
        ("canary-reads-ready-before-k.tla", canary_reads_ready_before_k()),
        ("canary-reads-ready-no-maj.tla", canary_reads_ready_without_majority()),
        ("canary-reads-observer-reg.tla", canary_reads_observer_records()),
        ("canary-reads-drop-undurable.tla", canary_reads_drop_undurable_reg()),
    ] {
        std::fs::write(format!("{dir}/{name}"), body).expect("write canary");
    }
}

pub(super) fn render_read_entry(
    entry: &ReadEntry,
    rd: &[RdState],
    slot_vals: &BTreeMap<u64, SlotVal>,
) -> String {
    let ev = match &entry.event {
        ReadEvent::Init => String::from("[kind |-> \"init\"]"),
        ReadEvent::Decide { r, s } => {
            format!("[kind |-> \"decide\", r |-> {}, s |-> {s}, v |-> {}]", r + 1, render_val(&slot_vals[s]))
        }
        ReadEvent::Learn { r, s } => format!("[kind |-> \"learn\", r |-> {}, s |-> {s}]", r + 1),
        ReadEvent::Persist { r, slots } => {
            format!("[kind |-> \"persist\", r |-> {}, s |-> {}]", r + 1, Cluster::slot_set_text(slots))
        }
        ReadEvent::Record { r, s } => format!("[kind |-> \"record\", r |-> {}, s |-> {s}]", r + 1),
        ReadEvent::PersistReg { r, slots } => {
            format!("[kind |-> \"persist_reg\", r |-> {}, s |-> {}]", r + 1, Cluster::slot_set_text(slots))
        }
        ReadEvent::DropReg { r, s } => format!("[kind |-> \"drop_reg\", r |-> {}, s |-> {s}]", r + 1),
        ReadEvent::Compact { r, k } => format!("[kind |-> \"compact\", r |-> {}, k |-> {k}]", r + 1),
        ReadEvent::Crash { r } => format!("[kind |-> \"crash\", r |-> {}]", r + 1),
        ReadEvent::Retire { r } => format!("[kind |-> \"retire\", r |-> {}]", r + 1),
        ReadEvent::Request { id, r } => format!("[kind |-> \"request\", id |-> {id}, r |-> {}]", r + 1),
        ReadEvent::Answer { id, q, .. } => format!("[kind |-> \"answer\", id |-> {id}, q |-> {}]", q + 1),
        ReadEvent::Ready { id } => format!("[kind |-> \"ready\", id |-> {id}]"),
    };
    let dec_pairs: Vec<String> =
        entry.decided_keys.iter().map(|s| format!("{s} :> {}", render_val(&slot_vals[s]))).collect();
    let dec_txt = if dec_pairs.is_empty() {
        String::from("Dec([x \\in {} |-> 0])")
    } else {
        format!("Dec(({}))", dec_pairs.join(" @@ "))
    };
    let logs: Vec<String> = entry.log.iter().map(Cluster::slot_set_text).collect();
    let dlogs: Vec<String> = entry.dlog.iter().map(Cluster::slot_set_text).collect();
    let vregs: Vec<String> = entry.vreg.iter().map(Cluster::slot_set_text).collect();
    let regs: Vec<String> = entry.reg.iter().map(Cluster::slot_set_text).collect();
    let floors: Vec<String> = entry.floor.iter().map(|f| format!("{f}")).collect();
    let rds: Vec<String> = rd
        .iter()
        .map(|s| {
            let st = match s.st {
                RdSt::Idle => "idle",
                RdSt::Open => "open",
                RdSt::Ready => "ready",
            };
            format!(
                "[st |-> \"{st}\", at |-> {}, before |-> {}, who |-> {}, k |-> {}, applied |-> {}]",
                s.at.map_or(0, |r| r + 1),
                Cluster::slot_set_text(&s.before),
                Cluster::set_text(&s.who, true),
                s.k,
                s.applied,
            )
        })
        .collect();
    format!(
        "[event |-> {ev}, state |-> [decided |-> {dec_txt}, log |-> ({}), dlog |-> ({}), retired |-> {}, vreg |-> ({}), reg |-> ({}), floor |-> ({}), rd |-> ({})]]",
        Cluster::fun_text(logs, 1),
        Cluster::fun_text(dlogs, 1),
        Cluster::set_text(&entry.retired, true),
        Cluster::fun_text(vregs, 1),
        Cluster::fun_text(regs, 1),
        Cluster::fun_text(floors, 1),
        Cluster::fun_text(rds, 1),
    )
}

#[test]
fn reads_trace_exporter_smoke() {
    let a = run_reads_replace_and_retire(1);
    assert!(a.entries.len() > 20 && a.num_reads >= 2);
    let b = run_reads_grow_and_crash(2);
    assert!(b.entries.len() > 20 && b.num_reads >= 2);
    let c = run_reads_rotate_and_compact(3);
    assert!(c.entries.len() > 20 && c.num_reads >= 1);
}
