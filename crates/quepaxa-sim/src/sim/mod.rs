//! Single-group deterministic simulator [`Sim`] over real [`Replica`] instances.

mod actions;
mod dispatch;
mod faults;
mod lifecycle;
mod workload;

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bytes::Bytes;
use quepaxa::{Config, Frame, NodeId, Outbound, ProposalId, Replica};

use crate::config::{self, Report, SimConfig};
use crate::rng::SplitMix64;
use crate::sim_core::{Clock, Faults, MS};
use crate::{custody, disk, invariants, kv, trace};

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Event {
    Deliver {
        to: usize,
        bytes: Bytes,
    },
    /// A message a slow machine takes up when it is free: its turn was set on arrival.
    Handle {
        to: usize,
        bytes: Bytes,
    },
    PersistDone {
        node: usize,
        generation: u64,
        id: u64,
    },
    Timer {
        node: usize,
        generation: u64,
        at: u64,
    },
    Restart {
        node: usize,
    },
    Kill {
        node: usize,
    },
    Blackout {
        targets: Vec<usize>,
    },
    Reorder,
    Tick,
}

pub(super) struct PendingPersist {
    id: u64,
    records: Vec<Frame>,
    then: Vec<Outbound>,
    replace: bool,
}

/// An application snapshot: the KV state after applying every slot up to `through`.
#[derive(Clone)]
pub(super) struct Snapshot {
    pub(super) through: u64,
    pub(super) state: kv::State,
    pub(super) core: Bytes,
}

/// Per-incarnation volatile state reset atomically on every start and crash.
#[derive(Default)]
pub(super) struct Incarnation {
    pub(super) timer_at: Option<u64>,
    pub(super) past_deadline: Option<(u64, u64)>,
    pub(super) next_commit: u64,
    pub(super) emit_stuck: Option<(u64, u64)>,
    pub(super) outstanding: HashMap<ProposalId, Bytes>,
    pub(super) payloads: HashMap<ProposalId, Bytes>,
    pub(super) proposed_at: HashMap<ProposalId, u64>,
    pub(super) changes: BTreeSet<ProposalId>,
}

pub(super) struct Node {
    pub(super) replica: Option<Replica>,
    pub(super) generation: u64,
    pub(super) durable: Vec<Bytes>,
    pub(super) pending: Vec<PendingPersist>,
    /// When the fsync in progress completes, and when the next (grouped) one will.
    pub(super) disk_busy_until: u64,
    pub(super) disk_next_group: Option<u64>,
    /// On a slow machine, until when it is busy with the message it is handling.
    pub(super) cpu_busy_until: u64,
    /// Durable application snapshot (survives crashes).
    pub(super) snapshot: Option<Snapshot>,
    /// Whether this node has persisted at least one durable record (`Replica::new` vs `bootstrap`).
    pub(super) has_persisted: bool,
    /// Simulated byte-level torn tail injected on crash.
    pub(super) torn_tail: Option<disk::TornTail>,
    /// Latest peer snapshot installed (its `through`).
    pub(super) installed: Option<u64>,
    /// Reported `Retired`: shut down once nothing is being written here.
    pub(super) retiring: bool,
    /// Shut down after removal (restarted only if a later change adds it back).
    pub(super) retired: bool,
    pub(super) inc: Incarnation,
}

impl Node {
    fn empty() -> Self {
        Self {
            replica: None,
            generation: 0,
            durable: Vec::new(),
            pending: Vec::new(),
            disk_busy_until: 0,
            disk_next_group: None,
            cpu_busy_until: 0,
            snapshot: None,
            has_persisted: false,
            torn_tail: None,
            installed: None,
            retiring: false,
            retired: false,
            inc: Incarnation::default(),
        }
    }

    pub(super) fn land(
        &mut self,
        node_idx: usize,
        custody: &mut custody::Custody,
        records: impl IntoIterator<Item = Bytes>,
        replace: bool,
    ) -> Result<(), String> {
        if replace {
            self.durable = records.into_iter().collect();
            custody.on_replace(node_idx, &self.durable)?;
        } else {
            let prev = self.durable.len();
            self.durable.extend(records);
            custody.on_append(node_idx, &self.durable[prev..])?;
        }
        if !self.durable.is_empty() {
            self.has_persisted = true;
        }
        Ok(())
    }
}

pub(super) struct SimState {
    pub(super) cfg: SimConfig,
    pub(super) rng: SplitMix64,
    pub(super) nodes: Vec<Node>,
    pub(super) faults: Faults,
    /// The agreed log, as first committed by any replica.
    pub(super) ledger: invariants::Ledger,
    pub(super) report: Report,
    pub(super) trace: trace::TraceLog,
    pub(super) last_new_slot_at: u64,
    pub(super) kv: kv::Kv,
    pub(super) pending_installs: Vec<(usize, usize, u64)>,
    pub(super) history: invariants::History,
    pub(super) custody: custody::Custody,
    /// The membership in force (clients, faults and convergence use it) and its epoch.
    pub(super) members: Vec<usize>,
    pub(super) epoch: u64,
    /// Every announced epoch, and so the members (and majority) of every slot.
    pub(super) epochs: invariants::Epochs,
    pub(super) progress: invariants::Progress,
    /// Bitmask of nodes whose replica state mutated since the last `check_internal`.
    pub(super) touched_nodes: u64,
}

/// A deterministic simulation run.
pub struct Sim {
    clock: Clock<Event>,
    st: SimState,
}

fn cluster_id() -> [u8; 16] {
    *b"quepaxa-sim-test"
}

impl std::fmt::Debug for Sim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sim")
            .field("nodes", &self.st.nodes.len())
            .field("now", &self.clock.now)
            .field("epoch", &self.st.epoch)
            .field("members", &self.st.members)
            .field("faults_on", &self.st.faults.on)
            .finish_non_exhaustive()
    }
}

impl Sim {
    /// Builds a fresh cluster.
    ///
    /// # Panics
    ///
    /// Panics if `cfg.nodes + cfg.spares + cfg.observers > 64`.
    #[must_use]
    pub fn new(cfg: SimConfig) -> Self {
        let rng = SplitMix64::new(cfg.seed);
        let nodes_len = cfg.nodes + cfg.spares + cfg.observers;
        assert!(nodes_len <= 64, "Sim supports at most 64 total replicas (got {nodes_len})");
        let initial: Vec<usize> = (0..cfg.nodes).collect();
        let nodes = (0..nodes_len).map(|_| Node::empty()).collect();
        let faults = Faults::new(cfg.directed_cuts.clone());
        let mut clock = Clock::new();
        let mut st = SimState {
            cfg,
            rng,
            nodes,
            faults,
            ledger: invariants::Ledger::default(),
            report: Report {
                epochs: vec![initial.clone()],
                bytes_sent: vec![0; nodes_len],
                ..Report::default()
            },
            trace: trace::TraceLog::new(),
            last_new_slot_at: 0,
            kv: kv::Kv::new(nodes_len),
            pending_installs: Vec::new(),
            history: invariants::History::default(),
            custody: custody::Custody::new(nodes_len),
            members: initial.clone(),
            epoch: 0,
            epochs: invariants::Epochs { initial, applied: BTreeMap::new() },
            progress: invariants::Progress::default(),
            touched_nodes: 0,
        };
        if let Some((node, at)) = st.cfg.kill {
            clock.push(at * MS, Event::Kill { node });
        }
        for (at, targets) in st.cfg.blackouts.clone() {
            clock.push(at * MS, Event::Blackout { targets });
        }
        if let Some((_, at, _)) = st.cfg.reorder {
            clock.push(at * MS, Event::Reorder);
        }
        for i in 0..st.nodes.len() {
            if st.cfg.absent != Some(i) {
                st.start(&mut clock, i);
            }
        }
        clock.push(0, Event::Tick);
        Self { clock, st }
    }

    /// Runs the fault phase, heals, and checks convergence.
    ///
    /// # Errors
    ///
    /// Returns a diagnostic failure string if an invariant, liveness, or linearizability check fails.
    pub fn run(mut self) -> Result<Report, String> {
        let fault_end = self.st.cfg.fault_phase_ms * MS;
        let heal_end = fault_end + self.st.cfg.heal_budget_ms * MS;
        self.clock
            .run_until(fault_end, false, &mut self.st, |clock, st, ev| {
                st.dispatch(clock, ev)?;
                Ok(false)
            })
            .map_err(|e| self.st.fail(&e))?;
        self.clock.now = self.clock.now.max(fault_end);
        self.st.heal(&mut self.clock);
        if self.st.converged(&self.clock) {
            return self.st.finish_report();
        }
        let done = self
            .clock
            .run_until(heal_end, true, &mut self.st, |clock, st, ev| {
                st.dispatch(clock, ev)?;
                Ok(st.converged(clock))
            })
            .map_err(|e| self.st.fail(&e))?;
        if done {
            self.st.finish_report()
        } else {
            Err(self.st.fail("did not converge after faults stopped"))
        }
    }
}

impl SimState {
    fn finish_report(mut self) -> Result<Report, String> {
        self.report.slots = self.ledger.slots() as u64;
        self.report.entries = self.ledger.entries();
        self.report.proposals = self.ledger.proposals();
        self.report.trace_hash = self.trace.hash();
        if std::env::var_os("QPX_TRACE").is_some() {
            self.report.trace_tail = self.trace.tail(400);
        }
        self.report.reads = self.kv.reads();
        self.report.local_batches = self
            .nodes
            .iter()
            .filter_map(|n| n.replica.as_ref().map(|r| r.inspect().local_batches))
            .max()
            .unwrap_or(0);
        for r in self.nodes.iter().filter_map(|n| n.replica.as_ref()) {
            self.report.entry_probes += r.inspect().entries;
        }
        if std::env::var_os("QPX_SIM_PROBES").is_some() {
            eprintln!("entry probes: seed {} {:?}", self.cfg.seed, self.report.entry_probes);
        }
        self.report.metrics =
            self.nodes.iter().filter_map(|n| n.replica.as_ref().map(|r| r.metrics().clone())).collect();
        self.report.final_order = self
            .members
            .iter()
            .find_map(|&m| self.nodes[m].replica.as_ref())
            .map(|r| r.members().iter().map(|v| v.id.0 as usize).collect())
            .unwrap_or_default();
        if let Err(e) = self.kv.check() {
            return Err(self.fail(&format!("linearizability: {e}")));
        }
        Ok(self.report)
    }

    pub(super) fn fail(&self, what: &str) -> String {
        let tail_len = std::env::var("QPX_TAIL").ok().and_then(|s| s.parse().ok()).unwrap_or(40);
        let tail = self.trace.tail(tail_len);
        let nodes: Vec<String> = self
            .nodes
            .iter()
            .enumerate()
            .map(|(i, n)| {
                let ci = n.replica.as_ref().map(|r| r.commit_index());
                let ei = n.replica.as_ref().map(|r| r.emitted_index());
                format!(
                    "n{i}: commit_index={ci:?} emitted_index={ei:?} next_commit={} outstanding={} pending_persists={}",
                    n.inc.next_commit,
                    n.inc.outstanding.len(),
                    n.pending.len()
                )
            })
            .collect();
        format!(
            "seed {}: {what} (agreed log {} slots)\n{}\n…\n{}",
            self.cfg.seed,
            self.ledger.slots(),
            nodes.join("\n"),
            tail
        )
    }

    pub(super) fn is_observer(&self, i: usize) -> bool {
        i >= self.cfg.nodes + self.cfg.spares
    }

    fn converged(&self, clock: &Clock<Event>) -> bool {
        let target = self.ledger.slots() as u64;
        !clock.has_pending(|e| matches!(e, Event::Restart { .. }))
            && self.members.iter().map(|&i| &self.nodes[i]).all(|n| {
                n.replica.as_ref().is_some_and(|r| r.commit_index() == target && r.emitted_index() == target)
                    && n.inc.next_commit == target
                    && n.inc.outstanding.is_empty()
            })
            && (self.cfg.nodes + self.cfg.spares..self.nodes.len()).map(|i| &self.nodes[i]).all(|n| {
                n.replica.as_ref().is_some_and(|r| {
                    r.commit_index() == target
                        && r.emitted_index() == target
                        && !r.is_member()
                        && r.metrics().live_registers == 0
                }) && n.inc.next_commit == target
            })
            && self
                .nodes
                .iter()
                .all(|n| n.replica.as_ref().is_none_or(|r| r.emitted_index() == r.commit_index()))
            && self.kv.no_pending_reads_on(
                self.members.iter().copied().chain(self.cfg.nodes + self.cfg.spares..self.nodes.len()),
            )
            && (self.cfg.reorder.is_none() || self.report.reorder_in_force_us.is_some())
    }

    pub(super) fn config(&mut self, i: usize) -> Config {
        let members = (0..self.cfg.nodes as u32).map(NodeId).collect();
        let mut seed = [0u8; 32];
        for chunk in seed.chunks_mut(8) {
            chunk.copy_from_slice(&self.rng.next_u64().to_le_bytes());
        }
        let mut cfg = Config::new(cluster_id(), NodeId(i as u32), members, seed);
        cfg.retransmit_interval = core::time::Duration::from_nanos(self.cfg.retransmit_ms * MS);
        cfg.hedge_max = core::time::Duration::from_nanos(self.cfg.hedge_max_ms * MS);
        cfg.max_in_flight_slots = self.cfg.in_flight_slots;
        cfg.tune_in_flight_slots = self.cfg.tune_in_flight_slots;
        cfg.max_batch_bytes = 4096;
        cfg.inline_batch_bytes =
            self.cfg.inline_batch_bytes.unwrap_or_else(|| config::inline_batch_bytes(self.cfg.seed, i));
        cfg.max_message_bytes = self.cfg.max_message_bytes;
        if self.is_observer(i) {
            cfg.follow_interval = Some(core::time::Duration::from_nanos(self.cfg.retransmit_ms * MS));
        }
        if let Some((sustain, hold)) = self.cfg.placement {
            let mut p = quepaxa::PlacementConfig::default();
            p.sustain = core::time::Duration::from_nanos(sustain * MS);
            p.hold = core::time::Duration::from_nanos(hold * MS);
            cfg.placement = Some(p);
        }
        cfg
    }
}
