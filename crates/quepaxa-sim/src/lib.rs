//! Deterministic simulator and invariant oracles for `quepaxa`.
//!
//! Drives real [`Replica`]s through their public API over a seeded virtual network and
//! virtual disks: messages are delayed, reordered, dropped, duplicated and partitioned;
//! replicas crash (losing unsynced writes, possibly tearing the write in progress) and
//! restart with a fresh seed. After every action the log-level oracles run; after the
//! fault phase the cluster must converge and commit every live proposal.

mod actions;
mod config;
pub mod custody;
pub mod disk;
pub mod invariants;
mod kv;
pub mod model;
pub mod multi;
pub mod multi_invariants;
mod rng;
mod trace;

use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};

use bytes::Bytes;
use quepaxa::{Config, Frame, Input, NodeId, Outbound, PersistId, ProposalId, Replica, Slot, Timestamp};

pub use config::{Report, SimConfig, WriteWeights};
pub use rng::SplitMix64;

const MS: u64 = 1_000_000;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Event {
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

struct PendingPersist {
    id: u64,
    records: Vec<Frame>,
    then: Vec<Outbound>,
    replace: bool,
}

/// An application snapshot: the KV state after applying every slot up to `through`.
#[derive(Clone)]
struct Snapshot {
    through: u64,
    state: kv::State,
    core: Bytes,
}

struct Node {
    replica: Option<Replica>,
    generation: u64,
    durable: Vec<Bytes>,
    pending: Vec<PendingPersist>,
    /// When the fsync in progress completes, and when the next (grouped) one will.
    disk_busy_until: u64,
    disk_next_group: Option<u64>,
    /// On a slow machine, until when it is busy with the message it is handling.
    cpu_busy_until: u64,
    timer_at: Option<u64>,
    /// After a timer left a deadline at or before the time it fired: that time and the
    /// replica's fingerprint, to tell a timer storm from progress.
    past_deadline: Option<(u64, u64)>,
    /// Next slot this node's commit stream must deliver.
    next_commit: u64,
    /// When `emitted_index` was first observed stuck at this value behind `commit_index`.
    emit_stuck: Option<(u64, u64)>,
    /// Durable application snapshot (survives crashes).
    snapshot: Option<Snapshot>,
    /// Whether this node has persisted at least one durable record (`Replica::new` vs `bootstrap`).
    has_persisted: bool,
    /// Simulated byte-level torn tail `(stream, unstripped_bad_tail)` injected on crash.
    torn_tail_stream: Option<(Vec<u8>, Bytes)>,
    /// Latest peer snapshot installed (its `through`).
    installed: Option<u64>,
    /// Local proposals of the current incarnation awaiting `Committed`.
    outstanding: HashMap<ProposalId, Bytes>,
    incarnation_payloads: HashMap<ProposalId, Bytes>,
    /// When each local proposal of the current incarnation was made.
    proposed_at: HashMap<ProposalId, u64>,
    /// Membership changes proposed here (they appear in no `Commit`).
    changes: BTreeSet<ProposalId>,
    /// Reported `Retired`: shut down once nothing is being written here.
    retiring: bool,
    /// Shut down after removal (restarted only if a later change adds it back).
    retired: bool,
}

/// A deterministic simulation run.
pub struct Sim {
    cfg: SimConfig,
    rng: SplitMix64,
    now: u64,
    seq: u64,
    queue: BinaryHeap<std::cmp::Reverse<(u64, u64, Event)>>,
    nodes: Vec<Node>,
    cut: BTreeSet<usize>,
    directed_cut: BTreeSet<(usize, usize)>,
    faults_on: bool,
    /// The agreed log, as first committed by any replica.
    ledger: invariants::Ledger,
    report: Report,
    trace: trace::TraceLog,
    last_new_slot_at: u64,
    kv: kv::Kv,
    pending_installs: Vec<(usize, usize, u64)>,
    history: invariants::History,
    custody: custody::Custody,
    /// The membership in force (clients, faults and convergence use it) and its epoch.
    members: Vec<usize>,
    epoch: u64,
    /// Every announced epoch, and so the members (and majority) of every slot.
    epochs: invariants::Epochs,
    progress: invariants::Progress,
    /// Bitmask of nodes whose replica state mutated since the last `check_internal`.
    touched_nodes: u64,
}

fn cluster_id() -> [u8; 16] {
    *b"quepaxa-sim-test"
}

impl std::fmt::Debug for Sim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sim")
            .field("nodes", &self.nodes.len())
            .field("now", &self.now)
            .field("epoch", &self.epoch)
            .field("members", &self.members)
            .field("faults_on", &self.faults_on)
            .finish_non_exhaustive()
    }
}

impl Sim {
    /// Builds a fresh cluster.
    #[must_use]
    pub fn new(cfg: SimConfig) -> Self {
        let rng = SplitMix64::new(cfg.seed);
        let nodes_len = cfg.nodes + cfg.spares + cfg.observers;
        assert!(nodes_len <= 64, "Sim supports at most 64 total replicas (got {nodes_len})");
        let initial: Vec<usize> = (0..cfg.nodes).collect();
        let nodes = (0..nodes_len)
            .map(|_| Node {
                replica: None,
                generation: 0,
                durable: Vec::new(),
                pending: Vec::new(),
                disk_busy_until: 0,
                disk_next_group: None,
                cpu_busy_until: 0,
                timer_at: None,
                past_deadline: None,
                next_commit: 0,
                emit_stuck: None,
                snapshot: None,
                has_persisted: false,
                torn_tail_stream: None,
                installed: None,
                outstanding: HashMap::new(),
                incarnation_payloads: HashMap::new(),
                proposed_at: HashMap::new(),
                changes: BTreeSet::new(),
                retiring: false,
                retired: false,
            })
            .collect();
        let mut sim = Self {
            cfg,
            rng,
            now: 0,
            seq: 0,
            queue: BinaryHeap::new(),
            nodes,
            cut: BTreeSet::new(),
            directed_cut: BTreeSet::new(),
            faults_on: true,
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
        if let Some((node, at)) = sim.cfg.kill {
            sim.push(at * MS, Event::Kill { node });
        }
        for (at, targets) in sim.cfg.blackouts.clone() {
            sim.push(at * MS, Event::Blackout { targets });
        }
        if let Some((_, at, _)) = sim.cfg.reorder {
            sim.push(at * MS, Event::Reorder);
        }
        for i in 0..sim.nodes.len() {
            if sim.cfg.absent != Some(i) {
                sim.start(i);
            }
        }
        sim.push(0, Event::Tick);
        sim
    }

    /// Runs the fault phase, heals, and checks convergence.
    pub fn run(mut self) -> Result<Report, String> {
        let fault_end = self.cfg.fault_phase_ms * MS;
        let heal_end = fault_end + self.cfg.heal_budget_ms * MS;
        let mut same_time = 0u32;
        while let Some(std::cmp::Reverse((at, _, ev))) = self.queue.pop() {
            if at > heal_end {
                break;
            }
            same_time = if at == self.now { same_time + 1 } else { 0 };
            if same_time > 100_000 {
                return Err(self.fail("livelock: events keep firing without time advancing"));
            }
            self.now = at;
            if self.faults_on && self.now >= fault_end {
                self.heal();
            }
            self.dispatch(ev)?;
            if !self.faults_on && self.converged() {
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
                self.report.metrics = self
                    .nodes
                    .iter()
                    .filter_map(|n| n.replica.as_ref().map(|r| r.metrics().clone()))
                    .collect();
                self.report.final_order = self
                    .members
                    .iter()
                    .find_map(|&m| self.nodes[m].replica.as_ref())
                    .map(|r| r.members().iter().map(|v| v.id.0 as usize).collect())
                    .unwrap_or_default();
                if let Err(e) = self.kv.check() {
                    return Err(self.fail(&format!("linearizability: {e}")));
                }
                return Ok(self.report);
            }
        }
        Err(self.fail("did not converge after faults stopped"))
    }

    fn fail(&self, what: &str) -> String {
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
                    n.next_commit,
                    n.outstanding.len(),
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

    fn push(&mut self, at: u64, ev: Event) {
        self.seq += 1;
        self.queue.push(std::cmp::Reverse((at, self.seq, ev)));
    }

    fn chance(&mut self, per_mille: u32) -> bool {
        self.rng.below(1000) < u64::from(per_mille)
    }

    fn heal(&mut self) {
        self.faults_on = false;
        self.cut.clear();
        self.directed_cut.clear();
        self.progress.clear();
        self.trace.line(format!("{} heal", self.now));
        for i in 0..self.nodes.len() {
            if self.nodes[i].replica.is_none() {
                self.push(self.now, Event::Restart { node: i });
            }
        }
    }

    fn is_observer(&self, i: usize) -> bool {
        i >= self.cfg.nodes + self.cfg.spares
    }

    fn converged(&self) -> bool {
        let target = self.ledger.slots() as u64;
        self.queue.iter().all(|std::cmp::Reverse((_, _, e))| !matches!(e, Event::Restart { .. }))
            && self.members.iter().map(|&i| &self.nodes[i]).all(|n| {
                n.replica.as_ref().is_some_and(|r| r.commit_index() == target && r.emitted_index() == target)
                    && n.next_commit == target
                    && n.outstanding.is_empty()
            })
            && (self.cfg.nodes + self.cfg.spares..self.nodes.len()).map(|i| &self.nodes[i]).all(|n| {
                n.replica.as_ref().is_some_and(|r| {
                    r.commit_index() == target
                        && r.emitted_index() == target
                        && !r.is_member()
                        && r.metrics().live_registers == 0
                }) && n.next_commit == target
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

    fn config(&mut self, i: usize) -> Config {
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

    fn start(&mut self, i: usize) {
        let cfg = self.config(i);
        if let Some((stream, unstripped_tail)) = self.nodes[i].torn_tail_stream.take() {
            if let Err(e) = disk::assert_unstripped_tail_rejected(
                &cfg,
                &self.nodes[i].durable,
                unstripped_tail,
                Timestamp(self.now),
            ) {
                panic!("{}", self.fail(&e));
            }
            let recovered = disk::recover_byte_log(&cfg, &stream, Timestamp(self.now))
                .unwrap_or_else(|e| panic!("{}", self.fail(&format!("torn tail recovery failed: {e}"))));
            assert_eq!(
                recovered,
                self.nodes[i].durable,
                "{}",
                self.fail("torn tail recovery altered committed prefix")
            );
            self.report.torn_tails_recovered += 1;
        }
        let records = self.nodes[i].durable.clone();
        let replica = if !self.nodes[i].has_persisted && records.is_empty() {
            Replica::bootstrap(cfg, Timestamp(self.now)).expect("fresh bootstrap must succeed")
        } else {
            assert!(!records.is_empty(), "{}", self.fail(&format!("amnesia on n{i}: durable records empty")));
            Replica::new(cfg, records, Timestamp(self.now)).expect("durable records must recover")
        };
        let node = &mut self.nodes[i];
        node.replica = Some(replica);
        node.generation += 1;
        node.outstanding.clear();
        self.kv.restarted(i);
        node.next_commit = match &node.snapshot {
            Some(snap) => {
                self.kv.set_state(i, snap.state.clone());
                snap.through + 1
            }
            None => 0,
        };
        node.incarnation_payloads.clear();
        node.proposed_at.clear();
        node.changes.clear();
        node.timer_at = None;
        node.past_deadline = None;
        node.emit_stuck = None;
        self.trace.line(format!("{} start n{i} g{}", self.now, node.generation));
        self.drain(i);
        // The application's snapshot may be newer than the replica's last durable compaction.
        if let Some(snap) = self.nodes[i].snapshot.clone()
            && let Some(r) = self.nodes[i].replica.as_mut()
        {
            r.install_snapshot(Timestamp(self.now), Slot(snap.through), snap.core)
                .expect("own snapshot is valid");
            self.drain(i);
        }
    }

    fn crash(&mut self, i: usize) -> Result<(), String> {
        let node = &mut self.nodes[i];
        let Some(r) = node.replica.take() else { return Ok(()) };
        self.report.entry_probes += r.inspect().entries;
        self.history.forget(&self.epochs, i);
        // A prefix of queued writes may finish before the write in progress tears.
        let pending = std::mem::take(&mut node.pending);
        if !pending.is_empty() {
            let tear_at = if pending.len() == 1 { 0 } else { self.rng.below(pending.len() as u64) as usize };
            for (idx, batch) in pending.into_iter().enumerate() {
                if idx < tear_at {
                    if batch.replace {
                        self.nodes[i].durable = batch.records.into_iter().map(Frame::into_bytes).collect();
                        self.custody.on_replace(i, &self.nodes[i].durable).map_err(|e| self.fail(&e))?;
                    } else {
                        let prev = self.nodes[i].durable.len();
                        self.nodes[i].durable.extend(batch.records.into_iter().map(Frame::into_bytes));
                        self.custody
                            .on_append(i, &self.nodes[i].durable[prev..])
                            .map_err(|e| self.fail(&e))?;
                    }
                    continue;
                }
                if idx == tear_at {
                    if batch.replace {
                        // Replacement is atomic (write-new-then-rename): all or nothing.
                        if self.rng.below(2) == 0 {
                            self.nodes[i].durable =
                                batch.records.into_iter().map(Frame::into_bytes).collect();
                            self.custody.on_replace(i, &self.nodes[i].durable).map_err(|e| self.fail(&e))?;
                        }
                    } else {
                        let keep = self.rng.below(batch.records.len() as u64 + 1) as usize;
                        let torn_candidate = (keep < batch.records.len()
                            && self.cfg.torn_tail_per_mille > 0
                            && self.chance(self.cfg.torn_tail_per_mille))
                        .then(|| batch.records[keep].to_bytes());
                        let prev = self.nodes[i].durable.len();
                        self.nodes[i]
                            .durable
                            .extend(batch.records.into_iter().take(keep).map(Frame::into_bytes));
                        self.custody
                            .on_append(i, &self.nodes[i].durable[prev..])
                            .map_err(|e| self.fail(&e))?;
                        if let Some(torn_bytes) = torn_candidate {
                            let (stream, bad_tail) = if self.rng.below(2) == 0 && torn_bytes.len() > 1 {
                                let cut_bytes = 1 + self.rng.below((torn_bytes.len() - 1) as u64) as usize;
                                (
                                    disk::encode_with_torn_tail(
                                        &self.nodes[i].durable,
                                        &torn_bytes,
                                        4 + cut_bytes,
                                    ),
                                    torn_bytes.slice(..cut_bytes),
                                )
                            } else {
                                let pos = self.rng.below(torn_bytes.len() as u64) as usize;
                                let mut bad = torn_bytes.to_vec();
                                bad[pos] ^= 0x5A;
                                let bad = Bytes::from(bad);
                                (
                                    disk::encode_with_torn_tail(&self.nodes[i].durable, &bad, 4 + bad.len()),
                                    bad,
                                )
                            };
                            self.nodes[i].torn_tail_stream = Some((stream, bad_tail));
                        }
                    }
                    break;
                }
            }
        }
        let node = &mut self.nodes[i];
        if !node.durable.is_empty() {
            node.has_persisted = true;
        }
        node.generation += 1;
        node.disk_busy_until = self.now;
        node.disk_next_group = None;
        node.emit_stuck = None;
        self.report.crashes += 1;
        self.trace.line(format!("{} crash n{i}", self.now));
        let down = 50 * MS + self.rng.below(500 * MS);
        self.push(self.now + down, Event::Restart { node: i });
        Ok(())
    }

    fn dispatch(&mut self, ev: Event) -> Result<(), String> {
        match ev {
            Event::Tick => {
                if self.faults_on {
                    self.inject_faults()?;
                    self.check_progress()?;
                }
                if self.faults_on {
                    let rate = self
                        .cfg
                        .propose_schedule
                        .as_ref()
                        .and_then(|steps| {
                            steps.iter().rev().find(|(at, _)| self.now >= *at * MS).map(|&(_, r)| r)
                        })
                        .unwrap_or(self.cfg.propose);
                    if rate <= 1_000 {
                        if self.chance(rate) {
                            let i = self.writer();
                            self.propose(i)?;
                        }
                    } else {
                        for _ in 0..(rate / 1_000) {
                            let i = self.writer();
                            self.propose(i)?;
                        }
                        let rem = rate % 1_000;
                        if rem > 0 && self.chance(rem) {
                            let i = self.writer();
                            self.propose(i)?;
                        }
                    }
                }
                if self.faults_on && self.chance(self.cfg.read) {
                    let i = self.reader();
                    self.read(i)?;
                }
                // Checked only when enabled, so other configurations keep their random streams.
                if self.faults_on && self.cfg.reconfigure > 0 && self.chance(self.cfg.reconfigure) {
                    self.reconfigure()?;
                }
                if self.faults_on && self.cfg.track_leader {
                    self.track_leader();
                }
                if self.faults_on {
                    self.push(self.now + MS, Event::Tick);
                }
            }
            Event::Restart { node } => {
                let killed =
                    self.faults_on && self.cfg.kill.is_some_and(|(k, at)| k == node && self.now >= at * MS);
                if self.nodes[node].replica.is_none() && !killed && !self.nodes[node].retired {
                    self.start(node);
                }
            }
            Event::Kill { node } => self.crash(node)?,
            Event::Blackout { targets } => {
                if self.faults_on {
                    self.blackout(&targets)?;
                }
            }
            Event::Reorder => self.reorder()?,
            Event::Deliver { to, bytes } if self.cpu_cost(to).is_some() => {
                // Queued behind the messages before it, each handled once in arrival order;
                // its effects leave once the machine is done with it.
                let cost = self.cpu_cost(to).expect("checked by the guard");
                let n = &mut self.nodes[to];
                let done = n.cpu_busy_until.max(self.now) + cost;
                n.cpu_busy_until = done;
                self.push(done, Event::Handle { to, bytes });
            }
            Event::Deliver { to, bytes } | Event::Handle { to, bytes } => {
                let Some(r) = self.nodes[to].replica.as_mut() else {
                    return Ok(());
                };
                r.handle(Timestamp(self.now), Input::Message(bytes)).map_err(|e| e.to_string())?;
                self.drain(to);
            }
            Event::PersistDone { node, generation, id } => {
                if self.nodes[node].generation != generation {
                    return Ok(());
                }
                let n = &mut self.nodes[node];
                let pos = n.pending.iter().position(|p| p.id == id).expect("persist completes once");
                let p = n.pending.remove(pos);
                let records = p.records.into_iter().map(Frame::into_bytes);
                let custody_check = if p.replace {
                    n.durable = records.collect();
                    self.custody.on_replace(node, &n.durable)
                } else {
                    let prev = n.durable.len();
                    n.durable.extend(records);
                    self.custody.on_append(node, &n.durable[prev..])
                };
                if let Err(e) = custody_check {
                    return Err(self.fail(&e));
                }
                if !n.durable.is_empty() {
                    n.has_persisted = true;
                }
                for out in p.then {
                    self.net_send(node, &out);
                }
                let r = self.nodes[node].replica.as_mut().expect("live generation");
                r.handle(Timestamp(self.now), Input::Persisted(PersistId(id))).map_err(|e| e.to_string())?;
                self.drain(node);
            }
            Event::Timer { node, generation, at } => {
                let n = &mut self.nodes[node];
                if n.generation != generation || n.timer_at != Some(at) {
                    return Ok(());
                }
                n.timer_at = None;
                let r = n.replica.as_mut().expect("live generation");
                r.handle_timeout(Timestamp(self.now)).map_err(|e| e.to_string())?;
                self.drain(node);
                self.check_timer_storm(node)?;
            }
        }
        self.check_internal()
    }

    /// A random member of the latest membership.
    fn member(&mut self) -> usize {
        self.members[self.rng.below(self.members.len() as u64) as usize]
    }

    fn track_leader(&mut self) {
        let leader = self
            .members
            .iter()
            .find_map(|&m| self.nodes[m].replica.as_ref())
            .map(|r| r.members()[0].id.0 as usize);
        let Some(leader) = leader else { return };
        if self.report.leader_timeline.last().is_none_or(|&(_, l)| l != leader) {
            self.report.leader_timeline.push((self.now / MS, leader));
        }
    }

    /// Where a client writes: a random member, weighted by `write_weights` when set.
    fn writer(&mut self) -> usize {
        let Some(steps) = &self.cfg.write_weights else { return self.member() };
        let weights = match steps.iter().rev().find(|(at, _)| self.now >= at * MS) {
            Some((_, w)) => w.clone(),
            None => return self.member(),
        };
        let live: Vec<(usize, u64)> = self
            .members
            .iter()
            .map(|&m| (m, u64::from(weights.get(m).copied().unwrap_or(0))))
            .filter(|(_, w)| *w > 0)
            .collect();
        let total: u64 = live.iter().map(|(_, w)| w).sum();
        if total == 0 {
            return self.member();
        }
        let mut pick = self.rng.below(total);
        for (m, w) in live {
            if pick < w {
                return m;
            }
            pick -= w;
        }
        unreachable!("pick < total")
    }

    /// Where a client reads: usually a member, sometimes any live replica (one behind, joining,
    /// or removed and not yet retired).
    fn reader(&mut self) -> usize {
        if self.rng.below(4) > 0 {
            return self.member();
        }
        let live: Vec<usize> = (0..self.nodes.len()).filter(|&i| self.nodes[i].replica.is_some()).collect();
        if live.is_empty() {
            return self.member();
        }
        live[self.rng.below(live.len() as u64) as usize]
    }

    /// Proposes replicas drawn from everyone, any number of them from one to all (the
    /// cluster grows, shrinks or keeps its size), at a random member; one time in three,
    /// only a new leader order for the members in force.
    fn reconfigure(&mut self) -> Result<(), String> {
        if self.rng.below(3) == 0 {
            return self.shuffle_order();
        }
        let mut pool: Vec<usize> = (0..self.cfg.nodes + self.cfg.spares).collect();
        for k in (1..pool.len()).rev() {
            pool.swap(k, self.rng.below(k as u64 + 1) as usize);
        }
        pool.truncate(1 + self.rng.below(pool.len() as u64) as usize);
        let i = self.member();
        let Some(r) = self.nodes[i].replica.as_mut() else { return Ok(()) };
        let members = pool.iter().map(|&m| NodeId(m as u32)).collect();
        match r.propose_reconfiguration(Timestamp(self.now), members, Vec::new()) {
            Ok(id) => {
                self.nodes[i].changes.insert(id);
                self.trace.line(format!("{} n{i} proposes members {pool:?}", self.now));
            }
            Err(e) if e.is_retryable() => {}
            Err(e) => return Err(self.fail(&format!("propose_reconfiguration failed: {e}"))),
        }
        self.drain(i);
        Ok(())
    }

    /// Proposes the members in force in a random order.
    fn shuffle_order(&mut self) -> Result<(), String> {
        let mut order = self.members.clone();
        for k in (1..order.len()).rev() {
            order.swap(k, self.rng.below(k as u64 + 1) as usize);
        }
        let i = self.member();
        let Some(r) = self.nodes[i].replica.as_mut() else { return Ok(()) };
        let ids = order.iter().map(|&m| NodeId(m as u32)).collect();
        match r.propose_leader_order(Timestamp(self.now), ids) {
            Ok(id) => {
                self.nodes[i].changes.insert(id);
                self.trace.line(format!("{} n{i} proposes order {order:?}", self.now));
            }
            // The replica may know a newer membership than the simulator's view.
            Err(
                quepaxa::Error::ReconfigurationPending
                | quepaxa::Error::Busy
                | quepaxa::Error::InvalidConfig(_),
            ) => {}
            Err(e) => return Err(self.fail(&format!("propose_leader_order failed: {e}"))),
        }
        self.drain(i);
        Ok(())
    }

    /// Proposes the configured leader order for the members in force.
    fn reorder(&mut self) -> Result<(), String> {
        let (i, _, order) = self.cfg.reorder.clone().expect("scheduled only when configured");
        let members = self.members.iter().map(|&m| NodeId(m as u32)).collect();
        let ids = order.iter().map(|&m| NodeId(m as u32)).collect();
        let Some(r) = self.nodes[i].replica.as_mut() else {
            return Err(self.fail(&format!("n{i} is down when the reorder is due")));
        };
        match r.propose_reconfiguration(Timestamp(self.now), members, ids) {
            Ok(id) => {
                self.nodes[i].changes.insert(id);
                self.trace.line(format!("{} n{i} proposes order {order:?}", self.now));
            }
            Err(e) => return Err(self.fail(&format!("reorder failed: {e}"))),
        }
        self.drain(i);
        Ok(())
    }

    fn inject_faults(&mut self) -> Result<(), String> {
        // The members in force: a change may have grown or shrunk the cluster.
        let n = self.members.len();
        let cut_members = self.members.iter().filter(|m| self.cut.contains(m)).count();
        if let Some((x, at, ms)) = self.cfg.isolate {
            let on = (at * MS..(at + ms) * MS).contains(&self.now);
            if on != self.cut.contains(&x) {
                self.cut = if on { BTreeSet::from([x]) } else { BTreeSet::new() };
                self.trace.line(format!("{} isolate {:?}", self.now, self.cut));
            }
        } else if cut_members > (n - 1) / 2 {
            // A change left the partition holding half of the members or more.
            self.cut.clear();
            self.trace.line(format!("{} heal-partition", self.now));
        } else if self.cut.is_empty() && n > 2 && self.chance(self.cfg.partition) {
            while self.cut.len() < (n - 1) / 2 {
                let x = self.member();
                self.cut.insert(x);
            }
            self.trace.line(format!("{} partition {:?}", self.now, self.cut));
        } else if !self.cut.is_empty() && self.chance(20) {
            self.cut.clear();
            self.trace.line(format!("{} heal-partition", self.now));
        }
        if self.cfg.asymmetric_partition > 0 && n > 2 {
            if self.directed_cut.is_empty() && self.chance(self.cfg.asymmetric_partition) {
                let from = self.member();
                let mut to = self.member();
                while to == from {
                    to = self.member();
                }
                self.directed_cut.insert((from, to));
                self.trace.line(format!("{} directed-cut {from}->{to}", self.now));
            } else if !self.directed_cut.is_empty() && self.chance(40) {
                self.directed_cut.clear();
                self.trace.line(format!("{} heal-directed-cut", self.now));
            }
        }
        if self.cfg.blackout > 0 && self.chance(self.cfg.blackout) {
            if self.rng.below(2) == 0 {
                self.blackout(&[])?;
            } else {
                let mut pool = self.members.clone();
                let maj = n / 2 + 1;
                while pool.len() > maj {
                    let idx = self.rng.below(pool.len() as u64) as usize;
                    pool.swap_remove(idx);
                }
                self.blackout(&pool)?;
            }
        } else {
            // Keep a majority up so the fault phase still makes progress.
            let down = self.members.iter().filter(|&&m| self.nodes[m].replica.is_none()).count();
            if down < (n - 1) / 2 && self.chance(self.cfg.crash) {
                let i = self.member();
                self.crash(i)?;
            }
        }
        Ok(())
    }

    fn blackout(&mut self, targets: &[usize]) -> Result<(), String> {
        let victims: Vec<usize> = if targets.is_empty() {
            (0..self.nodes.len())
                .filter(|&i| {
                    self.nodes[i].replica.is_some()
                        && !self.nodes[i].retired
                        && self.cfg.kill.is_none_or(|(k, at)| !(k == i && self.now >= at * MS))
                })
                .collect()
        } else {
            targets
                .iter()
                .copied()
                .filter(|&i| {
                    i < self.nodes.len()
                        && self.nodes[i].replica.is_some()
                        && !self.nodes[i].retired
                        && self.cfg.kill.is_none_or(|(k, at)| !(k == i && self.now >= at * MS))
                })
                .collect()
        };
        if victims.is_empty() {
            return Ok(());
        }
        self.trace.line(format!("{} blackout {victims:?}", self.now));
        self.report.blackouts += 1;
        for i in victims {
            self.crash(i)?;
        }
        Ok(())
    }

    fn propose(&mut self, i: usize) -> Result<(), String> {
        let n = self.ledger.proposals();
        let min_bytes = match self.cfg.payload_bytes {
            Some((lo, hi)) if hi > lo => lo + self.rng.below((hi - lo + 1) as u64) as usize,
            Some((lo, _)) => lo,
            None => 0,
        };
        let payload = kv::write_payload(n as u64 % kv::KEYS, &format!("n{i}-p{n}"), min_bytes);
        let Some(r) = self.nodes[i].replica.as_mut() else {
            return Ok(());
        };
        match r.propose(Timestamp(self.now), payload.clone()) {
            Ok(id) => {
                self.ledger.proposed(payload.clone());
                self.kv.write_invoked(payload.clone());
                self.nodes[i].outstanding.insert(id, payload.clone());
                self.nodes[i].incarnation_payloads.insert(id, payload);
                self.nodes[i].proposed_at.insert(id, self.now);
            }
            Err(quepaxa::Error::Busy) => {}
            Err(e) => return Err(self.fail(&format!("propose failed: {e}"))),
        }
        self.drain(i);
        Ok(())
    }

    fn read(&mut self, i: usize) -> Result<(), String> {
        let key = b'0' + self.rng.below(kv::KEYS) as u8;
        let Some(r) = self.nodes[i].replica.as_mut() else { return Ok(()) };
        match r.read_barrier(Timestamp(self.now)) {
            Ok(id) => self.kv.read_invoked(i, id, key),
            Err(quepaxa::Error::Busy) => {}
            Err(e) => return Err(self.fail(&format!("read_barrier failed: {e}"))),
        }
        self.drain(i);
        Ok(())
    }
}

// Compiles and runs the README's code blocks as doctests. It lives here because this crate
// is never published: in the packaged `quepaxa` the README's path would not resolve.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeDoctests;
