//! Bounded systematic exploration of real replicas (delay-bounded model checking).
//!
//! A deterministic default scheduler runs events in arrival order (message deliveries and
//! persist completions) and fires the earliest timer when nothing else is pending. The
//! explorer enumerates every schedule that deviates from it at most `deviations` times,
//! where a deviation is: delivering or completing any other pending event first, losing a
//! message, duplicating one, firing a timer early, or crashing a replica (losing any
//! suffix of the write in progress) and restarting it. Most concurrency bugs need only a
//! few deviations, which makes this far more effective than unguided interleaving search.
//! States are deduplicated by fingerprint; every state is checked for agreement, ordered
//! commits, and `Committed` only for logged entries.

mod actions;
mod state;
mod steps;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use quepaxa::inspect::EntryProbes;
use quepaxa::{Config, NodeId, PersistId, ProposalId, Replica, Timestamp};

pub use self::state::ModelProbe;
use self::state::State;
use self::steps::{SETTLE_STEPS, replay, settle};
pub use crate::config::{ModelConfig, ModelReport};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PersistData {
    records: Vec<Bytes>,
    then: Vec<(usize, Bytes)>,
    replace: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Event {
    Deliver { from: usize, to: usize, bytes: Bytes, at: u64 },
    Persisted { node: usize, id: PersistId, data: Arc<PersistData> },
}

#[derive(Clone)]
struct MNode {
    replica: Replica,
    durable: Vec<Bytes>,
    durable_fp: u64,
    now: u64,
    next_commit: u64,
    deadline: Option<Timestamp>,
    starts: u64,
    /// Own proposals of the current incarnation, by id.
    proposed: BTreeMap<ProposalId, Bytes>,
    /// Proposals whose client received `Committed`.
    acked: BTreeSet<ProposalId>,
    /// Reads in progress: the slot each must cover.
    reads: BTreeMap<ProposalId, u64>,
    /// Latest compacted snapshot `(through, core_state)` on this replica.
    snapshot: Option<(u64, Bytes)>,
    /// Installed at least one peer snapshot.
    installed_snapshot: bool,
    /// Cached `replica.fingerprint()`, updated when mutated.
    replica_fp: u64,
    /// Cached per-node state fingerprint, updated when mutated.
    node_fp: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Run(usize),
    Lose(usize),
    Duplicate(usize),
    Timeout(usize),
    Heal,
    Isolate(usize),
    CutLink(usize, usize),
    Crash { node: usize, keep: usize },
}

fn ids(members: &[NodeId]) -> Vec<usize> {
    members.iter().map(|m| m.0 as usize).collect()
}

/// Deterministic node config; `starts` varies the seed across restarts.
fn config(n: usize, i: usize, starts: u64, inline_batch_bytes: u32) -> Config {
    // A spare (`i >= n`) runs with the original membership and waits to be added.
    let mut seed = [0u8; 32];
    seed[0] = i as u8;
    seed[1..9].copy_from_slice(&starts.to_le_bytes());
    let members = (0..n as u32).map(NodeId).collect();
    let mut cfg = Config::new(*b"quepaxa-modelchk", NodeId(i as u32), members, seed);
    cfg.max_in_flight_slots = 2;
    cfg.inline_batch_bytes = inline_batch_bytes;
    cfg
}

const KIND_DATA: u8 = 13;

impl MNode {
    fn sync_durable_fp(&mut self, appended_from: Option<usize>) {
        use std::hash::{Hash, Hasher};
        match appended_from {
            Some(prev) => {
                let mut h = quepaxa::inspect::FastHasher::default();
                self.durable_fp.hash(&mut h);
                for rec in &self.durable[prev..] {
                    rec.hash(&mut h);
                }
                self.durable_fp = h.finish();
            }
            None => {
                let mut h = quepaxa::inspect::FastHasher::default();
                for rec in &self.durable {
                    rec.hash(&mut h);
                }
                self.durable_fp = h.finish();
            }
        }
    }

    fn refresh_fp(&mut self) {
        use std::hash::{Hash, Hasher};
        self.replica_fp = self.replica.fingerprint();
        self.deadline = self.replica.next_deadline();
        let mut h = quepaxa::inspect::FastHasher::default();
        (
            self.replica_fp,
            self.durable_fp,
            self.durable.len(),
            self.now,
            self.next_commit,
            &self.proposed,
            &self.acked,
            &self.reads,
            &self.snapshot,
            self.installed_snapshot,
        )
            .hash(&mut h);
        self.node_fp = h.finish();
    }
}

fn initial(cfg: &ModelConfig) -> Result<State, String> {
    let total = cfg.nodes + cfg.spares;
    let mut nodes = Vec::with_capacity(total);
    for i in 0..total {
        let replica = Replica::bootstrap(config(cfg.nodes, i, 0, cfg.inline_batch_bytes), Timestamp(0))
            .map_err(|e| e.to_string())?;
        let mut node = MNode {
            replica,
            durable: Vec::new(),
            durable_fp: 0,
            now: 0,
            next_commit: 0,
            deadline: None,
            starts: 0,
            proposed: BTreeMap::new(),
            acked: BTreeSet::new(),
            reads: BTreeMap::new(),
            snapshot: None,
            installed_snapshot: false,
            replica_fp: 0,
            node_fp: 0,
        };
        node.sync_durable_fp(None);
        node.refresh_fp();
        nodes.push(Arc::new(node));
    }
    let mut init = State {
        nodes,
        touched: if total < 64 { (1u64 << total) - 1 } else { u64::MAX },
        events: VecDeque::new(),
        deviations: cfg.deviations,
        crashes: cfg.crashes,
        isolated: None,
        directed_cuts: BTreeSet::new(),
        asymmetric_partitions: cfg.asymmetric_partitions,
        down: None,
        inline_batch_bytes: cfg.inline_batch_bytes,
        drop_data_to: cfg.drop_data_to,
        crash_after_warmup: cfg.crash_after_warmup,
        crash_on_parked: cfg.crash_on_parked,
        compact_on_commit: cfg.compact_on_commit,
        history: Arc::new(crate::invariants::History::default()),
        custody: Arc::new(crate::custody::Custody::new(total)),
        ledger: Arc::new(crate::invariants::Ledger::default()),
        required: Arc::new(Vec::new()),
        read_at: cfg.reads.clone(),
        depth: 0,
        slow_disk: cfg.slow_disk,
        slow_net: cfg.slow_net,
        later: cfg.later.clone(),
        silenced: cfg.silenced,
        link_delay: cfg.link_delay,
        warmup: BTreeSet::new(),
        deputy: false,
        epochs: crate::invariants::Epochs { initial: (0..cfg.nodes).collect(), applied: BTreeMap::new() },
        reconfigure: None,
        change: None,
        rival: None,
        rival_change: None,
    };
    for i in 0..init.nodes.len() {
        init.drain(i)?;
    }
    if let Some((at, members)) = &cfg.reconfigure {
        let members: Vec<NodeId> = members.iter().map(|&m| NodeId(m as u32)).collect();
        let n = init.node_mut(*at);
        let id = n
            .replica
            .propose_reconfiguration(Timestamp(0), members.clone(), members.clone())
            .map_err(|e| e.to_string())?;
        init.reconfigure = Some(members);
        init.change = Some((*at, id));
        init.drain(*at)?;
    }
    if let Some((at, members)) = &cfg.rival {
        let members: Vec<NodeId> = members.iter().map(|&m| NodeId(m as u32)).collect();
        let n = init.node_mut(*at);
        let id = n
            .replica
            .propose_reconfiguration(Timestamp(0), members.clone(), members.clone())
            .map_err(|e| e.to_string())?;
        init.rival = Some(members);
        init.rival_change = Some((*at, id));
        init.drain(*at)?;
    }
    for (k, &i) in cfg.proposals.iter().enumerate() {
        let payload = init.pad_payload(Bytes::from(format!("w{k}@n{i}")));
        init.warmup.insert(payload.clone());
        init.propose(i, payload)?;
    }
    init.observe()?;
    Ok(init)
}

#[derive(Default)]
struct IdHasher(u64);

impl std::hash::Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("IdHasher only hashes u64 fingerprints");
    }
    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

/// Trail node recording the parent index and step taken in [`explore_dfs`].
#[doc(hidden)]
#[derive(Debug)]
pub struct TrailNode<S> {
    parent: usize,
    step: Option<S>,
}

fn unwind_path<S: Copy>(trail: &[TrailNode<S>], mut idx: usize) -> Vec<S> {
    let mut path = Vec::new();
    while let Some(step) = trail[idx].step {
        path.push(step);
        idx = trail[idx].parent;
    }
    path.reverse();
    path
}

/// Visit decision for [`explore_dfs`].
#[doc(hidden)]
#[derive(Debug)]
pub enum DfsStep<N> {
    /// Expand children from this state.
    Expand(N),
    /// Depth bound reached; do not expand children.
    DepthLimited,
    /// Stop exploration early.
    Stop,
}

fn should_visit(
    best_depth: &mut HashMap<u64, usize, std::hash::BuildHasherDefault<IdHasher>>,
    fp: u64,
    depth: usize,
) -> bool {
    match best_depth.get_mut(&fp) {
        Some(&mut d) if d <= depth => false,
        Some(d) => {
            *d = depth;
            true
        }
        None => {
            best_depth.insert(fp, depth);
            true
        }
    }
}

/// Depth-bounded DFS with best-depth deduplication (`best_depth[fp] <= depth` prunes, shallower
/// arrivals re-explore).
///
/// # Errors
///
/// Propagates errors returned by `on_visit` or `expand`.
#[doc(hidden)]
pub fn explore_dfs<N, S: Copy>(
    init: N,
    init_fp: u64,
    init_depth: usize,
    mut on_visit: impl FnMut(N, usize, &[TrailNode<S>]) -> Result<DfsStep<N>, String>,
    mut expand: impl FnMut(&N, usize, &[TrailNode<S>], &mut dyn FnMut(N, u64, usize, S)) -> Result<(), String>,
) -> Result<(), String> {
    let mut best_depth: HashMap<u64, usize, std::hash::BuildHasherDefault<IdHasher>> = HashMap::default();
    best_depth.insert(init_fp, init_depth);
    let mut trail = vec![TrailNode { parent: 0, step: None }];
    let mut stack: Vec<(N, usize)> = vec![(init, 0)];
    while let Some((node, path_idx)) = stack.pop() {
        let node = match on_visit(node, path_idx, &trail)? {
            DfsStep::Stop => break,
            DfsStep::DepthLimited => continue,
            DfsStep::Expand(n) => n,
        };
        let mut children = Vec::new();
        expand(&node, path_idx, &trail, &mut |next, fp, depth, step| {
            if should_visit(&mut best_depth, fp, depth) {
                children.push((next, step));
            }
        })?;
        for (next, step) in children {
            let child_idx = trail.len();
            trail.push(TrailNode { parent: path_idx, step: Some(step) });
            stack.push((next, child_idx));
        }
    }
    Ok(())
}

/// Explores the bounded schedule space; `Err` carries the violating schedule.
///
/// # Errors
///
/// Returns an error describing the violated invariant and the violating schedule path.
pub fn check(cfg: &ModelConfig) -> Result<ModelReport, String> {
    let init = initial(cfg)?;
    let init_fp = init.fingerprint();
    let init_depth = init.depth;
    let mut report = ModelReport { exhausted: true, ..ModelReport::default() };
    explore_dfs(
        init,
        init_fp,
        init_depth,
        |state, path_idx, trail| {
            report.states += 1;
            let metrics = || state.nodes.iter().map(|n| n.replica.metrics());
            report.hedged += usize::from(metrics().any(|m| m.hedged > 0));
            report.stepped_aside += usize::from(metrics().any(|m| m.stepped_aside > 0));
            report.deputy += usize::from(state.deputy);
            report.reconfigured += usize::from(!state.epochs.applied.is_empty());
            report.parked += usize::from(metrics().any(|m| m.parked_requests > 0));
            report.fetches += usize::from(metrics().any(|m| m.fetches > 0));
            report.fetch_retries += usize::from(metrics().any(|m| m.fetch_retries > 0));
            report.snapshots_installed += usize::from(state.nodes.iter().any(|n| n.installed_snapshot));
            report.asymmetric_cuts += usize::from(!state.directed_cuts.is_empty());
            if report.states >= cfg.max_states {
                report.exhausted = false;
                return Ok(DfsStep::Stop);
            }
            if state.complete() {
                report.complete += 1;
            }
            report.served += usize::from(state.served());
            if state.depth >= cfg.max_depth {
                // Liveness under the fair default schedule: a long path must still settle.
                if let Err(e) = settle(state, SETTLE_STEPS) {
                    let path = unwind_path(trail, path_idx);
                    if std::env::var("QPX_MODEL_REPLAY").is_ok() {
                        replay(cfg, &path);
                    }
                    return Err(format!("{e}\nschedule ({} steps): {path:?}", path.len()));
                }
                report.depth_limited += 1;
                report.exhausted = false;
                return Ok(DfsStep::DepthLimited);
            }
            Ok(DfsStep::Expand(state))
        },
        |state, path_idx, trail, emit| {
            let steps = state.steps();
            // With nothing left to run, every client write must have committed somewhere and
            // every read finished. A replica that missed a decision may stay behind: it learns
            // it from the next message, and an idle cluster sends none.
            let idle = steps.first().is_none_or(|(s, d)| *d || matches!(s, Step::Crash { .. }));
            if idle && !state.served() {
                let path = unwind_path(trail, path_idx);
                return Err(format!(
                    "liveness: nothing left to run with client operations unfinished (log {} slots)\nschedule ({} steps): {path:?}",
                    state.ledger.slots(),
                    path.len()
                ));
            }
            for (step, deviation) in steps {
                let mut next = state.clone();
                if deviation {
                    next.deviations -= 1;
                }
                let checked = next.apply(step).and_then(|()| next.observe());
                if let Err(e) = checked {
                    let mut path = unwind_path(trail, path_idx);
                    path.push(step);
                    return Err(format!("{e}\nschedule ({} steps): {path:?}", path.len()));
                }
                report.entry_probes += probes_added(state, &next);
                let fp = next.fingerprint();
                let depth = next.depth;
                emit(next, fp, depth, step);
            }
            Ok(())
        },
    )?;
    if report.depth_limited > 0 || report.states >= cfg.max_states {
        report.exhausted = false;
    }
    Ok(report)
}

/// What the replicas of `after` ran into since `before`, one step earlier (a replica that
/// restarted counts from zero).
fn probes_added(before: &State, after: &State) -> EntryProbes {
    let mut added = EntryProbes::default();
    for (b, a) in before.nodes.iter().zip(&after.nodes) {
        let (now, then) = (a.replica.entry_probes(), b.replica.entry_probes());
        added += if a.starts == b.starts {
            EntryProbes {
                d1: now.d1 - then.d1,
                d2_own: now.d2_own - then.d2_own,
                d2_foreign: now.d2_foreign - then.d2_foreign,
                d2_restarts: now.d2_restarts - then.d2_restarts,
                d3: now.d3 - then.d3,
                d4: now.d4 - then.d4,
            }
        } else {
            now
        };
    }
    added
}
