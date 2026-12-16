use std::sync::Arc;

use quepaxa::{Input, Timestamp};

use super::state::State;
use super::{Event, Step};

/// Default steps a depth-limited state may take to settle. QuePaxa terminates with
/// probability 1 (each leaderless round decides with probability > 1/2 under a
/// content-oblivious schedule), so long tails are expected but must end.
pub(super) const SETTLE_STEPS: usize = 5_000;

impl State {
    /// Crash-restarts are bounded by their own budget, not by deviations.
    fn crash_steps(&self, steps: &mut Vec<(Step, bool)>) {
        if self.crashes == 0 {
            return;
        }
        for i in 0..self.nodes.len() {
            if self.down == Some(i) {
                continue;
            }
            let first = self.events.iter().find_map(|e| match e {
                Event::Persisted { node, data, .. } if *node == i => Some((data.records.len(), data.replace)),
                _ => None,
            });
            let keeps = match first {
                None => 1,
                Some((_, true)) => 2,
                Some((n, false)) => n + 1,
            };
            for keep in 0..keeps {
                steps.push((Step::Crash { node: i, keep }, false));
            }
        }
    }

    /// The default step, then every deviation still affordable.
    pub(super) fn steps(&self) -> Vec<(Step, bool)> {
        let earliest_timer = || {
            (0..self.nodes.len())
                .filter(|&i| self.down != Some(i))
                .filter_map(|i| self.nodes[i].deadline.map(|t| (t, i)))
                .min()
                .map(|(_, i)| i)
        };
        let slow = |e: &Event| match e {
            Event::Persisted { node, .. } => self.slow_disk == Some(*node),
            Event::Deliver { from, .. } => self.slow_net == Some(*from),
        };
        // The first event in arrival order that is not slow, else the first slow one once no
        // timer is left. Either is runnable: no earlier persist of its node precedes it (a
        // replica's persists are all slow or none are).
        let first = self.events.iter().position(|e| !slow(e));
        let mut steps = Vec::new();
        let default = match (first, earliest_timer()) {
            (Some(k), _) => Some(Step::Run(k)),
            (None, Some(i)) => Some(Step::Timeout(i)),
            (None, None) if !self.events.is_empty() => Some(Step::Run(0)),
            // A partition that outlives all other activity heals.
            (None, None) if self.isolated.is_some() || !self.directed_cuts.is_empty() => Some(Step::Heal),
            (None, None) => None,
        };
        let default_run = match default {
            Some(Step::Run(k)) => Some(k),
            _ => None,
        };
        let default_timer = match default {
            Some(Step::Timeout(i)) => Some(i),
            _ => None,
        };
        steps.extend(default.map(|s| (s, false)));
        self.crash_steps(&mut steps);
        if self.deviations == 0 {
            return steps;
        }
        let mut persist_seen = 0u64;
        for (k, e) in self.events.iter().enumerate() {
            // Persists of one replica complete in order (the caller contract).
            let in_order = match e {
                Event::Persisted { node, .. } => {
                    let b = 1u64 << (*node & 63);
                    let fresh = (persist_seen & b) == 0;
                    persist_seen |= b;
                    fresh
                }
                Event::Deliver { .. } => true,
            };
            if Some(k) != default_run && in_order {
                steps.push((Step::Run(k), true));
            }
            if matches!(e, Event::Deliver { .. }) {
                steps.push((Step::Lose(k), true));
                steps.push((Step::Duplicate(k), true));
            }
        }
        for i in 0..self.nodes.len() {
            if self.down == Some(i) {
                continue;
            }
            if Some(i) != default_timer && self.nodes[i].deadline.is_some() {
                steps.push((Step::Timeout(i), true));
            }
            if self.isolated.is_none()
                && self.down.is_none()
                && self.crash_after_warmup.is_none()
                && self.crash_on_parked.is_none()
            {
                steps.push((Step::Isolate(i), true));
                if self.asymmetric_partitions {
                    for j in 0..self.nodes.len() {
                        if i != j && !self.directed_cuts.contains(&(i, j)) {
                            steps.push((Step::CutLink(i, j), true));
                        }
                    }
                }
            }
        }
        steps
    }

    pub(super) fn apply(&mut self, step: Step) -> Result<(), String> {
        self.depth += 1;
        match step {
            Step::Run(k) => match self.events.remove(k).expect("offered event exists") {
                Event::Deliver { to, bytes, at, .. } => {
                    let n = self.node_mut(to);
                    n.now = n.now.max(at);
                    n.replica.handle(Timestamp(n.now), Input::Message(bytes)).map_err(|e| e.to_string())?;
                    self.drain(to)
                }
                Event::Persisted { node, id, data } => {
                    if data.replace {
                        let replaced = {
                            let n = self.node_mut(node);
                            n.durable.clone_from(&data.records);
                            n.sync_durable_fp(None);
                            n.durable.clone()
                        };
                        Arc::make_mut(&mut self.custody).on_replace(node, &replaced)?;
                    } else {
                        let added = {
                            let n = self.node_mut(node);
                            let prev = n.durable.len();
                            n.durable.extend(data.records.iter().cloned());
                            n.sync_durable_fp(Some(prev));
                            n.durable[prev..].to_vec()
                        };
                        Arc::make_mut(&mut self.custody).on_append(node, &added)?;
                    }
                    for (to, bytes) in &data.then {
                        self.post(node, *to, bytes.clone());
                    }
                    let n = self.node_mut(node);
                    n.replica.handle(Timestamp(n.now), Input::Persisted(id)).map_err(|e| e.to_string())?;
                    self.drain(node)
                }
            },
            Step::Lose(k) => {
                self.events.remove(k);
                Ok(())
            }
            Step::Duplicate(k) => {
                let e = self.events[k].clone();
                self.events.push_back(e);
                Ok(())
            }
            Step::Timeout(i) => {
                let Some(Timestamp(at)) = self.nodes[i].replica.next_deadline() else { return Ok(()) };
                let before = self.nodes[i].replica_fp;
                {
                    let n = self.node_mut(i);
                    n.now = n.now.max(at);
                    n.replica.handle_timeout(Timestamp(n.now)).map_err(|e| e.to_string())?;
                }
                self.drain(i)?;
                // A timer that changes nothing and stays due fires again at once, forever.
                let n = &self.nodes[i];
                match n.replica.next_deadline() {
                    Some(Timestamp(d)) if d <= n.now && n.replica.fingerprint() == before => Err(format!(
                        "timer storm: n{i} keeps firing its deadline {d} at {} without progress",
                        n.now
                    )),
                    _ => Ok(()),
                }
            }
            Step::Heal => {
                self.isolated = None;
                self.directed_cuts.clear();
                Ok(())
            }
            Step::Isolate(node) => {
                self.isolate(node);
                Ok(())
            }
            Step::CutLink(from, to) => {
                self.cut_link(from, to);
                Ok(())
            }
            Step::Crash { node, keep } => self.crash(node, keep),
        }
    }
}

/// Heals any partition and slow disk or link, then follows the default schedule until
/// nothing is pending (no events, no timers): liveness once the network is whole again.
pub(super) fn settle(mut st: State, max: usize) -> Result<(), String> {
    st.isolated = None;
    st.directed_cuts.clear();
    st.silenced = None;
    st.slow_disk = None;
    st.slow_net = None;
    for _ in 0..max {
        if st.events.is_empty()
            && st
                .nodes
                .iter()
                .enumerate()
                .filter(|(i, _)| st.down != Some(*i))
                .all(|(_, n)| n.replica.next_deadline().is_none())
        {
            return if st.served() {
                Ok(())
            } else {
                Err(format!(
                    "liveness: settled with client operations unfinished (log {} slots)",
                    st.ledger.slots()
                ))
            };
        }
        // The default step comes first; a crash is never one.
        let Some((step, _)) = st.steps().into_iter().next().filter(|(s, _)| !matches!(s, Step::Crash { .. }))
        else {
            return Ok(());
        };
        st.apply(step)?;
        st.observe()?;
    }
    Err(format!("liveness: still busy after {max} default steps (log {} slots)", st.ledger.slots()))
}

/// Debug aid (`QPX_MODEL_REPLAY=1`): re-runs `path`, printing what every step produced.
pub(super) fn replay(cfg: &super::ModelConfig, path: &[Step]) {
    let mut st = super::initial(cfg).expect("initial state");
    for (k, step) in path.iter().enumerate() {
        let before = st.events.len();
        let _ = st.apply(*step);
        st.refresh_all_fps();
        let new: Vec<String> = st
            .events
            .iter()
            .skip(before.saturating_sub(1))
            .map(|e| match e {
                Event::Deliver { to, bytes, .. } => {
                    format!("msg->{to} k{}", super::actions::first_wire_sub_kind(bytes).unwrap_or(0))
                }
                Event::Persisted { node, data, .. } => {
                    let kinds: Vec<u8> =
                        data.records.iter().map(|r| r.get(8).copied().unwrap_or(0)).collect();
                    format!("persist@{node} rec{kinds:?}")
                }
            })
            .collect();
        eprintln!("{k:3} {step:?} -> {new:?}");
    }
}
