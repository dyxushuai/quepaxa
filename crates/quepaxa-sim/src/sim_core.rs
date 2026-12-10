//! Shared event clock, fault state, and RNG helpers for [`crate::Sim`] and [`crate::multi::MultiSim`].

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};

use crate::rng::SplitMix64;

pub(crate) const MS: u64 = 1_000_000;

/// Draws a Bernoulli trial with probability `per_mille / 1000`.
/// Never consumes RNG entropy when `per_mille == 0`.
pub(crate) fn chance(rng: &mut SplitMix64, per_mille: u32) -> bool {
    per_mille > 0 && rng.below(1000) < u64::from(per_mille)
}

/// Deterministic virtual-time priority queue preserving FIFO tie-breaking per timestamp.
pub(crate) struct Clock<E> {
    pub(crate) now: u64,
    seq: u64,
    queue: BinaryHeap<Reverse<(u64, u64, E)>>,
}

impl<E: Ord> Default for Clock<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E: Ord> Clock<E> {
    pub(crate) fn new() -> Self {
        Self { now: 0, seq: 0, queue: BinaryHeap::new() }
    }

    pub(crate) fn push(&mut self, at: u64, ev: E) {
        let seq = self.seq;
        self.seq += 1;
        self.queue.push(Reverse((at, seq, ev)));
    }

    pub(crate) fn has_pending(&self, mut pred: impl FnMut(&E) -> bool) -> bool {
        self.queue.iter().any(|Reverse((_, _, e))| pred(e))
    }

    /// Dispatches events up to `end` (`<= end` if `inclusive`, `< end` otherwise),
    /// stopping early if `step` returns `Ok(true)`.
    pub(crate) fn run_until<S>(
        &mut self,
        end: u64,
        inclusive: bool,
        state: &mut S,
        mut step: impl FnMut(&mut Self, &mut S, E) -> Result<bool, String>,
    ) -> Result<bool, String> {
        let mut same_time = 0u32;
        while let Some(&Reverse((at, _, _))) = self.queue.peek() {
            let past = if inclusive { at > end } else { at >= end };
            if past {
                break;
            }
            let Reverse((at, _, ev)) = self.queue.pop().expect("peeked");
            same_time = if at == self.now { same_time + 1 } else { 0 };
            if same_time > 100_000 {
                return Err("livelock: events keep firing without time advancing".to_string());
            }
            self.now = self.now.max(at);
            if step(self, state, ev)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Shared network partition and fault-phase state across simulators.
pub(crate) struct Faults {
    pub(crate) on: bool,
    pub(crate) cut: BTreeSet<usize>,
    pub(crate) directed_cut: BTreeSet<(usize, usize)>,
    scheduled_directed_cuts: Vec<(usize, usize, u64, u64)>,
}

impl Faults {
    pub(crate) fn new(scheduled_directed_cuts: Option<Vec<(usize, usize, u64, u64)>>) -> Self {
        Self {
            on: true,
            cut: BTreeSet::new(),
            directed_cut: BTreeSet::new(),
            scheduled_directed_cuts: scheduled_directed_cuts.unwrap_or_default(),
        }
    }

    pub(crate) fn is_directed_cut(&self, now: u64, from: usize, to: usize) -> bool {
        self.directed_cut.contains(&(from, to))
            || self
                .scheduled_directed_cuts
                .iter()
                .any(|&(f, t, at, ms)| f == from && t == to && (at * MS..(at + ms) * MS).contains(&now))
    }

    pub(crate) fn link_open(&self, now: u64, from: usize, to: usize) -> bool {
        !self.on
            || (self.cut.contains(&from) == self.cut.contains(&to) && !self.is_directed_cut(now, from, to))
    }

    pub(crate) fn heal(&mut self) {
        self.on = false;
        self.cut.clear();
        self.directed_cut.clear();
    }

    /// Picks either an empty target list (all nodes) or a majority subset of `pool`.
    pub(crate) fn pick_blackout_targets(rng: &mut SplitMix64, mut pool: Vec<usize>) -> Vec<usize> {
        if rng.below(2) == 0 {
            return Vec::new();
        }
        let maj = pool.len() / 2 + 1;
        while pool.len() > maj {
            let idx = rng.below(pool.len() as u64) as usize;
            pool.swap_remove(idx);
        }
        pool
    }

    /// Resolves `targets` (empty means `0..total`) filtered by `eligible`.
    pub(crate) fn blackout_victims(
        total: usize,
        targets: &[usize],
        mut eligible: impl FnMut(usize) -> bool,
    ) -> Vec<usize> {
        if targets.is_empty() {
            (0..total).filter(|&i| eligible(i)).collect()
        } else {
            targets.iter().copied().filter(|&i| i < total && eligible(i)).collect()
        }
    }
}
