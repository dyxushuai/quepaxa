//! Write-rate smoothing, commit-tail aggregation, and round-trip cost ranking for leader
//! placement.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use super::policy::Policy;
use super::{PeerTables, fresh};
use crate::types::{NodeId, Timestamp};

/// Folds the round's writes into smoothed per-origin rates (8× the per-round count).
pub(super) fn fold_rates(
    rates: &mut BTreeMap<NodeId, u64>,
    writes: BTreeMap<NodeId, u64>,
    members: &[NodeId],
) {
    for origin in writes.keys() {
        rates.entry(*origin).or_default();
    }
    // A writer converges to eight times its writes per round; one that stopped decays
    // (rounded up) to nothing, and one that left no longer counts.
    rates.retain(|origin, rate| {
        *rate = match writes.get(origin).copied().unwrap_or(0) {
            0 => *rate - rate.div_ceil(8),
            n => *rate - *rate / 8 + n,
        };
        *rate > 0 && members.contains(origin)
    });
}

/// The round's writer-weighted tail commit latency, in microseconds, if writers with at
/// least half the writes reported one.
pub(super) fn writers_tail(
    now: Timestamp,
    me: NodeId,
    rates: &BTreeMap<NodeId, u64>,
    own_tail: Option<u64>,
    observed: &BTreeMap<NodeId, (u64, Timestamp)>,
    members: &[NodeId],
) -> Option<u64> {
    let (mut seen, mut weight, mut total) = (0u128, 0u128, 0u128);
    for (&origin, &rate) in rates.iter().filter(|(o, _)| members.contains(o)) {
        let rate = u128::from(rate);
        total += rate;
        let tail = if origin == me {
            own_tail
        } else {
            observed.get(&origin).filter(|(_, at)| fresh(*at, now)).map(|(t, _)| *t)
        };
        if let Some(tail) = tail {
            seen += rate * u128::from(tail);
            weight += rate;
        }
    }
    if weight == 0 || 2 * weight < total {
        return None;
    }
    Some(u64::try_from(seen / weight / 1_000).unwrap_or(u64::MAX))
}

/// Read-only view over RTT measurements and smoothed write rates for ranking candidates.
pub(super) struct RttView<'a> {
    pub(super) now: Timestamp,
    pub(super) me: NodeId,
    pub(super) rtt: &'a BTreeMap<NodeId, (u64, Timestamp)>,
    pub(super) tables: &'a PeerTables,
    pub(super) rates: &'a BTreeMap<NodeId, u64>,
}

impl RttView<'_> {
    /// The smoothed round trip to `member`, if sampled recently.
    pub(super) fn fresh_rtt(&self, member: NodeId) -> Option<u64> {
        self.rtt.get(&member).filter(|(_, at)| fresh(*at, self.now)).map(|(rtt, _)| *rtt)
    }

    /// The round trip between `a` and `b` as `a` (or, failing that, `b`) last reported it,
    /// if fresh.
    fn rtt_between(&self, a: NodeId, b: NodeId) -> Option<u64> {
        let row = |from: NodeId, to: NodeId| {
            if from == self.me {
                return self.fresh_rtt(to);
            }
            let (table, at) = self.tables.get(&from)?;
            fresh(*at, self.now).then(|| table.iter().find(|(n, _)| *n == to).map(|(_, r)| *r))?
        };
        if a == b { Some(0) } else { row(a, b).or_else(|| row(b, a)) }
    }

    /// The round trip from `c` to the member completing a majority of `members` (`c`
    /// itself at zero), if enough round trips are known.
    fn quorum_rtt(&self, c: NodeId, members: &[NodeId]) -> Option<u64> {
        let mut rtts: Vec<u64> = members.iter().filter_map(|&m| self.rtt_between(c, m)).collect();
        let majority = members.len() / 2 + 1;
        if rtts.len() < majority {
            return None;
        }
        rtts.sort_unstable();
        Some(rtts[majority - 1])
    }

    /// Majority median of fresh round trips from `self.me` to `members` (excluding `self.me`),
    /// falling back to the largest fresh sample seen so far when fewer than a majority exist.
    pub(super) fn quorum_rtt_estimate(&self, members: &[NodeId]) -> Option<u64> {
        let mut peer_rtts: Vec<u64> =
            members.iter().filter(|&&m| m != self.me).filter_map(|&m| self.fresh_rtt(m)).collect();
        if peer_rtts.is_empty() {
            return None;
        }
        peer_rtts.sort_unstable();
        let needed_peers = if members.contains(&self.me) { members.len() / 2 } else { members.len() / 2 + 1 };
        let idx = if peer_rtts.len() >= needed_peers && needed_peers > 0 {
            needed_peers - 1
        } else {
            peer_rtts.len() - 1
        };
        Some(peer_rtts[idx])
    }

    /// Candidate `c`'s cost over `members`, or none if it cannot be ranked.
    pub(super) fn cost(&self, c: NodeId, members: &[NodeId]) -> Option<u128> {
        let own_table = self.tables.get(&c).is_some_and(|(_, at)| fresh(*at, self.now));
        if c != self.me && !own_table {
            return None;
        }
        let (mut sum, mut total) = (0u128, 0u128);
        for (&origin, &rate) in self.rates.iter().filter(|(o, _)| members.contains(o)) {
            let rtt = self.rtt_between(origin, c)?;
            sum = sum.checked_add(u128::from(rate).checked_mul(u128::from(rtt))?)?;
            total += u128::from(rate);
        }
        sum.checked_add(total.checked_mul(u128::from(self.quorum_rtt(c, members)?))?)
    }

    pub(super) fn costs(&self, order: &[NodeId]) -> Vec<Option<u128>> {
        order.iter().map(|&c| self.cost(c, order)).collect()
    }

    /// The order for a membership change to `members` from `in_force` with no order given:
    /// staying members by their cost under the members in force (an excluded one after the
    /// rest, ties and unranked ones in their order), then new members by id.
    pub(super) fn placed_order(
        &self,
        policy: &Policy,
        in_force: &[NodeId],
        members: &[NodeId],
    ) -> Vec<NodeId> {
        let mut staying: Vec<(usize, NodeId)> =
            in_force.iter().copied().enumerate().filter(|(_, n)| members.contains(n)).collect();
        staying.sort_by_key(|&(i, n)| {
            let excluded = policy.excluded(n, self.now);
            let cost = self.cost(n, in_force);
            (excluded, cost.is_none(), cost, i)
        });
        let mut order: Vec<NodeId> = staying.into_iter().map(|(_, n)| n).collect();
        order.extend(members.iter().copied().filter(|n| !in_force.contains(n)));
        order
    }
}

/// Returns `first` followed by the remaining members sorted by cost, unranked ones last in
/// their existing order.
pub(super) fn reorder_with_first(first: NodeId, order: &[NodeId], costs: &[Option<u128>]) -> Vec<NodeId> {
    let mut rest: Vec<usize> = (0..order.len()).filter(|&i| order[i] != first).collect();
    rest.sort_by_key(|&i| (costs[i].is_none(), costs[i], i));
    core::iter::once(first).chain(rest.into_iter().map(|i| order[i])).collect()
}
