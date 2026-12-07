//! Node-level shared physical RTT cache and shard `in_flight_slots` window coordinator (`FR-M14`).

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use quepaxa::{NodeId, Timestamp};

use crate::types::GroupId;

/// Cached physical node-to-peer RTT samples shared across all groups on a shard.
#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "model", derive(Hash))]
pub struct RttCache {
    samples: BTreeMap<NodeId, (u64, Timestamp)>,
}

impl RttCache {
    /// Creates an empty cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a physical RTT observation for `peer` at `now`, ignoring stale timestamps.
    pub fn note(&mut self, now: Timestamp, peer: NodeId, rtt_ns: u64) {
        if self.samples.get(&peer).is_some_and(|(_, prev_at)| *prev_at > now) {
            return;
        }
        self.samples.insert(peer, (rtt_ns, now));
    }

    /// Iterates over cached `(peer, observed_at, rtt_ns)` entries.
    pub fn iter(&self) -> impl Iterator<Item = (NodeId, Timestamp, u64)> + '_ {
        self.samples.iter().map(|(&peer, &(rtt_ns, at))| (peer, at, rtt_ns))
    }

    /// Number of cached peers.
    #[must_use]
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    /// Whether the cache is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }
}

/// Pure proportional allocator for shard-wide `in_flight_slots` window budgets.
#[derive(Clone, Copy, Debug, Default)]
pub struct WindowCoordinator;

impl WindowCoordinator {
    /// Computes per-group `in_flight_slots` allocations `(GroupId, window)` for active groups.
    ///
    /// Returns `(allocations, saturated)`. Each group receives at least `1` slot and at most its
    /// `max_slots`. When `total_budget == 0` or `active.len() as u32 >= total_budget`, every active
    /// group receives `1` and `saturated` is `true`. Otherwise `sum(allocations) <= total_budget`.
    #[must_use]
    pub fn allocate(active: &[(GroupId, u64, u32)], total_budget: u32) -> (Vec<(GroupId, u32)>, bool) {
        if active.is_empty() {
            return (Vec::new(), false);
        }
        if total_budget == 0 || (active.len() as u32) >= total_budget {
            let allocs = active.iter().map(|&(id, _, _)| (id, 1)).collect();
            return (allocs, true);
        }
        let mut allocs: Vec<(GroupId, u32)> = active.iter().map(|&(id, _, _)| (id, 1)).collect();
        let mut remaining = total_budget - active.len() as u32;
        let total_weight: u128 = active.iter().map(|&(_, w, _)| u128::from(w.max(1))).sum();

        if total_weight > 0 && remaining > 0 {
            let initial_rem = remaining;
            for (i, &(_, weight, max_w)) in active.iter().enumerate() {
                let cap = max_w.saturating_sub(1);
                let share = ((u128::from(initial_rem) * u128::from(weight.max(1))) / total_weight) as u32;
                let extra = share.min(cap).min(remaining);
                allocs[i].1 += extra;
                remaining -= extra;
            }
        }

        // Distribute leftover slots one by one to groups with highest backlog still below max_w.
        if remaining > 0 {
            let mut order: Vec<usize> = (0..active.len()).collect();
            order.sort_by(|&a, &b| active[b].1.cmp(&active[a].1).then_with(|| a.cmp(&b)));
            while remaining > 0 {
                let mut progressed = false;
                for &idx in &order {
                    if remaining == 0 {
                        break;
                    }
                    let max_w = active[idx].2.max(1);
                    if allocs[idx].1 < max_w {
                        allocs[idx].1 += 1;
                        remaining -= 1;
                        progressed = true;
                    }
                }
                if !progressed {
                    break;
                }
            }
        }
        (allocs, false)
    }
}
