//! Fixed-memory sample windows and follower commit-lag tracking for [`super::PipelineTuner`].

use alloc::vec::Vec;

use crate::types::{NodeId, Slot, Timestamp};

const DECIDED_RING: usize = 64;
const PEER_SAMPLES: usize = 16;
const PEER_PRUNE_NS: u64 = 60_000_000_000;

/// Fixed-size stride-2 decimated sample window for deterministic `O(1)` p90 estimation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(super) struct TailWindow<const N: usize> {
    samples: [u64; N],
    len: usize,
    stride: u32,
    seen: u32,
}

impl<const N: usize> TailWindow<N> {
    pub(super) const fn new() -> Self {
        Self { samples: [0; N], len: 0, stride: 1, seen: 0 }
    }

    pub(super) fn reset(&mut self) {
        self.len = 0;
        self.stride = 1;
        self.seen = 0;
    }

    pub(super) fn push(&mut self, ns: u64) {
        self.seen = self.seen.saturating_add(1);
        if !self.seen.is_multiple_of(self.stride) {
            return;
        }
        if self.len == N {
            for i in 0..(N / 2) {
                self.samples[i] = self.samples[i * 2];
            }
            self.len = N / 2;
            self.stride = self.stride.saturating_mul(2);
        }
        self.samples[self.len] = ns;
        self.len += 1;
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn p90(&mut self) -> u64 {
        if self.len == 0 {
            return 0;
        }
        let slice = &mut self.samples[..self.len];
        slice.sort_unstable();
        slice[((self.len - 1) * 9) / 10]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
struct PeerLag {
    last_heard: Timestamp,
    last_committed: u64,
    /// Advance-triggered `now - decided_at[commit_index - 1]` samples (invariant to `W`).
    lag: TailWindow<PEER_SAMPLES>,
    /// Stall lower bound (`now - decided_at[commit_index]`) while `commit_index` is stuck.
    max_stall_ns: u64,
    high_streak: u8,
}

impl PeerLag {
    const fn new(now: Timestamp, committed: u64) -> Self {
        Self {
            last_heard: now,
            last_committed: committed,
            lag: TailWindow::new(),
            max_stall_ns: 0,
            high_streak: 0,
        }
    }
}

/// Envelope `commit_index` observation from a live peer.
pub(super) struct PeerReport {
    pub(super) peer: NodeId,
    pub(super) committed: u64,
    pub(super) local_committed: u64,
    pub(super) now: Timestamp,
    pub(super) silence_limit_ns: u64,
}

/// Tracks live follower commit lag from envelope `commit_index` headers against a bounded
/// ring of `(slot, decided_at)` timestamps.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(super) struct PeerTracker {
    decided_ring: [(u64, Timestamp); DECIDED_RING],
    decided_valid: u64,
    first_recorded: Option<u64>,
    /// Sorted by `NodeId` for deterministic `Hash` and fast bounded Kani verification.
    peers: Vec<(NodeId, PeerLag)>,
}

impl PeerTracker {
    pub(super) fn new() -> Self {
        Self {
            decided_ring: [(0, Timestamp(0)); DECIDED_RING],
            decided_valid: 0,
            first_recorded: None,
            peers: Vec::new(),
        }
    }

    pub(super) fn clear_peers(&mut self) {
        self.peers.clear();
    }

    pub(super) fn note_decided(&mut self, slot: Slot, now: Timestamp) {
        let idx = (slot.0 as usize) & (DECIDED_RING - 1);
        self.decided_ring[idx] = (slot.0, now);
        self.decided_valid = self.decided_valid.saturating_add(1).min(DECIDED_RING as u64);
        if self.first_recorded.is_none() {
            self.first_recorded = Some(slot.0);
        }
    }

    fn peer_index(&self, peer: NodeId) -> Option<usize> {
        self.peers.iter().position(|(id, _)| *id == peer)
    }

    fn insert_peer(&mut self, peer: NodeId, lag: PeerLag) -> usize {
        self.peers.push((peer, lag));
        let mut idx = self.peers.len() - 1;
        while idx > 0 && self.peers[idx - 1].0 > peer {
            self.peers.swap(idx - 1, idx);
            idx -= 1;
        }
        idx
    }

    /// Feeds one live peer's advertised `commit_index`. When `peer` has been continuously
    /// active, `!draining`, and `abort_limit` is `Some(limit)`, updates and returns the peer's
    /// consecutive sample streak above `limit`.
    pub(super) fn observe(
        &mut self,
        report: PeerReport,
        draining: bool,
        abort_limit: Option<u64>,
    ) -> Option<u8> {
        let PeerReport { peer, committed: peer_committed, local_committed, now, silence_limit_ns } = report;
        let Some(first) = self.first_recorded else {
            match self.peer_index(peer) {
                Some(idx) => {
                    let p = &mut self.peers[idx].1;
                    p.last_heard = now;
                    p.last_committed = p.last_committed.max(peer_committed);
                }
                None => {
                    self.insert_peer(peer, PeerLag::new(now, peer_committed));
                }
            }
            return None;
        };
        let (idx, continuous, advanced) = match self.peer_index(peer) {
            Some(idx) => {
                let p = &mut self.peers[idx].1;
                let gap = now.0.saturating_sub(p.last_heard.0);
                if gap > silence_limit_ns {
                    p.last_heard = now;
                    p.last_committed = peer_committed;
                    p.max_stall_ns = 0;
                    p.high_streak = 0;
                    (idx, false, false)
                } else if peer_committed < p.last_committed {
                    // Out-of-order envelope (e.g. reordered UDP or bulk stream): ignore
                    // rather than feeding an already-passed commit index into stall detection.
                    return None;
                } else {
                    p.last_heard = now;
                    if peer_committed > p.last_committed {
                        p.last_committed = peer_committed;
                        (idx, true, true)
                    } else {
                        (idx, true, false)
                    }
                }
            }
            None => {
                let idx = self.insert_peer(peer, PeerLag::new(now, peer_committed));
                (idx, false, false)
            }
        };
        if !continuous || draining {
            return None;
        }
        let lag_ns = if advanced {
            let slot = peer_committed.saturating_sub(1);
            let sample = self.lookup_slot_age(slot, local_committed, first, now)?;
            let p = &mut self.peers[idx].1;
            p.lag.push(sample);
            p.max_stall_ns = 0;
            sample
        } else if peer_committed < local_committed {
            let stall = self.lookup_slot_age(peer_committed, local_committed, first, now)?;
            let p = &mut self.peers[idx].1;
            p.max_stall_ns = p.max_stall_ns.max(stall);
            stall
        } else {
            return None;
        };

        let limit = abort_limit?;
        let p = &mut self.peers[idx].1;
        if lag_ns > limit {
            p.high_streak = p.high_streak.saturating_add(1);
        } else {
            p.high_streak = 0;
        }
        Some(p.high_streak)
    }

    pub(super) fn max_lag_ns(&mut self) -> u64 {
        let mut worst = 0u64;
        for (_, p) in &mut self.peers {
            if !p.lag.is_empty() || p.max_stall_ns > 0 {
                worst = worst.max(p.lag.p90().max(p.max_stall_ns));
            }
        }
        worst
    }

    pub(super) fn prune(&mut self, now: Timestamp) {
        self.peers.retain(|(_, p)| now.0.saturating_sub(p.last_heard.0) <= PEER_PRUNE_NS);
    }

    pub(super) fn reset_window(&mut self) {
        for (_, p) in &mut self.peers {
            p.lag.reset();
            p.max_stall_ns = 0;
            p.high_streak = 0;
        }
    }

    #[cfg(kani)]
    pub(super) fn peer_state(&self, peer: NodeId) -> Option<(u64, u64, u8)> {
        self.peer_index(peer).map(|idx| {
            let p = &self.peers[idx].1;
            (p.last_committed, p.max_stall_ns, p.high_streak)
        })
    }

    fn lookup_slot_age(
        &self,
        target_slot: u64,
        local_committed: u64,
        first_recorded: u64,
        now: Timestamp,
    ) -> Option<u64> {
        if target_slot >= local_committed {
            return Some(0);
        }
        if target_slot < first_recorded {
            return None;
        }
        let behind = local_committed - target_slot;
        if behind <= DECIDED_RING as u64 {
            let (slot, ts) = self.decided_ring[(target_slot as usize) & (DECIDED_RING - 1)];
            if slot == target_slot {
                return Some(now.0.saturating_sub(ts.0));
            }
        }
        if self.decided_valid == DECIDED_RING as u64 {
            let oldest_slot = local_committed.saturating_sub(DECIDED_RING as u64);
            let (slot, ts) = self.decided_ring[(oldest_slot as usize) & (DECIDED_RING - 1)];
            if slot == oldest_slot {
                return Some(now.0.saturating_sub(ts.0));
            }
        }
        None
    }
}

pub(super) fn smooth_u64(prev: u64, sample: u64) -> u64 {
    if prev == 0 { sample } else { prev - prev / 4 + sample / 4 }
}

pub(super) fn smooth_u128(prev: u128, sample: u128) -> u128 {
    if prev == 0 { sample } else { prev - prev / 4 + sample / 4 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_tracker_observe_prune_and_reset_boundaries() {
        let mut pt = PeerTracker::new();
        let peer = NodeId(2);
        let silence = 100;
        let limit = 50;

        pt.note_decided(Slot(0), Timestamp(10));
        pt.note_decided(Slot(1), Timestamp(20));

        // Initial observation registers peer continuously from `t = 100`.
        assert_eq!(
            pt.observe(
                PeerReport {
                    peer,
                    committed: 1,
                    local_committed: 2,
                    now: Timestamp(100),
                    silence_limit_ns: silence
                },
                false,
                Some(limit)
            ),
            None
        );

        // `gap == silence` stays continuous; `peer_committed == 1 < local_committed (2)` hits stall age:
        // age of slot 1 at t = 200 is `200 - 20 = 180 > limit (50)`, so streak becomes 1.
        assert_eq!(
            pt.observe(
                PeerReport {
                    peer,
                    committed: 1,
                    local_committed: 2,
                    now: Timestamp(200),
                    silence_limit_ns: silence
                },
                false,
                Some(limit)
            ),
            Some(1)
        );
        assert_eq!(pt.max_lag_ns(), 180);

        // `gap == silence + 1` resets continuous streak and returns None.
        assert_eq!(
            pt.observe(
                PeerReport {
                    peer,
                    committed: 1,
                    local_committed: 2,
                    now: Timestamp(301),
                    silence_limit_ns: silence
                },
                false,
                Some(limit)
            ),
            None
        );
        assert_eq!(pt.max_lag_ns(), 0);

        // Next in-order advancement (`committed: 2 > 1`) measures slot 1 (`330 - 20 = 310`).
        pt.observe(
            PeerReport {
                peer,
                committed: 2,
                local_committed: 2,
                now: Timestamp(330),
                silence_limit_ns: silence,
            },
            false,
            Some(limit),
        );
        assert_eq!(pt.max_lag_ns(), 310);

        // Exact `lag == limit` resets `high_streak` to 0 (`> limit` vs `>= limit`).
        pt.note_decided(Slot(2), Timestamp(340));
        assert_eq!(
            pt.observe(
                PeerReport {
                    peer,
                    committed: 3,
                    local_committed: 3,
                    now: Timestamp(390),
                    silence_limit_ns: silence
                },
                false,
                Some(limit)
            ),
            Some(0)
        );
        // `lag == limit + 1` increments streak to 1.
        pt.note_decided(Slot(3), Timestamp(400));
        assert_eq!(
            pt.observe(
                PeerReport {
                    peer,
                    committed: 4,
                    local_committed: 4,
                    now: Timestamp(451),
                    silence_limit_ns: silence
                },
                false,
                Some(limit)
            ),
            Some(1)
        );

        // Out-of-order lower `committed = 1 < last_committed (4)` must be ignored (`None`), leaving streak untouched.
        assert_eq!(
            pt.observe(
                PeerReport {
                    peer,
                    committed: 1,
                    local_committed: 4,
                    now: Timestamp(460),
                    silence_limit_ns: silence
                },
                false,
                Some(limit)
            ),
            None
        );

        // `reset_window()` clears lag, max_stall_ns, and high_streak.
        pt.reset_window();
        assert_eq!(pt.max_lag_ns(), 0);

        // `prune(now)` keeps peer at exact `PEER_PRUNE_NS` boundary and drops at `PEER_PRUNE_NS + 1`.
        let mut pt2 = PeerTracker::new();
        pt2.observe(
            PeerReport {
                peer: NodeId(7),
                committed: 0,
                local_committed: 0,
                now: Timestamp(100),
                silence_limit_ns: silence,
            },
            false,
            None,
        );
        pt2.note_decided(Slot(0), Timestamp(0));
        pt2.observe(
            PeerReport {
                peer: NodeId(7),
                committed: 1,
                local_committed: 1,
                now: Timestamp(100),
                silence_limit_ns: silence,
            },
            false,
            None,
        );
        assert_eq!(pt2.max_lag_ns(), 100);
        pt2.prune(Timestamp(100 + PEER_PRUNE_NS));
        assert_eq!(pt2.max_lag_ns(), 100);
        pt2.prune(Timestamp(100 + PEER_PRUNE_NS + 1));
        assert_eq!(pt2.max_lag_ns(), 0);
    }

    #[test]
    fn peer_tracker_keeps_peers_sorted_and_updates_matching_peer() {
        let mut pt = PeerTracker::new();
        pt.note_decided(Slot(0), Timestamp(10));
        for id in [NodeId(2), NodeId(4), NodeId(1), NodeId(3)] {
            pt.observe(
                PeerReport {
                    peer: id,
                    committed: 0,
                    local_committed: 1,
                    now: Timestamp(20),
                    silence_limit_ns: 1_000,
                },
                false,
                None,
            );
        }
        let keys: Vec<NodeId> = pt.peers.iter().map(|(id, _)| *id).collect();
        assert_eq!(keys.as_slice(), &[NodeId(1), NodeId(2), NodeId(3), NodeId(4)]);
        assert_eq!(
            pt.observe(
                PeerReport {
                    peer: NodeId(2),
                    committed: 1,
                    local_committed: 1,
                    now: Timestamp(50),
                    silence_limit_ns: 1_000
                },
                false,
                Some(20)
            ),
            Some(1)
        );
        assert_eq!(pt.peers[1].1.last_committed, 1);
    }
}
