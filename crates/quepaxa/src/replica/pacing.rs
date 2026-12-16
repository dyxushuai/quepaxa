//! Adaptive request RTT, commit latency, and slot-pacing state for [`super::Replica`].

use crate::types::Timestamp;

/// Request RTT estimate used for retransmit backoff, slot pacing, and tuner window sizing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum RttEstimate {
    #[default]
    Cold,
    Seeded(u64),
    Observed(u64),
}

impl RttEstimate {
    #[inline]
    pub(super) fn get(self) -> Option<u64> {
        match self {
            Self::Cold => None,
            Self::Seeded(ns) | Self::Observed(ns) => Some(ns),
        }
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn is_seeded(self) -> bool {
        matches!(self, Self::Seeded(_))
    }

    #[inline]
    pub(super) fn can_seed(self) -> bool {
        matches!(self, Self::Cold | Self::Seeded(_))
    }
}

/// Adaptive timing and pacing state decoupled from consensus safety and leader placement.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) struct Pacing {
    request_rtt: RttEstimate,
    /// Smoothed propose-to-commit latency of own proposals that were not hedged, in
    /// nanoseconds.
    commit_latency: Option<u64>,
    /// When the leader last started a slot, used to pace non-full batches across `W` slots
    /// when online tuning is enabled so adjacent rungs do not convoy together (#175).
    last_slot_started: Option<Timestamp>,
    /// When `committed` last advanced, used to distinguish normal in-flight pipeline lag on
    /// distant WAN members from a stalled replica needing bulk catch-up.
    last_committed_at: Option<Timestamp>,
}

impl Pacing {
    #[inline]
    pub(super) fn request_rtt(&self) -> Option<u64> {
        self.request_rtt.get()
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn is_rtt_seeded(&self) -> bool {
        self.request_rtt.is_seeded()
    }

    #[inline]
    pub(super) fn can_seed_rtt(&self) -> bool {
        self.request_rtt.can_seed()
    }

    #[inline]
    pub(super) fn commit_latency(&self) -> Option<u64> {
        self.commit_latency
    }

    #[inline]
    pub(super) fn last_committed_at(&self) -> Option<Timestamp> {
        self.last_committed_at
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn last_slot_started(&self) -> Option<Timestamp> {
        self.last_slot_started
    }

    /// Seeds the cold request RTT estimate externally (before a real slot reply arrives).
    #[inline]
    pub(super) fn seed(&mut self, rtt_ns: u64) {
        if self.request_rtt.can_seed() {
            self.request_rtt = RttEstimate::Seeded(rtt_ns);
        }
    }

    /// Updates the smoothed first-step request RTT from a slot decision.
    pub(super) fn note_request_rtt(
        &mut self,
        sample: u64,
        resent: bool,
        retransmit_interval: u64,
        hedge_max: u64,
    ) {
        let sample = sample.min(hedge_max);
        self.request_rtt = match self.request_rtt {
            RttEstimate::Seeded(avg) | RttEstimate::Observed(avg) => {
                if sample >= avg {
                    RttEstimate::Observed(sample)
                } else if !resent {
                    RttEstimate::Observed(avg - avg / 8 + sample / 8)
                } else {
                    RttEstimate::Observed(avg)
                }
            }
            RttEstimate::Cold if !resent || sample.saturating_mul(2) > retransmit_interval => {
                RttEstimate::Observed(sample)
            }
            RttEstimate::Cold => RttEstimate::Cold,
        };
    }

    /// Computes how long to wait before resending a record request after `resent` earlier
    /// resends (`None`: first send).
    pub(super) fn resend_wait(&self, resent: Option<u32>, retransmit_interval: u64, hedge_max: u64) -> u64 {
        let floor = self
            .request_rtt
            .get()
            .map_or(retransmit_interval, |rtt| rtt.saturating_mul(2).max(retransmit_interval));
        let wait = resent.map_or(floor, |k| floor.saturating_mul(1 << (k.min(31) + 1)));
        wait.min(hedge_max.max(floor))
    }

    /// Updates the smoothed non-hedged commit latency.
    #[inline]
    pub(super) fn observe_commit_latency(&mut self, sample: u64) {
        self.commit_latency = Some(match self.commit_latency {
            None => sample,
            Some(avg) => avg - avg / 8 + sample / 8,
        });
    }

    /// Computes the adaptive hedge delay δ.
    #[inline]
    pub(super) fn hedge_delay(&self, hedge_min: u64, hedge_max: u64) -> u64 {
        self.commit_latency.map_or(hedge_max / 4, |l| l.saturating_mul(4)).clamp(hedge_min, hedge_max)
    }

    #[inline]
    pub(super) fn note_slot_started(&mut self, now: Timestamp) {
        self.last_slot_started = Some(now);
    }

    #[inline]
    pub(super) fn clear_slot_started(&mut self) {
        self.last_slot_started = None;
    }

    #[inline]
    pub(super) fn note_committed(&mut self, now: Timestamp) {
        self.last_committed_at = Some(now);
    }

    /// Staggers subsequent non-full leader batches by `request_rtt / cap` when `cap > 1`.
    pub(super) fn slot_pace_at(&self, now: Timestamp, cap: u64) -> Option<Timestamp> {
        if cap <= 1 {
            return None;
        }
        let pace = self.request_rtt.get()? / cap;
        if pace == 0 {
            return None;
        }
        let due = self.last_slot_started?.after(pace);
        (now < due).then_some(due)
    }
}

#[cfg(test)]
impl Pacing {
    pub(super) fn set_request_rtt_for_test(&mut self, ns: u64) {
        self.request_rtt = RttEstimate::Observed(ns);
    }

    pub(super) fn set_commit_latency_for_test(&mut self, ns: u64) {
        self.commit_latency = Some(ns);
    }

    pub(super) fn set_last_slot_started_for_test(&mut self, at: Timestamp) {
        self.last_slot_started = Some(at);
    }
}
