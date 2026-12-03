//! This replica's disk as its watch sees it: writing, stuck, or stuck with every other disk.
//!
//! One state, changed only by its events: a write issued (`issued`), writes completed
//! (`completed`), and another replica's decision (`decided_elsewhere`). Its phase (`health`)
//! is read at a moment against the hedge delay δ, which moves with the commit latency, not
//! with the disk: time passing (a timer firing) moves the phase on without an event. The
//! step-aside latch (`StepAside`) is a role decision on top of it (`Replica::check_aside`).
//!
//! Proved on a port in `verification/verus/disk_health.rs`.

use alloc::collections::VecDeque;

use crate::types::Timestamp;

/// Where the disk stands at a moment (`Disk::health`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Health {
    /// No write in flight.
    Idle,
    /// Writes in flight, and the disk is not stuck: completing them, perhaps slowly, or not
    /// for long yet. The code draws no line between a healthy disk and a slow one.
    Writing,
    /// Since `since`, no write has completed for δ (at least four usual write times) while
    /// one was in flight, and another replica has decided a slot since the oldest was due:
    /// other disks work.
    Stuck { since: Timestamp },
    /// Stuck, and nobody has decided a slot since the oldest write was due (four usual write
    /// times after it was issued): every disk seems stuck, one shared disk. A decision made
    /// durable just before every disk stopped may still arrive after the write was issued.
    SharedStall { since: Timestamp },
}

/// Calibration state of smoothed persist latency.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
enum UsualLatency {
    #[default]
    Uncalibrated,
    Smoothed {
        ns: u64,
    },
}

#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(super) struct Disk {
    /// Writes issued and not yet durable: id and when.
    writes: VecDeque<(u64, Timestamp)>,
    /// Calibration state for time from issuing a write to its being durable.
    usual: UsualLatency,
    /// When the disk last completed a write.
    wrote: Option<Timestamp>,
    /// When another replica last told this one of a slot it decided.
    decided_elsewhere: Option<Timestamp>,
    /// When the disk last caught up from a shared stall.
    resumed: Option<Timestamp>,
}

impl Disk {
    pub(super) fn issued(&mut self, id: u64, now: Timestamp) {
        self.writes.push_back((id, now));
    }

    /// Writes up to `id` are durable. Caught up from a shared stall, it records when
    /// (`resumed`), which the hedge delay of entries held meanwhile counts from.
    pub(super) fn completed(&mut self, id: u64, now: Timestamp, d: u64) {
        let health = self.health(now, d);
        let shared_stall = matches!(health, Health::SharedStall { .. });
        let stuck_alone = matches!(health, Health::Stuck { .. });
        if shared_stall {
            self.resumed = Some(now);
        }
        self.wrote = Some(now);
        while let Some(&(p, at)) = self.writes.front()
            && p <= id
        {
            self.writes.pop_front();
            let sample = now.0.saturating_sub(at.0);
            // A write completing while this disk alone is stuck (or that waited at least δ while
            // another replica decided a slot since it was issued, outside a shared stall) reflects
            // local disk degradation, not usual persist latency: folding it into `usual` stretches
            // `4 * usual` past `alone_at` / `Health::Stuck` and disables stepping aside.
            let slow_alone = stuck_alone
                || (!shared_stall && sample >= d && self.decided_elsewhere.is_some_and(|dec| dec > at));
            match self.usual {
                UsualLatency::Uncalibrated => self.usual = UsualLatency::Smoothed { ns: sample },
                UsualLatency::Smoothed { ns: avg } if !slow_alone => {
                    self.usual = UsualLatency::Smoothed { ns: avg - avg / 8 + sample / 8 };
                }
                UsualLatency::Smoothed { .. } => {}
            }
        }
    }

    /// Another replica decided a slot this one did not have: a majority made a value durable
    /// without it.
    pub(super) fn decided_elsewhere(&mut self, now: Timestamp) {
        self.decided_elsewhere = Some(now);
    }

    /// The phase at `now` for hedge delay `d`. Stuck counts from the last completed write,
    /// not from when the oldest was issued: with group commit a write on a slow disk waits
    /// for the flush in progress and then its own, so it can wait δ while the disk keeps
    /// completing writes.
    pub(super) fn health(&self, now: Timestamp, d: u64) -> Health {
        let Some(&(_, oldest)) = self.writes.front() else { return Health::Idle };
        let UsualLatency::Smoothed { ns: usual } = self.usual else { return Health::Writing };
        let usual4 = usual.saturating_mul(4);
        let since = self.wrote.map_or(oldest, |w| oldest.max(w)).after(d.max(usual4));
        if since > now {
            Health::Writing
        } else if self.decided_elsewhere.is_none_or(|dec| dec <= oldest.after(usual4)) {
            Health::SharedStall { since }
        } else {
            Health::Stuck { since }
        }
    }

    pub(super) fn resumed(&self) -> Timestamp {
        self.resumed.unwrap_or(Timestamp(0))
    }

    /// When the oldest write in flight will have waited `wait` (at least four usual write
    /// times), if another replica has decided a slot since it was issued: this replica's
    /// slots stall while others' progress.
    pub(super) fn alone_at(&self, wait: u64) -> Option<Timestamp> {
        let UsualLatency::Smoothed { ns: usual } = self.usual else { return None };
        let &(_, oldest) = self.writes.front()?;
        let dec = self.decided_elsewhere?;
        (dec > oldest).then(|| oldest.after(wait.max(usual.saturating_mul(4))))
    }

    #[cfg(test)]
    pub(super) fn assume_usual(&mut self, ns: u64) {
        self.usual = UsualLatency::Smoothed { ns };
    }

    #[cfg(test)]
    pub(super) fn usual(&self) -> Option<u64> {
        match self.usual {
            UsualLatency::Uncalibrated => None,
            UsualLatency::Smoothed { ns } => Some(ns),
        }
    }

    #[cfg(test)]
    pub(super) fn in_flight(&self) -> impl ExactSizeIterator<Item = u64> + DoubleEndedIterator + '_ {
        self.writes.iter().map(|(id, _)| *id)
    }

    #[cfg(test)]
    pub(super) fn last_decided_elsewhere(&self) -> Timestamp {
        self.decided_elsewhere.unwrap_or(Timestamp(0))
    }
}
