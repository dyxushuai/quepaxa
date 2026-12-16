//! Leader top-priority slot reservation (`FR1`–`FR4` timing-free safety state).
//!
//! A leader proposes at the top priority in its slots only past every reservation a previous
//! incarnation made durable, and a top-priority request leaves for another recorder only
//! once a reservation covering its slot is durable: a restart never proposes a second
//! top-priority value in a slot (the paper's fast path, §4.2.5, uses the top priority once).

use crate::types::Slot;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum ReservationState {
    Unreserved,
    Pending { through: u64 },
    Durable { through: u64, durable: u64 },
}

/// The slots this incarnation may propose at the leader priority in.
///
/// A leader proposes at the top priority in its slots only past every reservation a previous
/// incarnation made durable, and a top-priority request leaves for another recorder only
/// once a reservation covering its slot is durable: a restart never proposes a second
/// top-priority value in a slot (the paper's fast path, §4.2.5, uses the top priority once).
#[derive(Clone, Debug)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) struct Reservation {
    /// First slot this incarnation may lead at the top priority.
    floor: u64,
    state: ReservationState,
}

impl Reservation {
    /// The largest reservation in the recovered records, if any. `None` for one through
    /// `u64::MAX`: no slot lies past it, and the replica never writes it (it reserves
    /// `slot + 4 · window` with `slot` at most `MAX_SLOT`), so its record is corrupt.
    pub(super) fn recovered(through: Option<u64>) -> Option<Self> {
        let floor = through.map_or(Some(0), |r| r.checked_add(1))?;
        Some(Self { floor, state: ReservationState::Unreserved })
    }

    /// Whether `slot` is past every reservation recovered.
    pub(super) fn may_lead(&self, slot: Slot) -> bool {
        slot.0 >= self.floor
    }

    /// Leading `slot` at the top priority: past the latest reservation, a new one through
    /// `slot + span`, to write before any request for it leaves.
    pub(super) fn extend(&mut self, slot: Slot, span: u64) -> Option<u64> {
        let new_through = slot.0 + span;
        match &mut self.state {
            ReservationState::Unreserved => {
                self.state = ReservationState::Pending { through: new_through };
                Some(new_through)
            }
            ReservationState::Pending { through } | ReservationState::Durable { through, .. } => {
                if slot.0 <= *through {
                    return None;
                }
                *through = new_through;
                Some(new_through)
            }
        }
    }

    /// The reservation through `through` is durable.
    pub(super) fn made_durable(&mut self, durable: u64) {
        self.state = match self.state {
            ReservationState::Unreserved => ReservationState::Durable { through: durable, durable },
            ReservationState::Pending { through } => {
                ReservationState::Durable { through: through.max(durable), durable }
            }
            ReservationState::Durable { through, durable: prev } => {
                let d = prev.max(durable);
                ReservationState::Durable { through: through.max(d), durable: d }
            }
        };
    }

    /// Whether a durable reservation covers `slot`.
    pub(super) fn covers(&self, slot: Slot) -> bool {
        matches!(self.state, ReservationState::Durable { durable, .. } if slot.0 <= durable)
    }

    /// What a checkpoint must keep: the latest reservation made, by this incarnation or
    /// recovered.
    pub(super) fn checkpoint(&self) -> Option<u64> {
        match self.state {
            ReservationState::Unreserved => self.floor.checked_sub(1),
            ReservationState::Pending { through } | ReservationState::Durable { through, .. } => {
                Some(through)
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn prove_reservation_monotonicity_and_no_reuse() {
        let recovered: Option<u64> = kani::any();
        let Some(mut r) = Reservation::recovered(recovered) else {
            assert_eq!(recovered, Some(u64::MAX));
            return;
        };
        if let Some(prev) = recovered {
            assert!(!r.may_lead(Slot(prev)), "never reuse recovered slot");
            assert_eq!(r.checkpoint(), Some(prev));
        }

        let span: u64 = kani::any();
        kani::assume(span <= 1024);
        let mut prev_ckpt = r.checkpoint();
        let mut prev_dur: Option<u64> = None;

        for _ in 0..3 {
            let slot: u64 = kani::any();
            kani::assume(slot >= r.floor && slot <= u64::MAX - span);
            if let Some(new_through) = r.extend(Slot(slot), span) {
                assert!(new_through >= slot);
                if let Some(p) = prev_ckpt {
                    assert!(new_through > p, "reservation extension strictly advances checkpoint");
                }
            }
            if kani::any() {
                let d: u64 = kani::any();
                r.made_durable(d);
                prev_dur = Some(prev_dur.map_or(d, |p| p.max(d)));
            }
            if let Some(d) = prev_dur {
                assert!(r.covers(Slot(d)), "made_durable never lowers coverage");
            }
            let ckpt = r.checkpoint();
            if let Some(p) = prev_ckpt {
                assert!(ckpt.is_some_and(|c| c >= p), "checkpoint is monotonic");
            }
            prev_ckpt = ckpt;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Reservation;
    use crate::types::Slot;

    #[test]
    fn a_fresh_replica_may_lead_every_slot() {
        let r = Reservation::recovered(None).unwrap();
        assert!(r.may_lead(Slot(0)));
        assert_eq!(r.checkpoint(), None);
        assert!(!r.covers(Slot(0)));
    }

    #[test]
    fn a_restart_leads_only_past_what_it_reserved_before() {
        let r = Reservation::recovered(Some(40)).unwrap();
        assert!(!r.may_lead(Slot(40)));
        assert!(r.may_lead(Slot(41)));
        assert_eq!(r.checkpoint(), Some(40), "a checkpoint keeps the recovered reservation");
    }

    #[test]
    fn a_reservation_through_the_last_slot_is_not_recovered() {
        assert!(Reservation::recovered(Some(u64::MAX)).is_none());
        let r = Reservation::recovered(Some(u64::MAX - 1)).unwrap();
        assert!(!r.may_lead(Slot(u64::MAX - 1)) && r.may_lead(Slot(u64::MAX)));
    }

    #[test]
    fn leading_past_the_reservation_extends_it() {
        let mut r = Reservation::recovered(Some(40)).unwrap();
        assert_eq!(r.extend(Slot(41), 16), Some(57));
        assert_eq!(r.extend(Slot(57), 16), None, "still covered");
        assert_eq!(r.extend(Slot(58), 16), Some(74));
        assert_eq!(r.checkpoint(), Some(74));
    }

    #[test]
    fn a_durable_reservation_covers_its_slots() {
        let mut r = Reservation::recovered(None).unwrap();
        r.extend(Slot(0), 16);
        r.extend(Slot(17), 16);
        assert!(!r.covers(Slot(0)));
        r.made_durable(33);
        r.made_durable(16);
        assert!(r.covers(Slot(33)) && !r.covers(Slot(34)), "an older durable write never lowers it");
    }
}
