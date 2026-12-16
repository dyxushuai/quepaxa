//! Ordered log watermarks (`floor <= emitted <= committed` and `floor <= held <= committed`)
//! and explicit snapshot compaction state (`SnapshotFloor`) for [`LogState`](super::LogState).

use bytes::Bytes;
use core::num::NonZeroU64;

use crate::types::Slot;

/// Explicit compaction state: `floor == 0` iff no compaction/snapshot has been adopted, and
/// `floor > 0` iff a validated `CoreState` covering `0..next` is retained.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum SnapshotFloor {
    Zero,
    Compacted { next: NonZeroU64, core_state: Bytes },
}

impl SnapshotFloor {
    #[inline]
    pub(super) fn next(&self) -> u64 {
        match self {
            Self::Zero => 0,
            Self::Compacted { next, .. } => next.get(),
        }
    }

    #[inline]
    pub(super) fn compacted_record(&self) -> Option<(Slot, &Bytes)> {
        match self {
            Self::Zero => None,
            Self::Compacted { next, core_state } => Some((Slot(next.get() - 1), core_state)),
        }
    }
}

/// Ordered log progress watermarks:
/// - `floor <= emitted <= committed`
/// - `floor <= held <= committed`
/// - `emitted <= held` whenever no corrupt-content slot was skipped during emission.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) struct Watermarks {
    pub(super) floor: SnapshotFloor,
    pub(super) emitted: u64,
    pub(super) held: u64,
    pub(super) committed: u64,
}

impl Watermarks {
    pub(super) fn at_floor(floor: SnapshotFloor) -> Self {
        let next = floor.next();
        Self { floor, emitted: next, held: next, committed: next }
    }

    #[inline]
    pub(super) fn floor(&self) -> u64 {
        self.floor.next()
    }

    #[inline]
    pub(super) fn assert_invariants(&self) {
        let floor = self.floor();
        debug_assert!(floor <= self.emitted, "floor {floor} > emitted {}", self.emitted);
        debug_assert!(
            self.emitted <= self.committed,
            "emitted {} > committed {}",
            self.emitted,
            self.committed
        );
        debug_assert!(floor <= self.held, "floor {floor} > held {}", self.held);
        debug_assert!(self.held <= self.committed, "held {} > committed {}", self.held, self.committed);
    }

    #[inline]
    pub(super) fn advance_committed(&mut self) {
        self.committed += 1;
        self.assert_invariants();
    }

    #[inline]
    pub(super) fn advance_held(&mut self) {
        debug_assert!(self.held < self.committed, "held {} >= committed {}", self.held, self.committed);
        self.held += 1;
        self.assert_invariants();
    }

    #[inline]
    pub(super) fn set_held_to_committed(&mut self) {
        self.held = self.committed;
        self.assert_invariants();
    }

    #[inline]
    pub(super) fn advance_emitted(&mut self) {
        debug_assert!(
            self.emitted < self.committed,
            "emitted {} >= committed {}",
            self.emitted,
            self.committed
        );
        self.emitted += 1;
        self.assert_invariants();
    }

    pub(super) fn compact(&mut self, next: NonZeroU64, core_state: Bytes) {
        let n = next.get();
        debug_assert!(n > self.floor() && n <= self.emitted, "compact next {n} out of range");
        self.floor = SnapshotFloor::Compacted { next, core_state };
        self.held = self.held.max(n);
        self.assert_invariants();
    }

    pub(super) fn install_snapshot(&mut self, next: NonZeroU64, core_state: Bytes) {
        let n = next.get();
        debug_assert!(n > self.emitted, "install_snapshot next {n} <= emitted {}", self.emitted);
        self.floor = SnapshotFloor::Compacted { next, core_state };
        self.emitted = n;
        self.held = n;
        self.committed = n;
        self.assert_invariants();
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// Inductive proof of watermark ordering across all operations (`floor <= emitted <= committed`
    /// and `floor <= held <= committed`) over ANY valid pre-state.
    #[kani::proof]
    fn prove_watermarks_ordering() {
        let floor_n: u64 = kani::any();
        let emitted: u64 = kani::any();
        let held: u64 = kani::any();
        let committed: u64 = kani::any();
        kani::assume(floor_n <= emitted && emitted <= committed);
        kani::assume(floor_n <= held && held <= committed);
        kani::assume(committed < u64::MAX);

        let floor = match NonZeroU64::new(floor_n) {
            Some(next) => SnapshotFloor::Compacted { next, core_state: Bytes::from_static(b"") },
            None => SnapshotFloor::Zero,
        };
        let mut w = Watermarks { floor, emitted, held, committed };

        let op: u8 = kani::any();
        match op % 6 {
            0 => w.advance_committed(),
            1 if w.held < w.committed => w.advance_held(),
            2 => w.set_held_to_committed(),
            3 if w.emitted < w.committed => w.advance_emitted(),
            4 if w.emitted > w.floor() => {
                let target: u64 = kani::any();
                kani::assume(target > w.floor() && target <= w.emitted);
                w.compact(NonZeroU64::new(target).unwrap(), Bytes::from_static(b""));
            }
            5 => {
                let target: u64 = kani::any();
                kani::assume(target > w.emitted && target < u64::MAX);
                w.install_snapshot(NonZeroU64::new(target).unwrap(), Bytes::from_static(b""));
            }
            _ => {}
        }
        assert!(w.floor() <= w.emitted && w.emitted <= w.committed);
        assert!(w.floor() <= w.held && w.held <= w.committed);
    }
}
