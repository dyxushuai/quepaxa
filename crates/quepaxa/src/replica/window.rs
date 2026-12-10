//! In-flight slot window policy: either fixed or driven by [`PipelineTuner`].

use alloc::boxed::Box;

use crate::pipeline_tuner::PipelineTuner;
use crate::types::Timestamp;

/// Active in-flight slot limit (`1..=cfg.max_in_flight_slots`), either fixed or online-tuned
/// while leading (#175, #251).
#[derive(Clone, Debug)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum WindowPolicy {
    Fixed { window: u32 },
    Tuned { window: u32, tuner: Box<PipelineTuner> },
}

impl WindowPolicy {
    pub(super) fn new(max_in_flight_slots: u32, max_batch_bytes: u32, tune: bool, now: Timestamp) -> Self {
        if tune {
            let tuner = Box::new(PipelineTuner::new(max_in_flight_slots, max_batch_bytes, now));
            Self::Tuned { window: tuner.current(), tuner }
        } else {
            Self::Fixed { window: max_in_flight_slots }
        }
    }

    #[inline]
    pub(super) fn active(&self) -> u32 {
        match *self {
            Self::Fixed { window } | Self::Tuned { window, .. } => window,
        }
    }

    #[inline]
    pub(super) fn is_tuned(&self) -> bool {
        matches!(self, Self::Tuned { .. })
    }

    pub(super) fn set_active(&mut self, slots: u32, now: Timestamp) {
        match self {
            Self::Fixed { window } => *window = slots,
            Self::Tuned { window, tuner } => {
                *window = slots;
                tuner.reset(slots, now);
            }
        }
    }

    pub(super) fn reset_on_lost_lead(&mut self, now: Timestamp) {
        if let Self::Tuned { window, tuner } = self {
            tuner.reset(1, now);
            *window = 1;
        }
    }

    #[cfg(any(test, quepaxa_model))]
    #[inline]
    pub(super) fn tuner(&self) -> Option<&PipelineTuner> {
        match self {
            Self::Fixed { .. } => None,
            Self::Tuned { tuner, .. } => Some(tuner),
        }
    }

    #[inline]
    pub(super) fn tuner_mut(&mut self) -> Option<&mut PipelineTuner> {
        match self {
            Self::Fixed { .. } => None,
            Self::Tuned { tuner, .. } => Some(tuner),
        }
    }

    #[inline]
    pub(super) fn apply_tuned(&mut self, w: u32) -> bool {
        if let Self::Tuned { window, .. } = self
            && w != *window
        {
            *window = w;
            return true;
        }
        false
    }
}
