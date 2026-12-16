//! Zero-cost model-checking probe helpers (`--cfg quepaxa_model`).
//!
//! Outside `quepaxa_model`, every type here is zero-sized and every hook compiles to a
//! no-op, keeping protocol call sites free of inline `#[cfg(quepaxa_model)]` blocks.

use alloc::collections::BTreeSet;

use crate::proposal::Proposal;
use crate::types::{ProposalId, Slot};

#[cfg(quepaxa_model)]
use alloc::collections::BTreeMap;
#[cfg(quepaxa_model)]
use alloc::vec::Vec;

/// Suspected entry combinations tracked under `--cfg quepaxa_model` (D1–D4).
#[derive(Clone, Default)]
pub(crate) struct EntryProbes {
    #[cfg(quepaxa_model)]
    d1: u64,
    #[cfg(quepaxa_model)]
    d1_seen: BTreeSet<ProposalId>,
    #[cfg(quepaxa_model)]
    d2_own: u64,
    #[cfg(quepaxa_model)]
    d2_foreign: u64,
    #[cfg(quepaxa_model)]
    d2_restarts: u64,
    #[cfg(quepaxa_model)]
    d3: u64,
    #[cfg(quepaxa_model)]
    d4: u64,
}

impl EntryProbes {
    #[inline(always)]
    pub(crate) fn record_d1(&mut self, current: impl FnOnce() -> BTreeSet<ProposalId>) {
        #[cfg(quepaxa_model)]
        {
            let now = current();
            self.d1 += now.difference(&self.d1_seen).count() as u64;
            self.d1_seen = now;
        }
        #[cfg(not(quepaxa_model))]
        let _ = current;
    }

    #[inline(always)]
    pub(crate) fn record_d2_lost_slot(
        &mut self,
        is_foreign: impl FnOnce() -> bool,
        handed: bool,
        is_own_dup: impl FnOnce() -> bool,
    ) {
        #[cfg(quepaxa_model)]
        {
            if is_foreign() {
                self.d2_foreign += u64::from(handed);
            } else if is_own_dup() {
                self.d2_own += 1;
            }
        }
        #[cfg(not(quepaxa_model))]
        let _ = (is_foreign, handed, is_own_dup);
    }

    #[inline(always)]
    pub(crate) fn record_d2_restart(&mut self, happened: impl FnOnce() -> bool) {
        #[cfg(quepaxa_model)]
        if happened() {
            self.d2_restarts += 1;
        }
        #[cfg(not(quepaxa_model))]
        let _ = happened;
    }

    #[inline(always)]
    pub(crate) fn record_d3(&mut self, count: impl FnOnce() -> u64) {
        #[cfg(quepaxa_model)]
        {
            self.d3 += count();
        }
        #[cfg(not(quepaxa_model))]
        let _ = count;
    }

    #[inline(always)]
    pub(crate) fn record_d4(&mut self, count: impl FnOnce() -> u64) {
        #[cfg(quepaxa_model)]
        {
            self.d4 += count();
        }
        #[cfg(not(quepaxa_model))]
        let _ = count;
    }

    #[cfg(quepaxa_model)]
    pub(crate) fn view(&self) -> crate::inspect::EntryProbes {
        crate::inspect::EntryProbes {
            d1: self.d1,
            d2_own: self.d2_own,
            d2_foreign: self.d2_foreign,
            d2_restarts: self.d2_restarts,
            d3: self.d3,
            d4: self.d4,
        }
    }
}

/// Locally decided slot steps recorded under `--cfg quepaxa_model` for `Inspection`.
#[derive(Clone, Default)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct DecidedSteps {
    #[cfg(quepaxa_model)]
    steps: BTreeMap<Slot, (Proposal, u32)>,
}

impl DecidedSteps {
    #[inline(always)]
    pub(crate) fn record(&mut self, slot: Slot, proposal: &Proposal, step: u32) {
        #[cfg(quepaxa_model)]
        self.steps.insert(slot, (proposal.clone(), step));
        #[cfg(not(quepaxa_model))]
        let _ = (slot, proposal, step);
    }

    #[inline(always)]
    pub(crate) fn trim_below(&mut self, floor: Slot) {
        #[cfg(quepaxa_model)]
        {
            self.steps = self.steps.split_off(&floor);
        }
        #[cfg(not(quepaxa_model))]
        let _ = floor;
    }

    #[cfg(quepaxa_model)]
    pub(crate) fn views(&self) -> Vec<(u64, crate::inspect::ProposalView, u32)> {
        self.steps.iter().map(|(s, (p, step))| (s.0, p.into(), *step)).collect()
    }

    #[cfg(quepaxa_model)]
    pub(crate) fn range_from(&self, min_slot: u64) -> impl Iterator<Item = (&Slot, &(Proposal, u32))> + '_ {
        self.steps.range(Slot(min_slot)..)
    }
}
