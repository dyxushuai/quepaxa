//! Pure timing-free Rule P (proposer content retention) and Rule R (recorder content
//! gating) decision helpers (`FR1`–`FR4`).

use alloc::vec::Vec;

use super::custody::Custody;
use crate::batch::{DataId, Piece, Ref};
use crate::content::PinError;
use crate::dedup::Dedup;
use crate::proposer::ProposerRole;
use crate::types::Slot;

/// Rule P outcome when preparing a slot's requests against held content.
pub(super) enum RulePState {
    Ready,
    WaitingContent(Vec<Ref>),
    LostSlot,
}

/// Rule R outcome when checking referenced data batches for an incoming `RecordRequest`.
pub(super) enum RuleRState {
    Ready,
    Park(Vec<Ref>),
    Reject,
}

/// Result of validating and filtering pieces from an incoming `Body::Forward`.
pub(super) struct FilteredForward {
    pub(super) pieces: Vec<Piece>,
    pub(super) missing: Vec<Ref>,
    pub(super) refs: Vec<DataId>,
}

/// Determines whether a slot proposer should initialize as `Leader` or `Follower`.
///
/// An occupied slot (already registered or decided) must never start as `Leader`,
/// preserving the fast-path `LEADER_PRIORITY` single-value invariant.
#[inline]
pub(super) fn proposer_role(
    is_slot_leader: bool,
    reservation_may_lead: bool,
    slot_occupied: bool,
) -> (bool, ProposerRole) {
    let leader = is_slot_leader && reservation_may_lead && !slot_occupied;
    let role = if leader { ProposerRole::Leader } else { ProposerRole::Follower };
    (leader, role)
}

/// Rule P (#172): holds back record requests until the proposer holds every data batch
/// referenced by its working value, pinning them for `slot` when complete.
pub(super) fn check_rule_p(
    custody: &mut Custody,
    slot: Slot,
    refs: &[Ref],
    entries_has: impl Fn(DataId) -> bool,
) -> RulePState {
    if refs.is_empty() {
        custody.drop_proposer(slot, entries_has);
        return RulePState::Ready;
    }
    match custody.pin_for_proposer(slot, refs, entries_has) {
        Err(()) => RulePState::LostSlot,
        Ok(missing) if !missing.is_empty() => RulePState::WaitingContent(missing),
        Ok(_) => RulePState::Ready,
    }
}

/// Rule R (#172): checks whether every data batch referenced by a changing `RecordRequest`
/// is held locally and matches its reference metadata.
pub(super) fn check_rule_r(custody: &Custody, refs: &[Ref]) -> RuleRState {
    match custody.check_refs(refs) {
        Ok(missing) if missing.is_empty() => RuleRState::Ready,
        Ok(missing) => RuleRState::Park(missing),
        Err(()) => RuleRState::Reject,
    }
}

/// Validates piece references in an incoming `Forward`, evicts unpinned mismatches for
/// re-fetch, and drops already-committed pieces.
pub(super) fn filter_forward_pieces(
    mut pieces: Vec<Piece>,
    dedup: &Dedup,
    custody: &mut Custody,
) -> Result<FilteredForward, ()> {
    for p in &pieces {
        if let Piece::Ref(r) = *p
            && custody.check_ref(r) == Err(PinError::Mismatch)
            && !custody.evict_mismatched_if_unpinned(r.id)
        {
            return Err(());
        }
    }
    let mut refs = Vec::new();
    let mut missing = Vec::new();
    pieces.retain(|p| match *p {
        Piece::Entry(ref i) => {
            let (o, inc, id) = i.key();
            !dedup.contains(o, inc, id)
        }
        Piece::Ref(r) => {
            if custody.ref_all_committed(dedup, r) {
                false
            } else {
                match custody.check_ref(r) {
                    Ok(()) => refs.push(r.id),
                    Err(PinError::Missing | PinError::Mismatch) => missing.push(r),
                }
                true
            }
        }
    });
    Ok(FilteredForward { pieces, missing, refs })
}
