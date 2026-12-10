//! Leader schedule, derived only from the decided log so every replica agrees on the
//! leader of every slot without extra messages.
//!
//! The schedule in force for slot `k` is the latest one decided at a slot `≤ k − LAG`.
//! A replica only drives slots below `commit_index + max_in_flight_slots ≤ commit_index +
//! LAG`, so the schedule of any slot it touches is already fixed by its decided prefix.
//! When `ROTATE_AFTER` consecutive slots are decided with values that did not originate at
//! their leader (it is down, partitioned or slow), the leader moves to the back.
//!
//! Membership changes ride the same mechanism: an order is always the slot's members,
//! preferred leaders first, so a membership change decided in slot `s` is a new order from
//! `s + LAG` (a new epoch). The same window bound then guarantees that every proposer of a
//! slot uses the same recorders and majority.

use alloc::vec::Vec;
use bytes::BufMut;

use crate::wire::{DecodeError, Reader};

use crate::types::{NodeId, Slot};

/// Slots between deciding a schedule change and it taking effect.
pub(crate) const LAG: u64 = 64;
/// Consecutive slots not led by their leader before it is rotated out.
const ROTATE_AFTER: u32 = 8;
/// Upper bound on members in one order (keeps decoding allocations bounded).
pub(crate) const MAX_MEMBERS: usize = 1024;

/// Why a membership list or leader order is invalid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MembershipError {
    /// The member list is empty.
    EmptyMembers,
    /// More than 1024 members were provided.
    TooManyMembers,
    /// The member list contains duplicate node ids.
    DuplicateMember,
    /// The leader order is not a permutation of the member set.
    OrderMismatch,
}

impl core::fmt::Display for MembershipError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::EmptyMembers => f.write_str("members must not be empty"),
            Self::TooManyMembers => f.write_str("at most 1024 members"),
            Self::DuplicateMember => f.write_str("members must be unique"),
            Self::OrderMismatch => f.write_str("leader_order must list every member exactly once"),
        }
    }
}

impl core::error::Error for MembershipError {}

/// Validated leader order: a non-empty list of unique [`NodeId`]s (at most [`MAX_MEMBERS`])
/// forming a permutation of the corresponding member set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LeaderOrder {
    order: Vec<NodeId>,
}

impl LeaderOrder {
    /// Validates `members` (non-empty, unique, at most [`MAX_MEMBERS`]) and returns their
    /// sorted canonical member list.
    pub(crate) fn validate_members(members: &[NodeId]) -> Result<Vec<NodeId>, MembershipError> {
        if members.is_empty() {
            return Err(MembershipError::EmptyMembers);
        }
        if members.len() > MAX_MEMBERS {
            return Err(MembershipError::TooManyMembers);
        }
        let mut sorted = members.to_vec();
        sorted.sort_unstable();
        if sorted.windows(2).any(|w| w[0] == w[1]) {
            return Err(MembershipError::DuplicateMember);
        }
        Ok(sorted)
    }

    /// Validates `members` and `order`, ensuring `order` is a permutation of `members`.
    pub(crate) fn try_new(members: &[NodeId], order: Vec<NodeId>) -> Result<Self, MembershipError> {
        let by_id = Self::validate_members(members)?;
        Self::try_new_with_sorted(&by_id, order)
    }

    /// Validates `order` against an already-validated sorted member set `by_id`.
    pub(crate) fn try_new_with_sorted(by_id: &[NodeId], order: Vec<NodeId>) -> Result<Self, MembershipError> {
        if order.len() != by_id.len() {
            return Err(MembershipError::OrderMismatch);
        }
        let mut sorted_order = order.clone();
        sorted_order.sort_unstable();
        if sorted_order != by_id {
            return Err(MembershipError::OrderMismatch);
        }
        Ok(Self { order })
    }

    /// Default leader order (sorted by [`NodeId`]) for a validated member list.
    pub(crate) fn by_id(members: &[NodeId]) -> Result<Self, MembershipError> {
        Ok(Self { order: Self::validate_members(members)? })
    }

    pub(crate) fn as_slice(&self) -> &[NodeId] {
        &self.order
    }
}

/// Whether a decided slot's batch was proposed while hedging around a talking leader (#258).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchKind {
    /// Proposed directly without hedging; resets or advances the leader's miss streak.
    Normal,
    /// Proposed while hedging around a talking leader; leaves the miss streak unchanged.
    Hedged,
}

/// Encodes a membership change: the generation it was computed from (see
/// [`Schedule::generation`]) and the new order (members, preferred leaders first).
pub(crate) fn encode_change(base: u64, order: &[NodeId]) -> bytes::Bytes {
    let mut out = Vec::with_capacity(12 + 4 * order.len());
    out.put_u64_le(base);
    out.put_u32_le(order.len() as u32);
    for n in order {
        out.put_u32_le(n.0);
    }
    bytes::Bytes::from(out)
}

/// Decodes a change written by [`encode_change`]: its base generation and an order that is
/// non-empty and without duplicates.
pub(crate) fn decode_change(b: &bytes::Bytes) -> Option<(u64, Vec<NodeId>)> {
    let mut r = Reader::new(b);
    let base = r.u64().ok()?;
    let len = r.u32().ok()? as usize;
    if len == 0 || len > MAX_MEMBERS {
        return None;
    }
    let mut order = Vec::with_capacity(len);
    for _ in 0..len {
        let n = NodeId(r.u32().ok()?);
        if order.contains(&n) {
            return None;
        }
        order.push(n);
    }
    r.finish().ok()?;
    Some((base, order))
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct Schedule {
    /// `(first slot it applies to, order)`, ascending; the first entry starts at slot 0.
    history: Vec<(u64, Vec<NodeId>)>,
    /// Cached per-suffix unique sorted member sets and unions for zero-alloc `everyone()`
    /// and `read_member_sets()` lookups; rebuilt whenever `history` changes.
    suffix_sets: Vec<Vec<Vec<NodeId>>>,
    suffix_union: Vec<Vec<NodeId>>,
    streak: u32,
    /// No new rotation is counted until the last one takes effect.
    quiet_until: u64,
    /// Membership epoch in force from `epoch_from` (0: the configured members).
    epoch: u64,
    epoch_from: u64,
    /// Changes applied plus rotations counted: every change to the orders this schedule
    /// will hand out. A change computed from an older generation is ignored, so neither a
    /// late copy of a change (hedging may include one twice) nor a change built on an
    /// outdated order can undo a newer change or rotation.
    generation: u64,
}

impl Schedule {
    #[cfg(test)]
    pub fn new(members: &[NodeId]) -> Self {
        let mut order = members.to_vec();
        order.sort_unstable();
        Self::with_order(order)
    }

    /// A schedule whose first leaders are `order`, first to last.
    pub fn with_order(order: Vec<NodeId>) -> Self {
        let mut s = Self {
            history: alloc::vec![(0, order)],
            suffix_sets: Vec::new(),
            suffix_union: Vec::new(),
            streak: 0,
            quiet_until: 0,
            epoch: 0,
            epoch_from: 0,
            generation: 0,
        };
        s.rebuild_caches();
        s
    }

    fn rebuild_caches(&mut self) {
        let n = self.history.len();
        self.suffix_sets.clear();
        self.suffix_union.clear();
        self.suffix_sets.reserve(n);
        self.suffix_union.reserve(n);
        let sorted_orders: Vec<Vec<NodeId>> = self
            .history
            .iter()
            .map(|(_, o)| {
                let mut set = o.clone();
                set.sort_unstable();
                set
            })
            .collect();
        for i in 0..n {
            let mut sets: Vec<Vec<NodeId>> = sorted_orders[i..].to_vec();
            sets.sort_unstable();
            sets.dedup();
            let mut union: Vec<NodeId> = sets.iter().flat_map(|s| s.iter().copied()).collect();
            union.sort_unstable();
            union.dedup();
            self.suffix_sets.push(sets);
            self.suffix_union.push(union);
        }
    }

    #[inline]
    fn order(&self, slot: Slot) -> &[NodeId] {
        match self.history.as_slice() {
            [(_, only)] => only,
            entries => {
                let i = entries.partition_point(|(from, _)| *from <= slot.0);
                &entries[i.saturating_sub(1)].1
            }
        }
    }

    #[inline]
    pub fn leader(&self, slot: Slot) -> NodeId {
        self.order(slot)[0]
    }

    /// The members of `slot`'s epoch: its recorders, preferred leaders first.
    #[inline]
    pub fn members(&self, slot: Slot) -> &[NodeId] {
        self.order(slot)
    }

    /// The leader order used to route proposals at `slot`: the order in force, or the
    /// rotated order already decided by miss-based rotation while it waits out `LAG` (not a
    /// planned membership or leader-order change, where the current leader keeps leading
    /// until `epoch_from`). A rotation with `quiet_until = s + LAG` was counted at slot `s`,
    /// so it is only visible once `slot > s` (`slot + LAG > quiet_until`).
    #[inline]
    pub fn routing_order(&self, slot: Slot) -> &[NodeId] {
        if slot.0 < self.quiet_until
            && slot.0.saturating_add(LAG) > self.quiet_until
            && self.quiet_until > self.epoch_from
        {
            self.order(Slot(self.quiet_until))
        } else {
            self.order(slot)
        }
    }

    /// Whether `node` is a member of any epoch still in the schedule (current or pending).
    pub fn knows(&self, node: NodeId) -> bool {
        self.everyone().binary_search(&node).is_ok()
    }

    /// The member sets of every epoch in force at `slot` or later, with repeats where an
    /// entry only rotates the leader.
    pub fn member_sets_from(&self, slot: Slot) -> impl Iterator<Item = &[NodeId]> {
        let first = self.history.partition_point(|(from, _)| *from <= slot.0).saturating_sub(1);
        self.history[first..].iter().map(|(_, order)| order.as_slice())
    }

    /// Unique sorted member sets of every epoch in force at `slot` or later (cached).
    pub fn read_member_sets(&self, slot: Slot) -> &[Vec<NodeId>] {
        let first = self.history.partition_point(|(from, _)| *from <= slot.0).saturating_sub(1);
        &self.suffix_sets[first]
    }

    /// Sorted deduplicated union of every member in force at `slot` or later (cached).
    pub fn read_members_union(&self, slot: Slot) -> &[NodeId] {
        let first = self.history.partition_point(|(from, _)| *from <= slot.0).saturating_sub(1);
        &self.suffix_union[first]
    }

    /// Everyone in any epoch still in the schedule, sorted and without duplicates (cached).
    pub fn everyone(&self) -> &[NodeId] {
        self.suffix_union.first().map_or(&[], Vec::as_slice)
    }

    /// Whether every order change counted so far (membership change or rotation) is in
    /// force by `slot`.
    #[inline]
    pub fn settled(&self, slot: Slot) -> bool {
        self.history.last().is_some_and(|(from, _)| *from <= slot.0)
    }

    /// The latest epoch and the slot it starts at (possibly still in the future).
    #[inline]
    pub fn epoch(&self) -> (u64, u64) {
        (self.epoch, self.epoch_from)
    }

    /// The generation a change proposed now must carry to be applied.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Applies a membership change computed at generation `base`, decided in `slot`: from
    /// `slot + LAG` on, `order` (the new members, preferred leaders first) leads. Returns the
    /// new epoch and its first slot, or `None` if ignored because another change has not
    /// taken effect yet, or because a change or rotation came after the one it was computed
    /// from. Feed it in slot order, after `observe` for the same slot.
    pub fn reconfigure(&mut self, slot: Slot, base: u64, order: Vec<NodeId>) -> Option<(u64, u64)> {
        let from = slot.0 + LAG;
        // A rotation counted in this slot advanced the generation after the change was
        // proposed, so no replica can carry it; refusing keeps the history ascending.
        let rotated_here = self.history.last().is_some_and(|(f, _)| *f >= from);
        if base != self.generation || slot.0 < self.epoch_from || rotated_here {
            return None;
        }
        self.history.push((from, order));
        self.epoch += 1;
        self.generation += 1;
        self.epoch_from = from;
        self.streak = 0;
        self.quiet_until = from;
        self.prune(slot);
        self.rebuild_caches();
        Some((self.epoch, from))
    }

    /// Older schedules can no longer apply to any slot a replica will drive.
    fn prune(&mut self, slot: Slot) {
        let keep_from = self.history.partition_point(|(f, _)| *f <= slot.0).saturating_sub(1);
        self.history.drain(..keep_from);
    }

    /// 0 for the leader, then the hedging order; a non-member ranks last.
    #[inline]
    pub fn position(&self, node: NodeId, slot: Slot) -> u64 {
        let order = self.order(slot);
        order.iter().position(|&n| n == node).unwrap_or(order.len()) as u64
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.put_u64_le(self.epoch);
        out.put_u64_le(self.epoch_from);
        out.put_u64_le(self.generation);
        out.put_u32_le(self.streak);
        out.put_u64_le(self.quiet_until);
        out.put_u32_le(self.history.len() as u32);
        for (from, order) in &self.history {
            out.put_u64_le(*from);
            out.put_u32_le(order.len() as u32);
            for n in order {
                out.put_u32_le(n.0);
            }
        }
    }

    /// Restores a schedule; until the first change every order is a permutation of the
    /// configured `members`.
    pub fn decode(r: &mut Reader<'_>, members: &[NodeId]) -> Result<Self, DecodeError> {
        let epoch = r.u64()?;
        let epoch_from = r.u64()?;
        let generation = r.u64()?;
        // Every epoch came from an applied change, which advanced the generation; epoch 0 has
        // epoch_from == 0.
        if (epoch == 0 && epoch_from > 0) || generation < epoch {
            return Err(DecodeError::BadTag);
        }
        let streak = r.u32()?;
        if streak >= ROTATE_AFTER {
            return Err(DecodeError::BadTag);
        }
        let quiet_until = r.u64()?;
        let n = r.u32()? as usize;
        if n == 0 || n > (LAG as usize + 1) {
            return Err(DecodeError::BadTag);
        }
        let mut history = Vec::with_capacity(n);
        for _ in 0..n {
            let from = r.u64()?;
            // Until the first change, every order is a permutation of the configured members.
            let configured = epoch == 0;
            let len = r.u32()? as usize;
            if len == 0 || len > MAX_MEMBERS || (configured && len != members.len()) {
                return Err(DecodeError::BadTag);
            }
            let mut order = Vec::with_capacity(len);
            for _ in 0..len {
                let node = NodeId(r.u32()?);
                if (configured && !members.contains(&node)) || order.contains(&node) {
                    return Err(DecodeError::BadTag);
                }
                order.push(node);
            }
            history.push((from, order));
        }
        if history.is_empty() || !history.is_sorted_by_key(|(f, _)| *f) {
            return Err(DecodeError::BadTag);
        }
        let mut s = Self {
            history,
            suffix_sets: Vec::new(),
            suffix_union: Vec::new(),
            streak,
            quiet_until,
            epoch,
            epoch_from,
            generation,
        };
        s.rebuild_caches();
        Ok(s)
    }

    /// Whether this could be the schedule after feeding every slot below `next`: the
    /// invariant verification/verus/schedule.rs proves the window rule and the generation
    /// bound under. Entries start in increasing slots, the first at or before the last slot
    /// fed and every one (and the quiet and epoch bounds) at most `LAG` after it; each bump
    /// of the generation moved one of those bounds `LAG` on, so it cannot overflow.
    pub fn fits(&self, next: u64) -> bool {
        let increasing = self.history.windows(2).all(|w| w[0].0 < w[1].0);
        let bumps = u128::from(self.generation) * u128::from(LAG);
        let bounded = bumps <= u128::from(self.quiet_until) + u128::from(self.epoch_from);
        match next.checked_sub(1) {
            Some(fed) => {
                let reach = fed.saturating_add(LAG);
                increasing
                    && bounded
                    && self.history[0].0 <= fed
                    && self.history.iter().all(|(from, _)| *from <= reach)
                    && self.quiet_until <= reach
                    && self.epoch_from <= reach
            }
            None => {
                bounded
                    && self.history.len() == 1
                    && self.history[0].0 == 0
                    && self.quiet_until == 0
                    && self.epoch_from == 0
            }
        }
    }

    /// Feeds each decided slot exactly once, in slot order, with its value's origin and
    /// whether the batch was proposed while hedging around a talking leader. Hedged slots are
    /// neutral: they neither advance the miss streak nor reset it (#258).
    pub fn observe(&mut self, slot: Slot, origin: NodeId, batch: BatchKind) {
        if slot.0 < self.quiet_until {
            return;
        }
        if origin == self.leader(slot) {
            self.streak = 0;
            return;
        }
        if batch == BatchKind::Hedged {
            return;
        }
        self.streak += 1;
        if self.streak >= ROTATE_AFTER {
            let mut order = self.order(slot).to_vec();
            order.rotate_left(1);
            let from = slot.0 + LAG;
            self.history.push((from, order));
            self.generation += 1;
            self.streak = 0;
            self.quiet_until = from;
            self.prune(slot);
            self.rebuild_caches();
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod fits_zero_tests {
    use super::*;

    #[test]
    fn fits_zero_rejects_nonzero_generation() {
        let fresh = Schedule::new(&[NodeId(0), NodeId(1), NodeId(2)]);
        assert!(fresh.fits(0));
        let forged = Schedule { generation: 1, ..fresh };
        assert!(!forged.fits(0));
    }
}
