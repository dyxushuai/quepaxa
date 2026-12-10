//! Where this replica's entries wait until they commit (#187): its own, from `propose` until
//! they are resolved, and those other members handed it.
//!
//! - `pending`: entries to batch if this replica proposes them itself, else to hand to its
//!   target (`route`).
//! - `relayed`: entries this replica proposes itself whatever it leads: handed to it as the
//!   deputy of a leader another follower suspects, or its own the leader left uncommitted
//!   for δ (`watch.rs`).
//! - `forwarded`: own entries handed to the target, with when.
//! - `batches`: batches this replica proposes, each in at most one slot at a time.
//! - `own`: own proposals awaiting commit, each with the place `At` that holds it.
//!
//! The replica decides who proposes and when; the methods here, named after what triggers
//! them, move the entries, and an own entry's `At` with it. An own entry leaves `own` only
//! through a returned `Left`. Copies of an own entry outside its place are allowed in a
//! batch already in a slot (stepping aside keeps those slots: whichever copy is decided
//! first commits); a copy anywhere else marks the entry `copied` (`entries/back.rs`).
//! Counters kept alongside answer in O(1) what the replica asks on every input: whether a
//! batch waits for a slot (`unslotted`), whether another member's entries are here
//! (`foreign`), whether a membership change is on its way (`changes`), and whether a batch
//! may have become dead weight (`prune_due`).

mod back;
mod batches;
#[cfg(any(test, quepaxa_model))]
mod checks;
#[cfg(test)]
mod tests;

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;

use crate::batch::{self, Item, Kind, Piece, Ref};
use crate::dedup::Dedup;
use crate::proposal::ValueKey;
use crate::types::{NodeId, ProposalId, Slot, Timestamp};

/// A batch this replica proposes, in at most one slot at a time until it is decided.
#[cfg_attr(quepaxa_model, derive(Clone, Hash))]
pub(super) struct LocalBatch {
    pub(super) key: ValueKey,
    pub(super) value: Bytes,
    pub(super) entries: Vec<(NodeId, u64, ProposalId)>,
    pub(super) refs: Vec<Ref>,
    pub(super) slot: Option<Slot>,
    /// Membership changes among the entries.
    changes: u32,
    /// Its entries were handed on when the replica stepped aside: a lost slot hands back
    /// none of the other members' (#187 D2).
    handed: bool,
    /// Expanded byte weight of the pieces in this batch (for online `in_flight_slots` tuning).
    pub(super) weight: u32,
    /// Earliest arrival timestamp among the pieces cut into this batch.
    pub(super) enqueued_at: Timestamp,
    /// Whether this batch was cut while hedging around a talking leader.
    pub(super) hedge: bool,
}

/// The place that holds an own entry.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum At {
    Pending,
    Relayed,
    /// Handed to the target at `since`.
    Forwarded {
        since: Timestamp,
    },
    /// In local batch `seq`.
    Batched {
        seq: u64,
    },
}

impl At {
    /// The same place, whenever a forwarded entry was handed on.
    fn same(self, other: At) -> bool {
        match (self, other) {
            (At::Forwarded { .. }, At::Forwarded { .. }) => true,
            _ => self == other,
        }
    }
}

/// An own proposal awaiting commit.
#[derive(Clone, Copy)]
pub(super) struct Own {
    /// When it was made.
    pub(super) since: Timestamp,
    pub(super) kind: Kind,
    /// Whether it was hedged: its commit latency is not an ordinary one.
    pub(super) hedged: bool,
    pub(super) at: At,
    /// Encoded weight in bytes when submitted.
    bytes: u32,
    /// A copy of it went outside `at` and the batches in a slot: re-queued from a batch it
    /// had already left (#187 D2), handed back by a deputy (D3), or kept by a batch out of
    /// its slot (D4).
    copied: bool,
}

/// `at` and `copied` follow from the queues, or from history: not part of the fingerprint.
#[cfg(quepaxa_model)]
impl core::hash::Hash for Own {
    fn hash<H: core::hash::Hasher>(&self, h: &mut H) {
        (self.since, self.kind, self.hedged).hash(h);
    }
}

/// An own entry no longer awaited (committed, superseded, internal, resolved by a snapshot,
/// or fenced): the only way one leaves `own` (E2).
#[must_use]
pub(super) struct Left {
    pub(super) id: ProposalId,
    pub(super) own: Own,
}

#[cfg_attr(quepaxa_model, derive(Clone))]
pub(super) struct Entries {
    me: NodeId,
    incarnation: u64,
    pending: VecDeque<Piece>,
    relayed: VecDeque<Piece>,
    pending_bytes: u64,
    relayed_bytes: u64,
    own_bytes: u64,
    oldest_pending: Option<Timestamp>,
    oldest_relayed: Option<Timestamp>,
    forwarded: BTreeMap<ProposalId, (Item, Timestamp)>,
    forwarded_by_time: BTreeSet<(Timestamp, ProposalId)>,
    batches: BTreeMap<u64, LocalBatch>,
    own: BTreeMap<ProposalId, Own>,
    next_batch: u64,
    /// Batches with entries and no slot, which `drive` proposes before cutting a new one.
    unslotted: BTreeSet<u64>,
    /// Entries and references of other members in `relayed` and in batches.
    foreign: u32,
    /// Membership changes in `own`, the queues and the batches.
    changes: u32,
    /// A batch without a slot may have no entry left to commit: one lost its slot, or the
    /// dedup state grew or was replaced while one waited.
    prune_due: bool,
    /// Own entries that entered and left, for E2 (`checks.rs`).
    #[cfg(any(test, quepaxa_model))]
    flow: (u64, u64),
    /// Suspected entry combinations seen, for verification only (`checks.rs`).
    #[cfg(quepaxa_model)]
    pub(super) probes: checks::Probes,
}

/// The counters follow from the rest, or from history (`prune_due`), and the probes only
/// count: none of them is part of the replica's fingerprint, so exploring sees the same states.
#[cfg(quepaxa_model)]
impl core::hash::Hash for Entries {
    fn hash<H: core::hash::Hasher>(&self, h: &mut H) {
        (&self.pending, &self.relayed, &self.forwarded, &self.batches, &self.own, self.next_batch).hash(h);
    }
}

fn is_change(i: &Item) -> bool {
    i.kind == Kind::Reconfigure
}

fn piece_is_change(p: &Piece) -> bool {
    matches!(p, Piece::Entry(i) if is_change(i))
}

fn piece_origin(p: &Piece) -> NodeId {
    match p {
        Piece::Entry(i) => i.entry.origin,
        Piece::Ref(r) => r.id.origin,
    }
}

impl Entries {
    pub(super) fn new(me: NodeId, incarnation: u64) -> Self {
        Self {
            me,
            incarnation,
            pending: VecDeque::new(),
            relayed: VecDeque::new(),
            pending_bytes: 0,
            relayed_bytes: 0,
            own_bytes: 0,
            oldest_pending: None,
            oldest_relayed: None,
            forwarded: BTreeMap::new(),
            forwarded_by_time: BTreeSet::new(),
            batches: BTreeMap::new(),
            own: BTreeMap::new(),
            next_batch: 0,
            unslotted: BTreeSet::new(),
            foreign: 0,
            changes: 0,
            prune_due: false,
            #[cfg(any(test, quepaxa_model))]
            flow: (0, 0),
            #[cfg(quepaxa_model)]
            probes: checks::Probes::default(),
        }
    }

    fn foreign_in(&self, b: &LocalBatch) -> u32 {
        (b.entries.iter().filter(|&&(o, _, _)| o != self.me).count()
            + b.refs.iter().filter(|r| r.id.origin != self.me).count()) as u32
    }

    /// An entry of this replica's current incarnation.
    fn mine(&self, i: &Item) -> bool {
        i.entry.origin == self.me && i.entry.incarnation == self.incarnation
    }

    /// Own entry `id` was taken from `from` to `to`: the entry moves if `from` holds it,
    /// else what moved is a copy.
    fn moved(&mut self, id: ProposalId, from: At, to: At) {
        if let Some(o) = self.own.get_mut(&id) {
            if o.at.same(from) { o.at = to } else { o.copied = true }
        }
    }

    /// Own entry `id` leaves `own`.
    fn leave(&mut self, id: ProposalId) -> Option<Left> {
        let own = self.own.remove(&id)?;
        self.own_bytes = self.own_bytes.saturating_sub(u64::from(own.bytes));
        self.changes = self.changes.saturating_sub(u32::from(own.kind == Kind::Reconfigure));
        #[cfg(any(test, quepaxa_model))]
        {
            self.flow.1 += 1;
        }
        Some(Left { id, own })
    }

    // ---- queues and batches, with their counters ----

    fn push_pending(&mut self, p: Piece) {
        self.changes += u32::from(piece_is_change(&p));
        self.pending_bytes = self.pending_bytes.saturating_add(batch::piece_weight(&p) as u64);
        self.pending.push_back(p);
    }

    fn push_relayed(&mut self, p: Piece) {
        self.changes += u32::from(piece_is_change(&p));
        self.foreign += u32::from(piece_origin(&p) != self.me);
        self.relayed_bytes = self.relayed_bytes.saturating_add(batch::piece_weight(&p) as u64);
        self.relayed.push_back(p);
    }

    fn pop(&mut self, relayed: bool) -> Option<Piece> {
        let p = if relayed { self.relayed.pop_front() } else { self.pending.pop_front() }?;
        self.changes -= u32::from(piece_is_change(&p));
        self.foreign -= u32::from(relayed && piece_origin(&p) != self.me);
        let w = batch::piece_weight(&p) as u64;
        if relayed {
            self.relayed_bytes = self.relayed_bytes.saturating_sub(w);
            if self.relayed.is_empty() {
                self.oldest_relayed = None;
            }
        } else {
            self.pending_bytes = self.pending_bytes.saturating_sub(w);
            if self.pending.is_empty() {
                self.oldest_pending = None;
            }
        }
        Some(p)
    }

    // ---- what the replica asks ----

    /// Own proposals awaiting commit.
    pub(super) fn own_len(&self) -> usize {
        self.own.len()
    }

    /// Total encoded weight in bytes of own proposals awaiting commit.
    pub(super) fn own_bytes(&self) -> usize {
        usize::try_from(self.own_bytes).unwrap_or(usize::MAX)
    }

    /// Whether no local proposals, queued pieces, forwards, or local batches remain.
    pub(super) fn is_idle(&self) -> bool {
        self.own.is_empty()
            && self.pending.is_empty()
            && self.relayed.is_empty()
            && self.forwarded.is_empty()
            && self.batches.is_empty()
            && self.unslotted.is_empty()
    }

    /// Whether an own membership change awaits commit.
    pub(super) fn proposing_change(&self) -> bool {
        self.own.values().any(|o| o.kind == Kind::Reconfigure)
    }

    /// Whether a membership change is anywhere here: own, queued, or in a batch.
    pub(super) fn any_change(&self) -> bool {
        self.changes > 0
    }

    /// Whether this replica holds entries other members handed it (as their deputy).
    pub(super) fn deputy(&self) -> bool {
        self.foreign > 0
    }

    /// Whether any entry waits in `pending`.
    pub(super) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Whether any entry waits in `relayed` (deputy or hedged work).
    pub(super) fn has_relayed(&self) -> bool {
        !self.relayed.is_empty()
    }

    /// Whether `pending` holds a control entry or already fills a batch of `limit` bytes.
    pub(super) fn pending_urgent(&self, limit: usize) -> bool {
        let mut bytes = 0usize;
        for p in &self.pending {
            if matches!(p, Piece::Entry(i) if i.kind != Kind::App) {
                return true;
            }
            bytes = bytes.saturating_add(batch::piece_weight(p));
            if bytes >= limit {
                return true;
            }
        }
        false
    }

    /// Whether `pending` holds more than `limit` bytes of queued pieces.
    pub(super) fn pending_exceeds(&self, limit: usize) -> bool {
        let mut bytes = 0usize;
        for p in &self.pending {
            bytes = bytes.saturating_add(batch::piece_weight(p));
            if bytes > limit {
                return true;
            }
        }
        false
    }

    /// Whether there is something to propose: a batch waiting for a slot, or entries `cut`
    /// takes (own pending ones only when proposing them directly).
    pub(super) fn proposable(&self, direct: bool) -> bool {
        !self.unslotted.is_empty() || !self.relayed.is_empty() || (direct && !self.pending.is_empty())
    }

    /// Own entries handed to the target, with when.
    pub(super) fn forwarded_since(&self) -> impl Iterator<Item = (ProposalId, Timestamp)> + '_ {
        self.forwarded.iter().map(|(id, (_, at))| (*id, *at))
    }

    #[cfg(debug_assertions)]
    pub(super) fn forwarded_len(&self) -> usize {
        self.forwarded.len()
    }

    pub(super) fn oldest_forwarded(&self) -> Option<(ProposalId, Timestamp)> {
        self.forwarded_by_time.first().map(|&(t, id)| (id, t))
    }

    pub(super) fn earliest_forwarded_since(&self, min_at: Timestamp) -> Option<(ProposalId, Timestamp)> {
        self.forwarded_by_time.range((min_at, ProposalId(0))..).next().map(|&(t, id)| (id, t))
    }

    /// Own entry `id`, if it waits on the target.
    pub(super) fn forwarded_item(&self, id: ProposalId) -> Option<&Item> {
        self.forwarded.get(&id).map(|(i, _)| i)
    }

    // ---- transitions ----

    /// `propose` and the like queued an entry of this replica's.
    pub(super) fn submit(&mut self, now: Timestamp, item: Item) {
        let bytes = batch::piece_weight(&Piece::Entry(item.clone())) as u32;
        let own = Own { since: now, kind: item.kind, hedged: false, at: At::Pending, bytes, copied: false };
        self.own.insert(item.entry.id, own);
        self.own_bytes = self.own_bytes.saturating_add(u64::from(bytes));
        #[cfg(any(test, quepaxa_model))]
        {
            self.flow.0 += 1;
        }
        if is_change(&item) {
            self.changes += 1;
        }
        if self.pending.is_empty() {
            self.oldest_pending = Some(now);
        }
        self.push_pending(Piece::Entry(item));
    }

    /// A follower handed pieces (inline entries and references) to this replica: into
    /// `pending` (to hand on, or as the leader) or `relayed` (as a deputy), unless that
    /// queue would exceed `cap` or `bytes_cap`. An own entry among them is a copy.
    pub(super) fn received_capped(
        &mut self,
        pieces: Vec<Piece>,
        to_pending: bool,
        cap: usize,
        bytes_cap: usize,
        now: Timestamp,
    ) -> bool {
        #[cfg(quepaxa_model)]
        {
            let own = pieces.iter().filter(|p| matches!(p, Piece::Entry(i) if self.mine(i)));
            self.probes.d3 += own.count() as u64;
        }
        let queued = if to_pending { self.pending.len() } else { self.relayed.len() };
        let incoming_bytes: usize = pieces.iter().map(batch::piece_weight).sum();
        let queued_bytes = usize::try_from(if to_pending { self.pending_bytes } else { self.relayed_bytes })
            .unwrap_or(usize::MAX);
        if queued.saturating_add(pieces.len()) > cap
            || queued_bytes.saturating_add(incoming_bytes) > bytes_cap
        {
            return false; // the origin hedges
        }
        for p in &pieces {
            if let Piece::Entry(i) = p
                && self.mine(i)
                && let Some(o) = self.own.get_mut(&i.entry.id)
            {
                o.copied = true;
            }
        }
        self.changes += pieces.iter().filter(|p| piece_is_change(p)).count() as u32;
        let add = incoming_bytes as u64;
        if to_pending {
            if self.pending.is_empty() && !pieces.is_empty() {
                self.oldest_pending = Some(now);
            }
            self.pending_bytes = self.pending_bytes.saturating_add(add);
            self.pending.extend(pieces);
        } else {
            if self.relayed.is_empty() && !pieces.is_empty() {
                self.oldest_relayed = Some(now);
            }
            self.foreign += pieces.iter().filter(|p| piece_origin(p) != self.me).count() as u32;
            self.relayed_bytes = self.relayed_bytes.saturating_add(add);
            self.relayed.extend(pieces);
        }
        true
    }

    /// Hands everything pending to the target unless this replica proposes it `direct`ly:
    /// own entries are tracked from `now`. Returns the pieces to send. Afterwards nothing is
    /// pending unless `direct` (or the caller deferred routing under forward coalescing; E5).
    pub(super) fn route(&mut self, direct: bool, now: Timestamp, dedup: &Dedup) -> Vec<Piece> {
        if direct || self.pending.is_empty() {
            return Vec::new();
        }
        let mut pieces: Vec<Piece> = self.pending.drain(..).collect();
        self.pending_bytes = 0;
        self.oldest_pending = None;
        self.changes -= pieces.iter().filter(|p| piece_is_change(p)).count() as u32;
        let (me, inc) = (self.me, self.incarnation);
        pieces.retain(|p| {
            let Piece::Entry(i) = p else { return true };
            let (origin, incarnation, id) = i.key();
            if dedup.contains(origin, incarnation, id) {
                return false;
            }
            if origin != me || incarnation != inc {
                return true;
            }
            let Some(o) = self.own.get_mut(&id) else {
                return false;
            };
            // A copy forwarded over the entry restarts its clock (D2, D3).
            match o.at {
                At::Pending => o.at = At::Forwarded { since: now },
                At::Forwarded { .. } => (o.at, o.copied) = (At::Forwarded { since: now }, true),
                _ => o.copied = true,
            }
            let earlier = self.forwarded.insert(id, (i.clone(), now));
            if let Some((_, old_at)) = earlier {
                self.forwarded_by_time.remove(&(old_at, id));
                #[cfg(quepaxa_model)]
                if old_at < now {
                    self.probes.d2_restarts += 1;
                }
            }
            self.forwarded_by_time.insert((now, id));
            true
        });
        pieces
    }

    /// An own entry is resolved (committed, superseded, or internal): no longer handed to
    /// anyone nor awaited.
    pub(super) fn resolved(&mut self, id: ProposalId) -> Option<Left> {
        if let Some((_, at)) = self.forwarded.remove(&id) {
            self.forwarded_by_time.remove(&(at, id));
        }
        self.leave(id)
    }
}
