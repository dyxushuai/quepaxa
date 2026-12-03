//! Batch content custody, rules R and P, and fetch (#172, `docs/design/batch-ids.md`).
//!
//! Large chunks of forwarded application entries travel directly from their origin to every
//! replica as `Body::Data`, while `Forward` and slot values carry compact `Ref` items.
//! Rule R holds back record requests that would change a register until their content is
//! present and writes `Record::Data` ahead of `Record::Recorder`. Rule P holds back a
//! proposer's record requests until it holds every reference in its working value. Missing
//! content is fetched from the requester/sender first, then rotated across the origin and
//! the slot's members once per `retransmit_interval`.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use bytes::Bytes;

#[path = "content_fetch.rs"]
mod fetch;
#[path = "content_wake.rs"]
mod wake;

use super::Replica;
use crate::batch::{self, DataId, Item, Piece, Ref};
use crate::codec::Body;
use crate::content::PinError;
use crate::crc::crc32c;
use crate::durable::Record;
use crate::proposal::Proposal;
use crate::types::{NodeId, ProposalId, Slot, Timestamp};

/// A record request held back by rule R until its referenced data batches arrive.
#[cfg_attr(feature = "model", derive(Clone, Hash))]
struct Parked {
    step: u32,
    proposal: Proposal,
}

/// A `Forward` carrying references whose content has not arrived yet: staged here briefly
/// instead of entering `entries` so a crashed origin's lost `Data` can never trap a local
/// batch or wedge a slot.
#[cfg_attr(feature = "model", derive(Clone, Hash))]
struct PendingForward {
    from: NodeId,
    seq: u64,
    to_pending: bool,
    pieces: Vec<Piece>,
    expires_at: Timestamp,
}

/// An outstanding `Fetch` for one data batch: at most one per `DataId`.
#[cfg_attr(feature = "model", derive(Clone, Hash))]
struct InFlightFetch {
    /// Lowest slot currently needing this batch (for `Compacted` detection).
    slot: Slot,
    len: u32,
    crc: u32,
    /// First peer to ask (requester for rule R, sender for `Decided` or adoption).
    first: NodeId,
    /// Rotation index across `[first, origin, ...slot_members]`.
    attempt: u32,
    /// Whether the first `Fetch` has been sent (`false` during the rule-R arrival grace).
    sent: bool,
    /// When to send the first fetch (if `!sent`) or retry it (if `sent`).
    due: Timestamp,
}

/// Content dissemination, rule-R parking, and fetch tracking for one [`Replica`].
#[derive(Default)]
#[cfg_attr(feature = "model", derive(Clone, Hash))]
pub(super) struct Fetching {
    next_data: u64,
    /// Data batches originated by this replica, kept until every entry in them commits.
    own_data: BTreeMap<DataId, Vec<(NodeId, u64, ProposalId)>>,
    /// Rule-R parked record requests, at most one per `(slot, requester)` in the window.
    parked: BTreeMap<(Slot, NodeId), Parked>,
    /// Received forwards waiting briefly for out-of-order `Data` before entering `entries`.
    pending_forwards: Vec<PendingForward>,
    /// Outstanding fetches, at most one per `DataId`.
    fetches: BTreeMap<DataId, InFlightFetch>,
    /// Decided slots in `log` still missing at least one referenced batch, with who reported them.
    missing_log: BTreeMap<Slot, Option<NodeId>>,
    /// Decided slots in `log` whose referenced batch mismatched held bytes (corrupt cluster).
    mismatched_log: BTreeSet<Slot>,
}

impl Replica {
    /// Returns `true` when `content` holds `r`'s verified bytes and every entry inside them
    /// has already committed in `dedup`.
    pub(super) fn ref_all_committed(
        content: &crate::content::Store,
        dedup: &crate::dedup::Dedup,
        r: Ref,
    ) -> bool {
        let Some(bytes) = content.get_checked(r) else {
            return false;
        };
        batch::all_content_keys(bytes, |o, inc, id| dedup.contains(o, inc, id))
    }

    /// Encodes a chunk of application entries; if larger than `inline_batch_bytes`, sends it
    /// as `Body::Data` to every member in `schedule.everyone()` and returns a single `Ref`.
    pub(super) fn disseminate_chunk(&mut self, items: Vec<Item>) -> Vec<Piece> {
        let bytes = batch::encode(&items);
        if bytes.len() <= self.cfg.inline_batch_bytes as usize {
            return items.into_iter().map(Piece::Entry).collect();
        }
        let seq = self.fetching.next_data;
        self.fetching.next_data += 1;
        let id = DataId { origin: self.me, incarnation: self.incarnation, seq };
        let len = bytes.len() as u32;
        let crc = crc32c(&bytes);
        self.content.insert_with_crc(id, bytes.clone(), crc);
        self.content.keep(id);
        self.fetching.own_data.insert(id, items.iter().map(Item::key).collect());
        let n_peers = self.schedule.everyone().len();
        for i in 0..n_peers {
            let peer = self.schedule.everyone()[i];
            if peer != self.me {
                self.metrics.data_sent += 1;
                self.send(peer, Body::Data { id, bytes: bytes.clone() });
            }
        }
        alloc::vec![Piece::Ref(Ref { id, len, crc })]
    }

    /// Checks `refs` against the content store without mutating it.
    /// Returns `Err(())` if any reference mismatches held bytes, else the missing references.
    pub(super) fn check_ref_list(&self, refs: &[Ref]) -> Result<Vec<Ref>, ()> {
        let mut missing = Vec::new();
        for &r in refs {
            match self.content.check(r) {
                Ok(()) => {}
                Err(PinError::Missing) => missing.push(r),
                Err(PinError::Mismatch) => return Err(()),
            }
        }
        Ok(missing)
    }

    /// Checks all references in `value` against the content store without mutating it.
    /// Returns `Err(())` if any reference mismatches held bytes, else the missing references.
    pub(super) fn check_refs(&self, value: &Bytes) -> Result<Vec<Ref>, ()> {
        let refs = batch::refs(value);
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        self.check_ref_list(&refs)
    }

    /// Pins every held reference in `refs` for `slot` and lazily writes its `Record::Data`
    /// through the gate if not yet written in this incarnation's durable view. Returns
    /// `Err(())` on mismatch, else any references not yet held.
    pub(super) fn pin_and_write_ref_list(&mut self, refs: &[Ref], slot: Slot) -> Result<Vec<Ref>, ()> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let missing = self.check_ref_list(refs)?;
        for &r in refs {
            if self.content.pin(r, slot).is_ok()
                && let Some(bytes) = self.content.take_unwritten(&r.id)
            {
                self.gate.write(Record::Data { id: r.id, bytes }.encode());
            }
        }
        Ok(missing)
    }

    /// Pins every held reference of `value` for `slot` and lazily writes its `Record::Data`
    /// through the gate if not yet written in this incarnation's durable view. Returns
    /// `Err(())` on mismatch, else any references not yet held.
    pub(super) fn pin_and_write_refs(&mut self, value: &Bytes, slot: Slot) -> Result<Vec<Ref>, ()> {
        let refs = batch::refs(value);
        self.pin_and_write_ref_list(&refs, slot)
    }

    /// Pins every held reference in `refs` for `slot` (proposer rule P: keeps content in
    /// memory without forcing a disk write until a recorder or decision needs it).
    pub(super) fn pin_ref_list_for_proposer(&mut self, refs: &[Ref], slot: Slot) -> Result<Vec<Ref>, ()> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let missing = self.check_ref_list(refs)?;
        if missing.is_empty() {
            for &r in refs {
                let _ = self.content.pin(r, slot);
            }
        } else {
            for &r in refs {
                self.content.keep(r.id);
            }
        }
        Ok(missing)
    }

    /// Parks a record request missing content (rule R) and starts fetching its references.
    pub(super) fn park_request(
        &mut self,
        slot: Slot,
        from: NodeId,
        step: u32,
        proposal: Proposal,
        missing: &[Ref],
    ) {
        if self.fetching.parked.get(&(slot, from)).is_some_and(|old| step < old.step) {
            return;
        }
        for r in batch::refs(&proposal.value) {
            self.content.keep(r.id);
        }
        if let Some(old) = self.fetching.parked.insert((slot, from), Parked { step, proposal }) {
            for r in batch::refs(&old.proposal.value) {
                self.maybe_release_content(r.id);
            }
        }
        self.metrics.parked_requests += 1;
        // Origin disseminated `Data` to every member in parallel with forwarding `Ref` to the
        // leader; wait briefly before fetching, so in-flight `Data` (on a direct link or a
        // separate data stream) does not trigger redundant egress.
        let grace = self.fetch_grace(from);
        self.fetch_refs_after(slot, from, missing, grace);
    }

    /// How long to wait for in-flight `Data` before sending the first `Fetch`: once cluster
    /// timing is known, wait at least `retransmit_interval` (and twice observed commit/link
    /// latency, capped by `hedge_max`) so a cold-start or loaded bulk stream can deliver the
    /// original `Data` without duplicate `Fetch` replies multiplying its queue.
    pub(super) fn fetch_grace(&self, from: NodeId) -> u64 {
        if self.watch.reply.contains_key(&from)
            || self.watch.fwd.ack_delay(from).is_some()
            || self.commit_latency.is_some()
        {
            let floor = self.cfg.retransmit_interval;
            let lat = self
                .commit_latency
                .unwrap_or(0)
                .max(self.watch.reply.get(&from).copied().unwrap_or(0))
                .max(self.watch.fwd.ack_delay(from).unwrap_or(0));
            floor.max(lat.saturating_mul(2)).min(self.cfg.hedge_max.max(floor))
        } else {
            0
        }
    }

    /// Drops any parked requests for `slot` (once decided).
    pub(super) fn clear_parked_slot(&mut self, slot: Slot) {
        if self.fetching.parked.is_empty() {
            return;
        }
        let mut released = Vec::new();
        self.fetching.parked.retain(|(s, _), p| {
            if *s == slot {
                released.extend(batch::refs(&p.proposal.value).into_iter().map(|r| r.id));
                false
            } else {
                true
            }
        });
        for id in released {
            self.maybe_release_content(id);
        }
    }

    /// The value of a parked request for `slot` under `key`, if any, so `on_decided` can
    /// resolve a decision immediately without a `CatchUp` round trip.
    pub(super) fn parked_value(&self, slot: Slot, key: crate::proposal::ValueKey) -> Option<&Bytes> {
        self.fetching
            .parked
            .range((slot, NodeId(0))..=(slot, NodeId(u32::MAX)))
            .find(|(_, p)| p.proposal.key == key)
            .map(|(_, p)| &p.proposal.value)
    }

    /// Whether decided `slot` is known to be missing referenced content.
    pub(super) fn is_missing_slot(&self, slot: Slot) -> bool {
        !self.fetching.missing_log.is_empty() && self.fetching.missing_log.contains_key(&slot)
    }

    /// Notes that decided `slot` has a reference mismatching held bytes.
    pub(super) fn note_mismatched_slot(&mut self, slot: Slot) {
        self.fetching.mismatched_log.insert(slot);
    }

    /// Notes that decided `slot` still lacks some referenced content.
    pub(super) fn note_missing_slot(&mut self, slot: Slot, hint: Option<NodeId>) {
        self.fetching.missing_log.entry(slot).or_insert(hint);
    }

    /// Returns the peer that reported decided `slot`, if recorded.
    pub(super) fn decided_hint(&self, slot: Slot) -> Option<NodeId> {
        self.fetching.missing_log.get(&slot).copied().flatten()
    }

    /// Extends the held prefix: contiguous decided slots from `floor` whose referenced
    /// content is all present and written to the durable log.
    pub(super) fn advance_held(&mut self) {
        // Every decided slot without missing or mismatched content has all its references
        // pinned and written, so `held` tracks `committed` in O(1) without probing `log`.
        if self.fetching.missing_log.is_empty() && self.fetching.mismatched_log.is_empty() {
            self.held = self.committed;
            return;
        }
        while let Some(d) = self.log.get(&Slot(self.held)) {
            let ready = batch::refs(&d.proposal.value)
                .into_iter()
                .all(|r| self.content.check(r).is_ok() && self.content.is_written(&r.id));
            if !ready {
                break;
            }
            self.held += 1;
        }
    }
}
