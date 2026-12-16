//! Local-batch packing, slot lifecycle, pruning, and batch queries for [`Entries`].

use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use bytes::Bytes;

use super::{At, Entries, LocalBatch, is_change};
use crate::batch::{self, DataId, Piece, Ref};
use crate::dedup::Dedup;
use crate::proposal::ValueKey;
use crate::schedule::BatchKind;
use crate::types::{ProposalId, Slot, Timestamp};

impl Entries {
    fn insert_batch(&mut self, seq: u64, b: LocalBatch) {
        self.foreign += self.foreign_in(&b);
        self.changes += b.changes;
        if b.slot.is_none() && (!b.entries.is_empty() || !b.refs.is_empty()) {
            self.unslotted.insert(seq);
        }
        self.batches.insert(seq, b);
    }

    pub(super) fn remove_batch(&mut self, seq: u64) -> Option<LocalBatch> {
        let b = self.batches.remove(&seq)?;
        self.foreign -= self.foreign_in(&b);
        self.changes -= b.changes;
        self.unslotted.remove(&seq);
        Some(b)
    }

    /// Whether any queued item or local batch still references data batch `id`.
    pub(in crate::replica) fn contains_ref(&self, id: DataId) -> bool {
        let has = |p: &Piece| matches!(p, Piece::Ref(r) if r.id == id);
        self.pending.iter().any(has)
            || self.relayed.iter().any(has)
            || self.batches.values().any(|b| b.refs.iter().any(|r| r.id == id))
    }

    /// The first batch with entries waiting for a slot.
    pub(in crate::replica) fn waiting(&self) -> Option<u64> {
        self.unslotted.first().copied()
    }

    /// The key of the value batch `seq` proposes.
    pub(in crate::replica) fn batch_key(&self, seq: u64) -> Option<ValueKey> {
        self.batches.get(&seq).map(|b| b.key)
    }

    /// The value of the local batch proposed under `key`.
    pub(in crate::replica) fn batch_value(&self, key: ValueKey) -> Option<&Bytes> {
        self.batches.get(&key.seq).filter(|b| b.key == key).map(|b| &b.value)
    }

    #[cfg(quepaxa_model)]
    pub(in crate::replica) fn batch_count(&self) -> usize {
        self.batches.len()
    }

    /// Batches whose entries all committed elsewhere are dead weight. Returns any data batch
    /// ids that the pruned batches referenced so the caller can release them.
    pub(in crate::replica) fn prune(
        &mut self,
        dedup: &Dedup,
        ref_committed: impl Fn(Ref) -> bool,
    ) -> Vec<DataId> {
        if !self.prune_due {
            return Vec::new();
        }
        self.prune_due = false;
        let dead: Vec<u64> = self
            .batches
            .iter()
            .filter(|(_, b)| {
                b.slot.is_none()
                    && !b.entries.iter().any(|&(o, i, id)| !dedup.contains(o, i, id))
                    && b.refs.iter().all(|&r| ref_committed(r))
            })
            .map(|(seq, _)| *seq)
            .collect();
        let mut released = Vec::new();
        for seq in dead {
            if let Some(b) = self.remove_batch(seq) {
                released.extend(b.refs.into_iter().map(|r| r.id));
            }
        }
        released
    }

    /// Cuts the next batch: relayed pieces always, pending ones only when proposing them
    /// directly (`lead`). `batch` marks batches proposed while hedging around a talking
    /// leader so `Schedule::observe` leaves the miss streak unchanged (#258). Returns the new
    /// batch sequence (if any), whether cutting stopped at `max_bytes` with more pieces
    /// queued, and the data batch ids of any already-committed references skipped.
    pub(in crate::replica) fn cut(
        &mut self,
        lead: bool,
        batch: BatchKind,
        max_bytes: usize,
        now: Timestamp,
        dedup: &Dedup,
        ref_committed: impl Fn(Ref) -> bool,
    ) -> (Option<u64>, bool, Vec<DataId>) {
        let seq = self.next_batch;
        let mut pieces = batch::PieceBuilder::new(max_bytes);
        let mut skipped_refs = Vec::new();
        // `relayed` drains before `pending`: the first `from_relayed` pieces taken came from it.
        let mut from_relayed = 0;
        let mut saturated = false;
        let mut enqueued_at: Option<Timestamp> = None;
        loop {
            let relayed = if !self.relayed.is_empty() {
                true
            } else if lead && !self.pending.is_empty() {
                false
            } else {
                break;
            };
            let queue = if relayed { &self.relayed } else { &self.pending };
            let Some(p) = queue.front() else { break };
            if !pieces.fits(p) {
                saturated = true;
                break;
            }
            let ts = if relayed { self.oldest_relayed } else { self.oldest_pending };
            if let Some(ts) = ts {
                enqueued_at = Some(enqueued_at.map_or(ts, |prev| prev.min(ts)));
            }
            let Some(p) = self.pop(relayed) else { break };
            match &p {
                Piece::Entry(e) => {
                    let (o, inc, id) = e.key();
                    if dedup.contains(o, inc, id) {
                        continue;
                    }
                }
                Piece::Ref(r) => {
                    if ref_committed(*r) {
                        skipped_refs.push(r.id);
                        continue;
                    }
                }
            }
            from_relayed += usize::from(relayed);
            pieces.push(p);
        }
        if pieces.is_empty() {
            return (None, false, skipped_refs);
        }
        let weight = pieces.size().min(u32::MAX as usize) as u32;
        let items = pieces.take();
        self.batched(&items, from_relayed, seq);
        let seq = self.new_batch_with(&items, batch, weight, enqueued_at.unwrap_or(now));
        (Some(seq), saturated, skipped_refs)
    }

    /// The own entries among `pieces` (the first `from_relayed` taken from `relayed`, the rest
    /// from `pending`) moved to batch `seq`. Nothing reads `own` while `cut` takes them, so the
    /// moves wait until it is done: own ids ascend in a cut but for copies, and one ordered
    /// walk replaces a lookup per entry on the leader's commit path.
    fn batched(&mut self, pieces: &[Piece], from_relayed: usize, seq: u64) {
        let (me, inc) = (self.me, self.incarnation);
        let mut mine = pieces.iter().enumerate().filter_map(|(n, p)| match p {
            Piece::Entry(i) if i.entry.origin == me && i.entry.incarnation == inc => {
                Some((i.entry.id, if n < from_relayed { At::Relayed } else { At::Pending }))
            }
            _ => None,
        });
        let Some(first) = mine.clone().next() else { return };
        let to = At::Batched { seq };
        let ascending = mine.clone().zip(mine.clone().skip(1)).all(|((a, _), (b, _))| a < b);
        if !ascending {
            for (id, from) in mine {
                self.moved(id, from, to);
            }
            return;
        }
        let mut next = mine.next();
        for (id, o) in self.own.range_mut(first.0..) {
            while let Some((want, _)) = next
                && want < *id
            {
                next = mine.next();
            }
            let Some((want, from)) = next else { break };
            if want == *id {
                if o.at.same(from) {
                    o.at = to
                } else {
                    o.copied = true
                }
                next = mine.next();
            }
        }
    }

    /// A new local batch of `pieces`, not yet in a slot.
    pub(in crate::replica) fn new_batch(&mut self, pieces: &[Piece]) -> u64 {
        self.new_batch_with(pieces, BatchKind::Normal, 0, Timestamp(0))
    }

    fn new_batch_with(
        &mut self,
        pieces: &[Piece],
        batch: BatchKind,
        weight: u32,
        enqueued_at: Timestamp,
    ) -> u64 {
        let seq = self.next_batch;
        self.next_batch += 1;
        let key = ValueKey { origin: self.me, incarnation: self.incarnation, seq };
        let mut ids = Vec::new();
        let mut refs = Vec::new();
        let mut changes = 0u32;
        for p in pieces {
            match p {
                Piece::Entry(i) => {
                    ids.push(i.key());
                    changes += u32::from(is_change(i));
                }
                Piece::Ref(r) => refs.push(*r),
            }
        }
        let hedge = batch == BatchKind::Hedged;
        let value = if hedge { batch::encode_hedged_pieces(pieces) } else { batch::encode_pieces(pieces) };
        let b = LocalBatch {
            key,
            value,
            entries: ids,
            refs,
            slot: None,
            changes,
            handed: false,
            weight,
            enqueued_at,
            hedge,
        };
        self.insert_batch(seq, b);
        seq
    }

    /// Batch `seq` is proposed in `slot`: the key and value to propose.
    pub(in crate::replica) fn start(&mut self, seq: u64, slot: Slot) -> Option<(ValueKey, Bytes)> {
        let b = self.batches.get_mut(&seq)?;
        b.slot = Some(slot);
        self.unslotted.remove(&seq);
        Some((b.key, b.value.clone()))
    }

    /// Own batch `seq` was decided and applied; returns its references and `(weight,
    /// enqueued_at, hedge)` metadata if the batch was still tracked.
    pub(in crate::replica) fn applied(&mut self, seq: u64) -> (Vec<Ref>, Option<(u32, Timestamp, bool)>) {
        match self.remove_batch(seq) {
            Some(b) => (b.refs, Some((b.weight, b.enqueued_at, b.hedge))),
            None => (Vec::new(), None),
        }
    }

    /// Entries committed: a batch waiting for a slot may hold nothing else.
    pub(in crate::replica) fn dedup_grew(&mut self) {
        self.prune_due |= !self.unslotted.is_empty();
    }

    /// D1: counts own entries that newly sit both with the target (or on their way to it) and
    /// in a slotted batch; at the end of every `pump`.
    #[inline(always)]
    pub(in crate::replica) fn probe_entries(&mut self) {
        let (me, inc) = (self.me, self.incarnation);
        let (batches, pending, forwarded) = (&self.batches, &self.pending, &self.forwarded);
        self.probes.record_d1(|| {
            let slotted: BTreeSet<ProposalId> = batches
                .values()
                .filter(|b| b.slot.is_some())
                .flat_map(|b| {
                    b.entries.iter().filter(|&&(o, n, _)| o == me && n == inc).map(|&(_, _, id)| id)
                })
                .collect();
            let pending_ids = pending.iter().filter_map(|p| match p {
                Piece::Entry(i) if i.entry.origin == me && i.entry.incarnation == inc => Some(i.entry.id),
                _ => None,
            });
            pending_ids.chain(forwarded.keys().copied()).filter(|id| slotted.contains(id)).collect()
        });
    }

    /// D4: entries of batches a snapshot released from their slot that another local batch
    /// still proposes in a slot.
    #[inline(always)]
    pub(in crate::replica) fn probe_released(&mut self) {
        let batches = &self.batches;
        self.probes.record_d4(|| {
            let slotted: BTreeSet<_> = batches
                .values()
                .filter(|b| b.slot.is_some())
                .flat_map(|b| b.entries.iter().copied())
                .collect();
            batches
                .values()
                .filter(|b| b.slot.is_none())
                .flat_map(|b| b.entries.iter())
                .filter(|e| slotted.contains(e))
                .count() as u64
        });
    }
}
