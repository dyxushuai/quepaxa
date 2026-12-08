//! Encoding of the opaque value decided in one slot: a list of proposed entries, and
//! references to data batches whose entries travel apart from consensus (#172).
//!
//! Every item has the same frame: origin, incarnation, id, kind, then a length-prefixed
//! payload. An `ENTRY_REF` item names a data batch by its [`DataId`] (the frame's first three
//! fields) and carries the batch's length and CRC-32C as its 8-byte payload: 33 bytes in all.

use alloc::vec::Vec;
use bytes::Bytes;

use crate::types::{NodeId, ProposalId};

mod wire;

#[cfg(test)]
use crate::wire::DecodeError;
#[cfg(test)]
pub(crate) use wire::decode;
#[cfg(test)]
use wire::put_ref;
pub(crate) use wire::{
    all_content_keys, changes, decode_content, decode_expanded, decode_pieces, encode, encode_hedged_pieces,
    encode_pieces, is_hedge, refs,
};
#[cfg(test)]
use wire::{parse_ref, read_header};

const ENTRY_APP: u8 = 0;
const ENTRY_BARRIER: u8 = 1;
const ENTRY_RECONFIGURE: u8 = 2;
const ENTRY_REF: u8 = 3;

/// The payload of an `ENTRY_REF` item: the batch's length and CRC-32C.
const REF_PAYLOAD: usize = 8;

/// High bits of the batch item count header:
/// - bit 31 (`HEDGE_FLAG`): set when a follower proposed the batch while hedging around a
///   live leader so `Schedule::observe` leaves the miss streak unchanged (#258).
/// - bit 30 (`HAS_REFS_FLAG`): set iff the batch may contain `ENTRY_REF` items, letting
///   `refs()` skip scanning inline batches in O(1).
/// - bit 29 (`HAS_CHANGES_FLAG`): set iff the batch may contain `ENTRY_RECONFIGURE` items,
///   letting `changes()` skip scanning normal batches in O(1).
///
/// Valid item counts stay far below 2^29 because each encoded item is at least 25 bytes.
const HEDGE_FLAG: u32 = 1 << 31;
const HAS_REFS_FLAG: u32 = 1 << 30;
const HAS_CHANGES_FLAG: u32 = 1 << 29;
const HEADER_FLAGS: u32 = HEDGE_FLAG | HAS_REFS_FLAG | HAS_CHANGES_FLAG;

/// One application payload committed in the log, tagged with where it was proposed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
#[non_exhaustive]
pub struct Entry {
    /// Replica that accepted the proposal.
    pub origin: NodeId,
    /// Incarnation of that replica when it accepted the proposal.
    pub incarnation: u64,
    /// Identifier returned by [`crate::Replica::propose`] at the origin.
    pub id: ProposalId,
    /// Application bytes.
    pub payload: Bytes,
}

impl Entry {
    /// Creates a committed log entry.
    #[inline]
    #[must_use]
    pub const fn new(origin: NodeId, incarnation: u64, id: ProposalId, payload: Bytes) -> Self {
        Self { origin, incarnation, id, payload }
    }
}

/// What an entry in a batch is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) enum Kind {
    /// Application data, handed to the application in `Commit`.
    App,
    /// A barrier entry (empty payload) that only marks a log position; retirement uses it.
    Barrier,
    /// A membership change (payload: `crate::schedule::encode_members`).
    Reconfigure,
}

/// An entry as carried in a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct Item {
    pub entry: Entry,
    pub kind: Kind,
}

impl Item {
    pub fn key(&self) -> (NodeId, u64, ProposalId) {
        (self.entry.origin, self.entry.incarnation, self.entry.id)
    }
}

/// Identity of a data batch: unique per origin, incarnation and the origin's count of
/// batches in that incarnation (the shape of [`crate::proposal::ValueKey`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct DataId {
    pub origin: NodeId,
    pub incarnation: u64,
    pub seq: u64,
}

/// A reference to a data batch in a slot value. `len` and `crc` check the content, they do
/// not identify it: a batch whose bytes disagree with them is malformed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct Ref {
    pub id: DataId,
    pub len: u32,
    pub crc: u32,
}

/// One element of a slot value or forward: an inline entry, or a reference to a data batch.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) enum Piece {
    Entry(Item),
    Ref(Ref),
}

const HEADER: usize = 4;
const REF_ENCODED_LEN: usize = 4 + 8 + 8 + 1 + 4 + REF_PAYLOAD;

fn encoded_len(i: &Item) -> usize {
    4 + 8 + 8 + 1 + 4 + i.entry.payload.len()
}

pub(crate) fn piece_weight(p: &Piece) -> usize {
    match p {
        Piece::Entry(i) => encoded_len(i),
        // Count both the 33-byte wire ref and the referenced batch's encoded length so the
        // expanded slot stays within `max_batch_bytes`.
        Piece::Ref(r) => REF_ENCODED_LEN.saturating_add(r.len as usize),
    }
}

/// Whether `item` fits in a batch of at most `max` encoded bytes on its own.
pub(crate) fn fits_alone(item: &Item, max: usize) -> bool {
    HEADER + encoded_len(item) <= max
}

/// Collects inline items into a batch of at most `max` encoded bytes; the first item is
/// always taken (items too large on their own are rejected when proposed).
pub(crate) struct Builder {
    items: Vec<Item>,
    size: usize,
    max: usize,
}

impl Builder {
    pub fn new(max: usize) -> Self {
        Self { items: Vec::new(), size: HEADER, max }
    }

    pub fn fits(&self, item: &Item) -> bool {
        self.items.is_empty() || self.size + encoded_len(item) <= self.max
    }

    pub fn push(&mut self, item: Item) {
        self.size += encoded_len(&item);
        self.items.push(item);
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The items collected so far; the builder starts over empty.
    pub fn take(&mut self) -> Vec<Item> {
        self.size = HEADER;
        core::mem::take(&mut self.items)
    }
}

/// Collects slot/forward pieces (inline entries and references) within `max` bytes of
/// expanded batch budget; the first piece is always taken.
pub(crate) struct PieceBuilder {
    pieces: Vec<Piece>,
    size: usize,
    max: usize,
}

impl PieceBuilder {
    pub fn new(max: usize) -> Self {
        Self { pieces: Vec::new(), size: HEADER, max }
    }

    pub fn fits(&self, piece: &Piece) -> bool {
        self.pieces.is_empty() || self.size.saturating_add(piece_weight(piece)) <= self.max
    }

    pub fn push(&mut self, piece: Piece) {
        self.size = self.size.saturating_add(piece_weight(&piece));
        self.pieces.push(piece);
    }

    pub fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn take(&mut self) -> Vec<Piece> {
        self.size = HEADER;
        core::mem::take(&mut self.pieces)
    }
}

#[cfg(test)]
mod tests;
