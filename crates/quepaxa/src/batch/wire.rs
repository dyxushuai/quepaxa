//! Wire encoding and zero-copy decoding of slot batches and data-batch headers.

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use super::{
    DataId, ENTRY_APP, ENTRY_BARRIER, ENTRY_RECONFIGURE, ENTRY_REF, Entry, HAS_CHANGES_FLAG, HAS_REFS_FLAG,
    HEADER, HEADER_FLAGS, HEDGE_FLAG, Item, Kind, Piece, REF_ENCODED_LEN, REF_PAYLOAD, Ref, encoded_len,
};
use crate::types::{NodeId, ProposalId};
use crate::wire::{DecodeError, Reader};

fn put_item(out: &mut Vec<u8>, Item { entry: e, kind }: &Item) {
    out.put_u32_le(e.origin.0);
    out.put_u64_le(e.incarnation);
    out.put_u64_le(e.id.0);
    out.put_u8(match kind {
        Kind::App => ENTRY_APP,
        Kind::Barrier => ENTRY_BARRIER,
        Kind::Reconfigure => ENTRY_RECONFIGURE,
    });
    out.put_u32_le(e.payload.len() as u32);
    out.put_slice(&e.payload);
}

pub(super) fn put_ref(out: &mut Vec<u8>, r: Ref) {
    out.put_u32_le(r.id.origin.0);
    out.put_u64_le(r.id.incarnation);
    out.put_u64_le(r.id.seq);
    out.put_u8(ENTRY_REF);
    out.put_u32_le(REF_PAYLOAD as u32);
    out.put_u32_le(r.len);
    out.put_u32_le(r.crc);
}

pub(crate) fn encode(items: &[Item]) -> Bytes {
    debug_assert!(items.len() < (1 << 29));
    let mut out = Vec::with_capacity(HEADER + items.iter().map(encoded_len).sum::<usize>());
    let has_changes = items.iter().any(|i| i.kind == Kind::Reconfigure);
    let count = (items.len() as u32) | if has_changes { HAS_CHANGES_FLAG } else { 0 };
    out.put_u32_le(count);
    for item in items {
        put_item(&mut out, item);
    }
    Bytes::from(out)
}

pub(crate) fn encode_pieces(pieces: &[Piece]) -> Bytes {
    encode_pieces_with(pieces, false)
}

pub(crate) fn encode_hedged_pieces(pieces: &[Piece]) -> Bytes {
    encode_pieces_with(pieces, true)
}

fn encode_pieces_with(pieces: &[Piece], hedge: bool) -> Bytes {
    debug_assert!(pieces.len() < (1 << 29));
    let mut has_refs = false;
    let mut has_changes = false;
    let mut wire_len = 0usize;
    for p in pieces {
        match p {
            Piece::Entry(i) => {
                if i.kind == Kind::Reconfigure {
                    has_changes = true;
                }
                wire_len += encoded_len(i);
            }
            Piece::Ref(_) => {
                has_refs = true;
                wire_len += REF_ENCODED_LEN;
            }
        }
    }
    let mut out = Vec::with_capacity(HEADER + wire_len);
    let mut count = pieces.len() as u32;
    if hedge {
        count |= HEDGE_FLAG;
    }
    if has_refs {
        count |= HAS_REFS_FLAG;
    }
    if has_changes {
        count |= HAS_CHANGES_FLAG;
    }
    out.put_u32_le(count);
    for piece in pieces {
        match piece {
            Piece::Entry(i) => put_item(&mut out, i),
            Piece::Ref(r) => put_ref(&mut out, *r),
        }
    }
    Bytes::from(out)
}

#[inline]
pub(super) fn read_header(r: &mut Reader<'_>) -> Result<(usize, u32), DecodeError> {
    let raw = r.u32()?;
    Ok(((raw & !HEADER_FLAGS) as usize, raw & HEADER_FLAGS))
}

#[inline]
fn visit_raw_entries(
    buf: &Bytes,
    content_only: bool,
    mut on_entry: impl FnMut(RawEntry) -> Result<(), DecodeError>,
) -> Result<(), DecodeError> {
    let mut r = Reader::new(buf);
    let (n, flags) = read_header(&mut r)?;
    if content_only && flags != 0 {
        return Err(DecodeError::BadTag);
    }
    let has_refs = (flags & HAS_REFS_FLAG) != 0;
    let has_changes = (flags & HAS_CHANGES_FLAG) != 0;
    for _ in 0..n {
        let raw = decode_raw_entry(&mut r)?;
        if content_only {
            if raw.tag != ENTRY_APP {
                return Err(DecodeError::BadTag);
            }
        } else {
            match raw.tag {
                ENTRY_APP | ENTRY_BARRIER => {}
                ENTRY_RECONFIGURE if has_changes => {}
                ENTRY_REF if has_refs && raw.len == REF_PAYLOAD => {}
                _ => return Err(DecodeError::BadTag),
            }
        }
        on_entry(raw)?;
    }
    r.finish()
}

/// Whether an encoded slot value was proposed while hedging around a talking leader.
/// Returns `false` for non-hedged and malformed batches.
pub(crate) fn is_hedge(buf: &Bytes) -> bool {
    if buf.len() < HEADER {
        return false;
    }
    let header = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    (header & HEDGE_FLAG) != 0 && visit_raw_entries(buf, false, |_| Ok(())).is_ok()
}

/// The membership changes in an encoded batch, in order: `(key, payload)`. Allocates only
/// when there is one, and skips scanning in O(1) when `HAS_CHANGES_FLAG` is unset.
#[inline]
pub(crate) fn changes(buf: &Bytes) -> Vec<((NodeId, u64, ProposalId), Bytes)> {
    if buf.len() < HEADER || (u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) & HAS_CHANGES_FLAG) == 0 {
        return Vec::new();
    }
    changes_slow(buf)
}

#[cold]
#[inline(never)]
fn changes_slow(buf: &Bytes) -> Vec<((NodeId, u64, ProposalId), Bytes)> {
    let mut found = Vec::new();
    let ok = visit_raw_entries(buf, false, |raw| {
        if raw.tag == ENTRY_RECONFIGURE {
            found.push(((raw.origin, raw.incarnation, raw.id), buf.slice(raw.start..raw.start + raw.len)));
        }
        Ok(())
    });
    if ok.is_ok() { found } else { Vec::new() }
}

/// The references in an encoded batch, in order. Allocates only when there is one, and skips
/// scanning in O(1) when `HAS_REFS_FLAG` is unset.
#[inline]
pub(crate) fn refs(buf: &Bytes) -> Vec<Ref> {
    if buf.len() < HEADER || (u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) & HAS_REFS_FLAG) == 0 {
        return Vec::new();
    }
    refs_slow(buf)
}

#[cold]
#[inline(never)]
fn refs_slow(buf: &Bytes) -> Vec<Ref> {
    let mut found = Vec::new();
    let ok = visit_raw_entries(buf, false, |raw| {
        if raw.tag == ENTRY_REF {
            let id = DataId { origin: raw.origin, incarnation: raw.incarnation, seq: raw.id.0 };
            let r = parse_ref(id, &buf[raw.start..raw.start + raw.len]).ok_or(DecodeError::BadTag)?;
            found.push(r);
        }
        Ok(())
    });
    if ok.is_ok() { found } else { Vec::new() }
}

pub(super) fn parse_ref(id: DataId, payload: &[u8]) -> Option<Ref> {
    if payload.len() != REF_PAYLOAD {
        return None;
    }
    let (fields, _) = payload.as_chunks::<4>();
    Some(Ref { id, len: u32::from_le_bytes(fields[0]), crc: u32::from_le_bytes(fields[1]) })
}

struct RawEntry {
    origin: NodeId,
    incarnation: u64,
    id: ProposalId,
    tag: u8,
    start: usize,
    len: usize,
}

#[inline]
fn decode_raw_entry(r: &mut Reader<'_>) -> Result<RawEntry, DecodeError> {
    let hdr = r.take(25)?;
    let origin = NodeId(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]));
    let incarnation = u64::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11]]);
    // Ids stop below u64::MAX, so a dedup window's watermark never overflows.
    let id =
        match u64::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15], hdr[16], hdr[17], hdr[18], hdr[19]]) {
            u64::MAX => return Err(DecodeError::BadTag),
            id => ProposalId(id),
        };
    let tag = hdr[20];
    let len = u32::from_le_bytes([hdr[21], hdr[22], hdr[23], hdr[24]]) as usize;
    let start = r.pos();
    let _ = r.take(len)?;
    Ok(RawEntry { origin, incarnation, id, tag, start, len })
}

#[inline]
fn raw_to_entry(buf: &Bytes, raw: &RawEntry) -> Entry {
    Entry {
        origin: raw.origin,
        incarnation: raw.incarnation,
        id: raw.id,
        payload: buf.slice(raw.start..raw.start + raw.len),
    }
}

#[inline]
fn collect_pieces<T>(
    buf: &Bytes,
    mut push: impl FnMut(&mut Vec<T>, Piece) -> Result<(), DecodeError>,
) -> Result<Vec<T>, DecodeError> {
    let count_hint = if buf.len() >= HEADER {
        ((u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) & !HEADER_FLAGS) as usize).min(buf.len() / 25)
    } else {
        0
    };
    let mut out = Vec::with_capacity(count_hint);
    visit_raw_entries(buf, false, |raw| {
        let piece = match raw.tag {
            ENTRY_APP => Piece::Entry(Item { entry: raw_to_entry(buf, &raw), kind: Kind::App }),
            ENTRY_BARRIER => Piece::Entry(Item { entry: raw_to_entry(buf, &raw), kind: Kind::Barrier }),
            ENTRY_RECONFIGURE => {
                Piece::Entry(Item { entry: raw_to_entry(buf, &raw), kind: Kind::Reconfigure })
            }
            ENTRY_REF => {
                let id = DataId { origin: raw.origin, incarnation: raw.incarnation, seq: raw.id.0 };
                Piece::Ref(parse_ref(id, &buf[raw.start..raw.start + raw.len]).ok_or(DecodeError::BadTag)?)
            }
            _ => return Err(DecodeError::BadTag),
        };
        push(&mut out, piece)
    })?;
    Ok(out)
}

/// The pieces (inline items and data-batch references) of an encoded slot value or forward.
pub(crate) fn decode_pieces(buf: &Bytes) -> Result<Vec<Piece>, DecodeError> {
    collect_pieces(buf, |pieces, piece| {
        pieces.push(piece);
        Ok(())
    })
}

/// Decodes an encoded batch directly into inline items, expanding any `ENTRY_REF` via `expand`.
/// Allocates a single `Vec<Item>` (no intermediate `Vec<Piece>` on inline batches).
pub(crate) fn decode_expanded(
    buf: &Bytes,
    mut expand: impl FnMut(Ref) -> Result<Vec<Item>, DecodeError>,
) -> Result<Vec<Item>, DecodeError> {
    collect_pieces(buf, |items, piece| {
        match piece {
            Piece::Entry(item) => items.push(item),
            Piece::Ref(r) => items.extend(expand(r)?),
        }
        Ok(())
    })
}

/// Decodes a data batch's content: application entries only (no control entries and no
/// nested references).
pub(crate) fn decode_content(buf: &Bytes) -> Result<Vec<Item>, DecodeError> {
    let count_hint = if buf.len() >= HEADER {
        (u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize).min(buf.len() / 25)
    } else {
        0
    };
    let mut items = Vec::with_capacity(count_hint);
    visit_raw_entries(buf, true, |raw| {
        items.push(Item { entry: raw_to_entry(buf, &raw), kind: Kind::App });
        Ok(())
    })?;
    Ok(items)
}

/// Returns `true` iff `buf` is a well-formed data batch (same rules as [`decode_content`])
/// and `pred` holds for every entry key inside it, without allocating.
pub(crate) fn all_content_keys(buf: &Bytes, mut pred: impl FnMut(NodeId, u64, ProposalId) -> bool) -> bool {
    visit_raw_entries(buf, true, |raw| {
        if pred(raw.origin, raw.incarnation, raw.id) { Ok(()) } else { Err(DecodeError::BadTag) }
    })
    .is_ok()
}

/// The inline items of an encoded batch (no references).
#[cfg(test)]
pub(crate) fn decode(buf: &Bytes) -> Result<Vec<Item>, DecodeError> {
    let pieces = decode_pieces(buf)?;
    let mut items = Vec::with_capacity(pieces.len());
    for piece in pieces {
        match piece {
            Piece::Entry(item) => items.push(item),
            Piece::Ref(_) => return Err(DecodeError::BadTag),
        }
    }
    Ok(items)
}
