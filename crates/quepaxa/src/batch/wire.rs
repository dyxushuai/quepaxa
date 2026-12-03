//! Wire encoding and zero-copy decoding of slot batches and data-batch headers.

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use super::{
    DataId, ENTRY_APP, ENTRY_BARRIER, ENTRY_RECONFIGURE, ENTRY_REF, Entry, HAS_CHANGES_FLAG, HAS_REFS_FLAG,
    HEADER, HEADER_FLAGS, HEDGE_FLAG, Item, Kind, Piece, REF_ENCODED_LEN, REF_PAYLOAD, Ref, encoded_len,
};
use crate::codec::{DecodeError, Reader};
use crate::types::{NodeId, ProposalId};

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

pub(super) fn read_header(r: &mut Reader<'_>) -> Result<(usize, u32), DecodeError> {
    let raw = r.u32()?;
    Ok(((raw & !HEADER_FLAGS) as usize, raw & HEADER_FLAGS))
}

/// Whether an encoded slot value was proposed while hedging around a talking leader.
/// Returns `false` for non-hedged and malformed batches.
pub(crate) fn is_hedge(buf: &Bytes) -> bool {
    if buf.len() < HEADER {
        return false;
    }
    let header = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    (header & HEDGE_FLAG) != 0 && validate_pieces(buf)
}

fn validate_pieces(buf: &Bytes) -> bool {
    let mut r = Reader::new(buf);
    let Ok((n, flags)) = read_header(&mut r) else { return false };
    let has_refs = (flags & HAS_REFS_FLAG) != 0;
    let has_changes = (flags & HAS_CHANGES_FLAG) != 0;
    for _ in 0..n {
        let Ok(hdr) = r.take(25) else { return false };
        let id = u64::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15], hdr[16], hdr[17], hdr[18], hdr[19]]);
        if id == u64::MAX {
            return false;
        }
        let tag = hdr[20];
        let len = u32::from_le_bytes([hdr[21], hdr[22], hdr[23], hdr[24]]) as usize;
        let Ok(payload) = r.take(len) else { return false };
        match tag {
            ENTRY_APP | ENTRY_BARRIER => {}
            ENTRY_RECONFIGURE if has_changes => {}
            ENTRY_REF if has_refs && payload.len() == REF_PAYLOAD => {}
            _ => return false,
        }
    }
    r.finish().is_ok()
}

/// The membership changes in an encoded batch, in order: `(key, payload)`. Allocates only
/// when there is one, and skips scanning in O(1) when `HAS_CHANGES_FLAG` is unset.
pub(crate) fn changes(buf: &Bytes) -> Vec<((NodeId, u64, ProposalId), Bytes)> {
    if buf.len() < HEADER {
        return Vec::new();
    }
    let header = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if (header & HAS_CHANGES_FLAG) == 0 {
        return Vec::new();
    }
    let has_refs = (header & HAS_REFS_FLAG) != 0;
    let mut found = Vec::new();
    let mut r = Reader::new(buf);
    let Ok((n, _)) = read_header(&mut r) else { return found };
    for _ in 0..n {
        let (Ok(origin), Ok(incarnation), Ok(id), Ok(kind), Ok(len)) =
            (r.u32(), r.u64(), r.u64(), r.u8(), r.u32())
        else {
            return Vec::new();
        };
        let start = r.pos();
        let Ok(payload) = r.take(len as usize) else {
            return Vec::new();
        };
        if id == u64::MAX {
            return Vec::new();
        }
        match kind {
            ENTRY_APP | ENTRY_BARRIER => {}
            ENTRY_RECONFIGURE => {
                found.push((
                    (NodeId(origin), incarnation, ProposalId(id)),
                    buf.slice(start..start + len as usize),
                ));
            }
            ENTRY_REF => {
                if !has_refs
                    || parse_ref(DataId { origin: NodeId(origin), incarnation, seq: id }, payload).is_none()
                {
                    return Vec::new();
                }
            }
            _ => return Vec::new(),
        }
    }
    if r.finish().is_err() { Vec::new() } else { found }
}

/// The references in an encoded batch, in order. Allocates only when there is one, and skips
/// scanning in O(1) when `HAS_REFS_FLAG` is unset.
pub(crate) fn refs(buf: &Bytes) -> Vec<Ref> {
    if buf.len() < HEADER {
        return Vec::new();
    }
    let header = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if (header & HAS_REFS_FLAG) == 0 {
        return Vec::new();
    }
    let has_changes = (header & HAS_CHANGES_FLAG) != 0;
    let mut found = Vec::new();
    let mut r = Reader::new(buf);
    let Ok((n, _)) = read_header(&mut r) else { return found };
    for _ in 0..n {
        let Ok(hdr) = r.take(25) else { return Vec::new() };
        let origin = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let incarnation =
            u64::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11]]);
        let seq =
            u64::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15], hdr[16], hdr[17], hdr[18], hdr[19]]);
        let kind = hdr[20];
        let len = u32::from_le_bytes([hdr[21], hdr[22], hdr[23], hdr[24]]);
        let Ok(payload) = r.take(len as usize) else { return Vec::new() };
        if seq == u64::MAX {
            return Vec::new();
        }
        match kind {
            ENTRY_APP | ENTRY_BARRIER => {}
            ENTRY_RECONFIGURE if has_changes => {}
            ENTRY_REF => {
                let Some(r) = parse_ref(DataId { origin: NodeId(origin), incarnation, seq }, payload) else {
                    return Vec::new();
                };
                found.push(r);
            }
            _ => return Vec::new(),
        }
    }
    if r.finish().is_err() { Vec::new() } else { found }
}

pub(super) fn parse_ref(id: DataId, payload: &[u8]) -> Option<Ref> {
    if payload.len() != REF_PAYLOAD {
        return None;
    }
    let (fields, _) = payload.as_chunks::<4>();
    Some(Ref { id, len: u32::from_le_bytes(fields[0]), crc: u32::from_le_bytes(fields[1]) })
}

/// The pieces (inline items and data-batch references) of an encoded slot value or forward.
pub(crate) fn decode_pieces(buf: &Bytes) -> Result<Vec<Piece>, DecodeError> {
    let mut r = Reader::new(buf);
    let (n, flags) = read_header(&mut r)?;
    let has_refs = (flags & HAS_REFS_FLAG) != 0;
    let has_changes = (flags & HAS_CHANGES_FLAG) != 0;
    // Each entry takes at least 25 bytes, which bounds the allocation by the input size.
    let mut pieces = Vec::with_capacity(n.min(buf.len() / 25));
    for _ in 0..n {
        let origin = NodeId(r.u32()?);
        let incarnation = r.u64()?;
        // Ids stop below u64::MAX, so a dedup window's watermark never overflows.
        let id = match r.u64()? {
            u64::MAX => return Err(DecodeError::BadTag),
            id => ProposalId(id),
        };
        let tag = r.u8()?;
        let len = r.u32()? as usize;
        let start = r.pos();
        let payload = r.take(len)?;
        match tag {
            ENTRY_APP | ENTRY_BARRIER => {
                let kind = if tag == ENTRY_APP { Kind::App } else { Kind::Barrier };
                let entry = Entry { origin, incarnation, id, payload: buf.slice(start..start + len) };
                pieces.push(Piece::Entry(Item { entry, kind }));
            }
            ENTRY_RECONFIGURE => {
                if !has_changes {
                    return Err(DecodeError::BadTag);
                }
                let entry = Entry { origin, incarnation, id, payload: buf.slice(start..start + len) };
                pieces.push(Piece::Entry(Item { entry, kind: Kind::Reconfigure }));
            }
            ENTRY_REF => {
                if !has_refs {
                    return Err(DecodeError::BadTag);
                }
                let id = DataId { origin, incarnation, seq: id.0 };
                let reference = parse_ref(id, payload).ok_or(DecodeError::BadTag)?;
                pieces.push(Piece::Ref(reference));
            }
            _ => return Err(DecodeError::BadTag),
        }
    }
    r.finish()?;
    Ok(pieces)
}

/// Decodes an encoded batch directly into inline items, expanding any `ENTRY_REF` via `expand`.
/// Allocates a single `Vec<Item>` (no intermediate `Vec<Piece>` on inline batches).
pub(crate) fn decode_expanded(
    buf: &Bytes,
    mut expand: impl FnMut(Ref) -> Result<Vec<Item>, DecodeError>,
) -> Result<Vec<Item>, DecodeError> {
    let mut r = Reader::new(buf);
    let (n, flags) = read_header(&mut r)?;
    let has_refs = (flags & HAS_REFS_FLAG) != 0;
    let has_changes = (flags & HAS_CHANGES_FLAG) != 0;
    let mut items = Vec::with_capacity(n.min(buf.len() / 25));
    for _ in 0..n {
        let origin = NodeId(r.u32()?);
        let incarnation = r.u64()?;
        let id = match r.u64()? {
            u64::MAX => return Err(DecodeError::BadTag),
            id => ProposalId(id),
        };
        let tag = r.u8()?;
        let len = r.u32()? as usize;
        let start = r.pos();
        let payload = r.take(len)?;
        match tag {
            ENTRY_APP | ENTRY_BARRIER => {
                let kind = if tag == ENTRY_APP { Kind::App } else { Kind::Barrier };
                let entry = Entry { origin, incarnation, id, payload: buf.slice(start..start + len) };
                items.push(Item { entry, kind });
            }
            ENTRY_RECONFIGURE => {
                if !has_changes {
                    return Err(DecodeError::BadTag);
                }
                let entry = Entry { origin, incarnation, id, payload: buf.slice(start..start + len) };
                items.push(Item { entry, kind: Kind::Reconfigure });
            }
            ENTRY_REF => {
                if !has_refs {
                    return Err(DecodeError::BadTag);
                }
                let id = DataId { origin, incarnation, seq: id.0 };
                let reference = parse_ref(id, payload).ok_or(DecodeError::BadTag)?;
                items.extend(expand(reference)?);
            }
            _ => return Err(DecodeError::BadTag),
        }
    }
    r.finish()?;
    Ok(items)
}

/// Decodes a data batch's content: application entries only (no control entries and no
/// nested references).
pub(crate) fn decode_content(buf: &Bytes) -> Result<Vec<Item>, DecodeError> {
    let mut r = Reader::new(buf);
    let header = r.u32()?;
    if (header & HEADER_FLAGS) != 0 {
        return Err(DecodeError::BadTag);
    }
    let n = header as usize;
    let mut items = Vec::with_capacity(n.min(buf.len() / 25));
    for _ in 0..n {
        let origin = NodeId(r.u32()?);
        let incarnation = r.u64()?;
        let id = match r.u64()? {
            u64::MAX => return Err(DecodeError::BadTag),
            id => ProposalId(id),
        };
        let tag = r.u8()?;
        if tag != ENTRY_APP {
            return Err(DecodeError::BadTag);
        }
        let len = r.u32()? as usize;
        let start = r.pos();
        let _ = r.take(len)?;
        let entry = Entry { origin, incarnation, id, payload: buf.slice(start..start + len) };
        items.push(Item { entry, kind: Kind::App });
    }
    r.finish()?;
    Ok(items)
}

/// Returns `true` iff `buf` is a well-formed data batch (same rules as [`decode_content`])
/// and `pred` holds for every entry key inside it, without allocating.
pub(crate) fn all_content_keys(buf: &Bytes, mut pred: impl FnMut(NodeId, u64, ProposalId) -> bool) -> bool {
    let mut r = Reader::new(buf);
    let Ok(header) = r.u32() else { return false };
    if (header & HEADER_FLAGS) != 0 {
        return false;
    }
    let n = header as usize;
    for _ in 0..n {
        let Ok(hdr) = r.take(25) else { return false };
        let origin = NodeId(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]));
        let incarnation =
            u64::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11]]);
        let seq =
            u64::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15], hdr[16], hdr[17], hdr[18], hdr[19]]);
        if seq == u64::MAX || hdr[20] != ENTRY_APP {
            return false;
        }
        let len = u32::from_le_bytes([hdr[21], hdr[22], hdr[23], hdr[24]]) as usize;
        if r.take(len).is_err() || !pred(origin, incarnation, ProposalId(seq)) {
            return false;
        }
    }
    r.finish().is_ok()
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
