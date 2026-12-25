//! Low-level binary framing, zero-copy [`Reader`], and flush-time packet coalescing.

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use super::{
    Body, COALESCE_MAX_FRAME_BYTES, COALESCE_MAX_PACKET_BYTES, CRITICAL_MASK, DecodeError, FLAG_HAS_EXT,
    HEADER_LEN, MAGIC, MAX_BATCH_MESSAGES, Reader, WIRE_VERSION, WireCtx, WireProposal,
};
use crate::api::Outbound;
use crate::batch::DataId;
use crate::crc::{crc32c, crc32c_append, crc32c_append2, crc32c_combine};
use crate::frame::Frame;
use crate::proposal::{Proposal, ValueKey};
use crate::types::{NodeId, Slot};

const fn crc32c_const_prefix(flags: u8) -> u32 {
    let bytes = [MAGIC[0], MAGIC[1], WIRE_VERSION, flags];
    let mut c = !0u32;
    let mut i = 0;
    while i < 4 {
        c ^= bytes[i] as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { (c >> 1) ^ 0x82F6_3B78 } else { c >> 1 };
            k += 1;
        }
        i += 1;
    }
    !c
}

const PREFIX_CRCS_V5: [u32; 16] = {
    let mut t = [0u32; 16];
    let mut f = 0;
    while f < 16 {
        t[f] = crc32c_const_prefix(f as u8);
        f += 1;
    }
    t
};

#[inline]
pub(crate) fn prefix_crc_v5(flags: u8, prefix: &[u8]) -> u32 {
    if (flags as usize) < PREFIX_CRCS_V5.len() { PREFIX_CRCS_V5[flags as usize] } else { crc32c(prefix) }
}

#[inline]
pub(crate) fn seal_wire_crc(head: &mut [u8], tail: &[u8]) {
    let crc = crc32c_append2(prefix_crc_v5(head[3], &head[0..4]), &head[8..], tail);
    head[4..8].copy_from_slice(&crc.to_le_bytes());
}

#[inline]
pub(crate) fn seal_wire_crc_with_tail_crc(head: &mut [u8], tail_len: usize, tail_crc: u32) {
    let head_crc = crc32c_append(prefix_crc_v5(head[3], &head[0..4]), &head[8..]);
    let crc = crc32c_combine(head_crc, tail_crc, tail_len);
    head[4..8].copy_from_slice(&crc.to_le_bytes());
}

const SUB_HEADER_LEN: usize = 6;

/// Maximum `ForwardAck` sequence numbers that fit in a single `max_message_bytes` packet.
pub(crate) fn max_forward_ack_seqs(max_message_bytes: u32) -> usize {
    (max_message_bytes as usize).saturating_sub(HEADER_LEN + SUB_HEADER_LEN + 4) / 8
}

/// Maximum `RttProbe` table entries that fit in a single `max_message_bytes` packet.
pub(crate) fn max_rtt_probe_entries(max_message_bytes: u32) -> usize {
    (max_message_bytes as usize).saturating_sub(HEADER_LEN + SUB_HEADER_LEN + 28) / 12
}

const KIND_RECORD_REQUEST: u8 = 1;
const KIND_RECORD_REPLY: u8 = 2;
const KIND_DECIDED: u8 = 3;
const KIND_CATCH_UP: u8 = 4;
const KIND_ENTRIES: u8 = 5;
const KIND_FORWARD: u8 = 6;
const KIND_COMPACTED: u8 = 7;
const KIND_READ_QUERY: u8 = 8;
const KIND_READ_REPLY: u8 = 9;
const KIND_FORWARD_ACK: u8 = 10;
const KIND_RTT_PROBE: u8 = 11;
const KIND_RTT_REPLY: u8 = 12;
const KIND_DATA: u8 = 13;
const KIND_FETCH: u8 = 14;

const NIL: u8 = 0;
const PRESENT: u8 = 1;
const ELIDED: u8 = 2;

#[inline]
pub(crate) fn put_head(out: &mut Vec<u8>, priority: u64, key: ValueKey) {
    out.put_u64_le(priority);
    out.put_u32_le(key.origin.0);
    out.put_u64_le(key.incarnation);
    out.put_u64_le(key.seq);
}

/// Encoded size of a [`DataId`].
pub(super) const DATA_ID_LEN: usize = 20;

#[inline]
pub(crate) fn put_data_id(out: &mut Vec<u8>, id: DataId) {
    out.put_u32_le(id.origin.0);
    out.put_u64_le(id.incarnation);
    out.put_u64_le(id.seq);
}

#[inline]
pub(crate) fn put_value(out: &mut Vec<u8>, value: &Bytes) {
    // Lengths beyond u32 are rejected at config validation (`MAX_BATCH_BYTES`).
    debug_assert!(u32::try_from(value.len()).is_ok(), "encoded value length exceeds u32::MAX");
    out.put_u32_le(u32::try_from(value.len()).unwrap_or(u32::MAX));
    out.put_slice(value);
}

pub(crate) fn put_proposal(out: &mut Vec<u8>, p: &Proposal) {
    put_head(out, p.priority, p.key);
    put_value(out, &p.value);
}

pub(crate) fn put_opt_proposal(out: &mut Vec<u8>, p: Option<&Proposal>) {
    let Some(p) = p else { return out.put_u8(NIL) };
    out.put_u8(PRESENT);
    put_proposal(out, p);
}

fn put_wire_proposal(out: &mut Vec<u8>, p: Option<&WireProposal>) {
    let Some(p) = p else { return out.put_u8(NIL) };
    out.put_u8(if p.value.is_some() { PRESENT } else { ELIDED });
    put_head(out, p.priority, p.key);
    if let Some(v) = &p.value {
        put_value(out, v);
    }
}

impl<'a> Reader<'a> {
    pub fn proposal(&mut self) -> Result<Proposal, DecodeError> {
        self.proposal_bounded(u32::MAX)
    }

    pub fn proposal_bounded(&mut self, max_value_bytes: u32) -> Result<Proposal, DecodeError> {
        let (priority, key) = self.head()?;
        Ok(Proposal { priority, key, value: self.value_bounded(max_value_bytes)? })
    }

    pub fn opt_proposal(&mut self) -> Result<Option<Proposal>, DecodeError> {
        match self.u8()? {
            NIL => Ok(None),
            PRESENT => Ok(Some(self.proposal()?)),
            _ => Err(DecodeError::BadTag),
        }
    }

    pub fn head(&mut self) -> Result<(u64, ValueKey), DecodeError> {
        let priority = self.u64()?;
        let key = ValueKey { origin: NodeId(self.u32()?), incarnation: self.u64()?, seq: self.u64()? };
        Ok((priority, key))
    }

    pub fn data_id(&mut self) -> Result<DataId, DecodeError> {
        Ok(DataId { origin: NodeId(self.u32()?), incarnation: self.u64()?, seq: self.u64()? })
    }

    pub(super) fn wire_proposal(
        &mut self,
        max_value_bytes: u32,
    ) -> Result<Option<WireProposal>, DecodeError> {
        let tag = self.u8()?;
        if tag == NIL {
            return Ok(None);
        }
        if tag != PRESENT && tag != ELIDED {
            return Err(DecodeError::BadTag);
        }
        let (priority, key) = self.head()?;
        let value = if tag == PRESENT { Some(self.value_bounded(max_value_bytes)?) } else { None };
        Ok(Some(WireProposal { priority, key, value }))
    }
}

#[inline]
pub(super) fn write_sub_message(out: &mut Vec<u8>, body: &Body, split: bool) -> Option<Bytes> {
    let kind_pos = out.len();
    out.put_u8(0); // sub_kind placeholder
    out.put_u8(0); // sub_flags
    let len_pos = out.len();
    out.put_u32_le(0);
    let body_start = out.len();
    let mut tail = None;
    out[kind_pos] = match body {
        Body::RecordRequest { slot, step, proposal } => {
            out.put_u64_le(slot.0);
            out.put_u32_le(*step);
            put_head(out, proposal.priority, proposal.key);
            tail = put_maybe_split(out, &proposal.value, split);
            KIND_RECORD_REQUEST
        }
        Body::RecordReply { slot, req_incarnation, req_step, step, first, prev_agg } => {
            out.put_u64_le(slot.0);
            out.put_u64_le(*req_incarnation);
            out.put_u32_le(*req_step);
            out.put_u32_le(*step);
            put_wire_proposal(out, first.as_ref());
            put_wire_proposal(out, prev_agg.as_ref());
            KIND_RECORD_REPLY
        }
        Body::Decided { slot, priority, key } => {
            out.put_u64_le(slot.0);
            put_head(out, *priority, *key);
            KIND_DECIDED
        }
        Body::CatchUp { from } => {
            out.put_u64_le(from.0);
            KIND_CATCH_UP
        }
        Body::Entries { first, proposals, content } => {
            out.put_u64_le(first.0);
            out.put_u32_le(proposals.len() as u32);
            proposals.iter().for_each(|p| put_proposal(out, p));
            out.put_u32_le(content.len() as u32);
            for (id, bytes) in content {
                put_data_id(out, *id);
                put_value(out, bytes);
            }
            KIND_ENTRIES
        }
        Body::Forward { seq, batch } => {
            out.put_u64_le(*seq);
            put_value(out, batch);
            KIND_FORWARD
        }
        Body::ForwardAck { seqs } => {
            out.put_u32_le(seqs.len() as u32);
            seqs.iter().for_each(|s| out.put_u64_le(*s));
            KIND_FORWARD_ACK
        }
        Body::Compacted { through } => {
            out.put_u64_le(through.0);
            KIND_COMPACTED
        }
        Body::ReadQuery { incarnation, round } => {
            out.put_u64_le(*incarnation);
            out.put_u64_le(*round);
            KIND_READ_QUERY
        }
        Body::ReadReply { incarnation, round, high } => {
            out.put_u64_le(*incarnation);
            out.put_u64_le(*round);
            out.put_u64_le(high.0);
            KIND_READ_REPLY
        }
        Body::RttProbe { incarnation, sent, commit, table } => {
            out.put_u64_le(*incarnation);
            out.put_u64_le(*sent);
            out.put_u64_le(*commit);
            out.put_u32_le(table.len() as u32);
            for (node, rtt) in table {
                out.put_u32_le(node.0);
                out.put_u64_le(*rtt);
            }
            KIND_RTT_PROBE
        }
        Body::RttReply { incarnation, sent } => {
            out.put_u64_le(*incarnation);
            out.put_u64_le(*sent);
            KIND_RTT_REPLY
        }
        Body::Data { id, bytes } => {
            put_data_id(out, *id);
            tail = put_maybe_split(out, bytes, split);
            KIND_DATA
        }
        Body::Fetch { slot, ids } => {
            out.put_u64_le(slot.0);
            out.put_u32_le(ids.len() as u32);
            ids.iter().for_each(|id| put_data_id(out, *id));
            KIND_FETCH
        }
    };
    let sub_len = (out.len() - body_start) + tail.as_ref().map_or(0, Bytes::len);
    out[len_pos..len_pos + 4].copy_from_slice(&(sub_len as u32).to_le_bytes());
    tail
}

fn put_maybe_split(out: &mut Vec<u8>, bytes: &Bytes, split: bool) -> Option<Bytes> {
    if split {
        out.put_u32_le(bytes.len() as u32);
        Some(bytes.clone())
    } else {
        put_value(out, bytes);
        None
    }
}

#[inline]
pub(super) fn decode_body(sub_kind: u8, r: &mut Reader<'_>, ctx: &WireCtx) -> Result<Body, DecodeError> {
    let max_val = ctx.max_value_bytes;
    match sub_kind {
        KIND_RECORD_REQUEST => {
            let slot = Slot(r.u64()?);
            let step = r.u32()?;
            Ok(Body::RecordRequest { slot, step, proposal: r.proposal_bounded(max_val)? })
        }
        KIND_RECORD_REPLY => Ok(Body::RecordReply {
            slot: Slot(r.u64()?),
            req_incarnation: r.u64()?,
            req_step: r.u32()?,
            step: r.u32()?,
            first: r.wire_proposal(max_val)?,
            prev_agg: r.wire_proposal(max_val)?,
        }),
        KIND_DECIDED => {
            let slot = Slot(r.u64()?);
            let (priority, key) = r.head()?;
            Ok(Body::Decided { slot, priority, key })
        }
        KIND_CATCH_UP => Ok(Body::CatchUp { from: Slot(r.u64()?) }),
        KIND_ENTRIES => {
            let first = Slot(r.u64()?);
            let np = r.checked_u32_count(32)?;
            let mut proposals = Vec::with_capacity(np);
            for _ in 0..np {
                proposals.push(r.proposal_bounded(max_val)?);
            }
            let nc = r.checked_u32_count(DATA_ID_LEN + 4)?;
            let mut content = Vec::with_capacity(nc);
            for _ in 0..nc {
                content.push((r.data_id()?, r.value_bounded(max_val)?));
            }
            Ok(Body::Entries { first, proposals, content })
        }
        KIND_FORWARD => Ok(Body::Forward { seq: r.u64()?, batch: r.value_bounded(max_val)? }),
        KIND_FORWARD_ACK => {
            let n = r.checked_u32_count(8)?;
            let seqs = (0..n).map(|_| r.u64()).collect::<Result<Vec<_>, _>>()?;
            Ok(Body::ForwardAck { seqs })
        }
        KIND_COMPACTED => Ok(Body::Compacted { through: Slot(r.u64()?) }),
        KIND_READ_QUERY => Ok(Body::ReadQuery { incarnation: r.u64()?, round: r.u64()? }),
        KIND_READ_REPLY => {
            Ok(Body::ReadReply { incarnation: r.u64()?, round: r.u64()?, high: Slot(r.u64()?) })
        }
        KIND_RTT_PROBE => {
            let (incarnation, sent, commit) = (r.u64()?, r.u64()?, r.u64()?);
            let n = r.checked_u32_count(12)?;
            let table = (0..n).map(|_| Ok((NodeId(r.u32()?), r.u64()?))).collect::<Result<Vec<_>, _>>()?;
            Ok(Body::RttProbe { incarnation, sent, commit, table })
        }
        KIND_RTT_REPLY => Ok(Body::RttReply { incarnation: r.u64()?, sent: r.u64()? }),
        KIND_DATA => {
            let id = r.data_id()?;
            let bytes = r.value_bounded(max_val)?;
            if bytes.is_empty() {
                return Err(DecodeError::BadTag);
            }
            Ok(Body::Data { id, bytes })
        }
        KIND_FETCH => {
            let slot = Slot(r.u64()?);
            let n = r.checked_u32_count(DATA_ID_LEN)?;
            let ids = (0..n).map(|_| r.data_id()).collect::<Result<Vec<_>, _>>()?;
            Ok(Body::Fetch { slot, ids })
        }
        _ => Err(DecodeError::UnknownKind),
    }
}

fn is_coalesce_eligible(frame: &Frame) -> bool {
    if !frame.tail().is_empty() || frame.len() > COALESCE_MAX_FRAME_BYTES {
        return false;
    }
    let head = frame.head();
    head.len() >= HEADER_LEN
        && head[0..2] == MAGIC
        && head[2] == WIRE_VERSION
        && (head[3] & (FLAG_HAS_EXT | CRITICAL_MASK)) == 0
        && u16::from_le_bytes([head[48], head[49]]) == 1
}

fn build_coalesced(mut group: Vec<Outbound>) -> Outbound {
    if group.len() == 1 {
        return group.swap_remove(0);
    }
    let (first, last) = (&group[0], &group[group.len() - 1]);
    let to = first.to;
    let total_len = HEADER_LEN + group.iter().map(|o| o.frame.len() - HEADER_LEN).sum::<usize>();
    let mut out = Vec::with_capacity(total_len);
    out.put_slice(&MAGIC);
    out.put_u8(WIRE_VERSION);
    out.put_u8(first.class().encode_wire_bits());
    out.put_u32_le(0);
    out.put_slice(&first.frame.head()[8..28]);
    out.put_u32_le(to.0);
    out.put_slice(&last.frame.head()[32..48]);
    out.put_u16_le(group.len() as u16);
    group.iter().for_each(|o| out.put_slice(&o.frame.head()[HEADER_LEN..]));
    seal_wire_crc(&mut out, &[]);
    Outbound { to, frame: Frame::from_bytes(Bytes::from(out)) }
}

struct OpenGroup {
    key: (NodeId, u8),
    slot_idx: usize,
    total_bytes: usize,
    items: Vec<Outbound>,
}

/// Returns `true` if `items` contains at least two eligible frames in a contiguous run for
/// the same `(to, class, sender, commit_index, incarnation)` that may coalesce without crossing
/// another outbound class to the same peer. Zero heap allocations.
#[inline]
pub(crate) fn has_coalesce_pair(items: &[Outbound]) -> bool {
    for i in 0..items.len().saturating_sub(1) {
        let to = items[i].to;
        let mut info = None;
        for item_j in &items[i + 1..] {
            if item_j.to != to {
                continue;
            }
            let (c, sender, commit_inc) = match info {
                Some(v) => v,
                None if !is_coalesce_eligible(&items[i].frame) => break,
                None => *info.insert((
                    items[i].class().encode_wire_bits(),
                    &items[i].frame.head()[8..28],
                    &items[i].frame.head()[32..48],
                )),
            };
            if item_j.class().encode_wire_bits() != c || !is_coalesce_eligible(&item_j.frame) {
                break;
            }
            if &item_j.frame.head()[8..28] == sender && &item_j.frame.head()[32..48] == commit_inc {
                return true;
            }
        }
    }
    false
}

/// Coalesces small unextended single-message Wire v5 [`Outbound`] frames per `(to, class)`
/// while flushing any open group for `to` of another class so consensus never overtakes bulk.
pub(crate) fn coalesce_outbound(items: Vec<Outbound>, max_packet_bytes: usize) -> Vec<Outbound> {
    if !has_coalesce_pair(&items) {
        return items;
    }
    let max_bytes = max_packet_bytes.min(COALESCE_MAX_PACKET_BYTES);
    let mut slots: Vec<Option<Outbound>> = Vec::with_capacity(items.len());
    let mut groups: Vec<OpenGroup> = Vec::new();

    for item in items {
        let item_class = item.class().encode_wire_bits();
        if let Some(other_pos) = groups.iter().position(|g| g.key.0 == item.to && g.key.1 != item_class) {
            let g = groups.swap_remove(other_pos);
            slots[g.slot_idx] = Some(build_coalesced(g.items));
        }
        let key = (item.to, item_class);
        let open_pos = groups.iter().position(|g| g.key == key);
        if is_coalesce_eligible(&item.frame) {
            if let Some(pos) = open_pos {
                let g = &mut groups[pos];
                let same_sender_commit_inc = g.items[0].frame.head()[8..28] == item.frame.head()[8..28]
                    && g.items[0].frame.head()[32..48] == item.frame.head()[32..48];
                let sub_len = item.frame.len() - HEADER_LEN;
                if same_sender_commit_inc
                    && g.items.len() < MAX_BATCH_MESSAGES
                    && g.total_bytes + sub_len <= max_bytes
                {
                    g.total_bytes += sub_len;
                    g.items.push(item);
                    continue;
                }
                let g = groups.swap_remove(pos);
                slots[g.slot_idx] = Some(build_coalesced(g.items));
            }
            let slot_idx = slots.len();
            slots.push(None);
            groups.push(OpenGroup { key, slot_idx, total_bytes: item.frame.len(), items: alloc::vec![item] });
        } else {
            if let Some(pos) = open_pos {
                let g = groups.swap_remove(pos);
                slots[g.slot_idx] = Some(build_coalesced(g.items));
            }
            slots.push(Some(item));
        }
    }

    for g in groups {
        slots[g.slot_idx] = Some(build_coalesced(g.items));
    }
    slots.into_iter().flatten().collect()
}
