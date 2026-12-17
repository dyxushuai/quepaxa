//! Durable record format v4 (spec §4): what a replica asks the caller to persist.
//!
//! Header-CRC layout: `"QR"`, version 4, flags, CRC-32C covering `[0..4] ++ [8..]`, kind,
//! `body_len`, `body`, and optional header extension. `Data`, `Decided`, and `Compacted`
//! emit 2-segment [`Frame`]s without copying their payloads.

#[cfg(test)]
mod tests;

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use crate::batch::DataId;
use crate::codec::{put_data_id, put_head, put_opt_proposal, put_value};
use crate::crc::{crc32c, crc32c_append, crc32c_append2, crc32c_combine};
use crate::frame::Frame;
use crate::proposal::Proposal;
use crate::recorder::Register;
use crate::schedule::MAX_MEMBERS;
use crate::types::{NodeId, Slot};
use crate::wire::{DecodeError, Reader};

const MAGIC: [u8; 2] = *b"QR";
const FORMAT_VERSION: u8 = 4;
const HEADER_LEN: usize = 13;
/// Precomputed CRC-32C of `[b'Q', b'R', FORMAT_VERSION, 0]`, avoiding a second CRC dispatch
/// on the `flags == 0` fast path.
const HEADER_PREFIX_CRC_V4: u32 = 0x61C2_C127;
/// Payloads up to this size inline into one segment for `Record::Decided`, avoiding extra
/// `Bytes` cloning/dropping and 2-segment CRC passes on the commit hot path.
const INLINE_RECORD_MAX_BYTES: usize = 1024;

const FLAG_HAS_EXT: u8 = 0x01;
const CRITICAL_MASK: u8 = 0xF0;

const KIND_INCARNATION: u8 = 1;
const KIND_RESERVATION: u8 = 3;
const KIND_DECIDED: u8 = 4;
const KIND_COMPACTED: u8 = 5;
/// A recorder register whose `agg` and `prev_agg` may refer to an earlier field instead of
/// repeating its value (on the fast path `agg` is `first`). Kind 2 was an earlier encoding.
const KIND_RECORDER: u8 = 6;
const KIND_DATA: u8 = 7;
/// Immutable replica and cluster genesis identity persisted on bootstrap and in every checkpoint.
const KIND_GENESIS: u8 = 8;

// Field tags of `KIND_RECORDER` beyond the codec's nil/present.
const SAME_AS_FIRST: u8 = 3;
const SAME_AS_AGG: u8 = 4;

/// Immutable replica and cluster identity bound to a durable log at genesis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GenesisMeta {
    pub replica_id: NodeId,
    pub cluster_id: [u8; 16],
    pub max_batch_bytes: u32,
    pub max_message_bytes: u32,
    /// Canonical initial leader order (`Config::leaders`), which also uniquely encodes the
    /// initial member set.
    pub leaders: Vec<NodeId>,
}

impl GenesisMeta {
    /// Whether `self` and `other` match in every immutable field except the permutation of
    /// `leaders` (same member set, different preferred leader order).
    pub(crate) fn differs_only_in_leader_order(&self, other: &Self) -> bool {
        if self.replica_id != other.replica_id
            || self.cluster_id != other.cluster_id
            || self.max_batch_bytes != other.max_batch_bytes
            || self.max_message_bytes != other.max_message_bytes
            || self.leaders.len() != other.leaders.len()
        {
            return false;
        }
        let mut a = self.leaders.clone();
        let mut b = other.leaders.clone();
        a.sort_unstable();
        b.sort_unstable();
        a == b && self.leaders != other.leaders
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Record {
    /// Written first on every start; the new incarnation is the highest seen plus one.
    Incarnation(u64),
    /// A recorder register after a change.
    Recorder { slot: Slot, reg: Register },
    /// The leader may use the top priority for slots up to `through` in this incarnation.
    Reservation { through: Slot },
    /// A slot's decided value.
    Decided { slot: Slot, proposal: Proposal },
    /// Every slot up to `through` is covered by an application snapshot carrying `core_state`.
    /// `was_member` is strictly replica-local sticky retirement state (not transferred in `CoreState`).
    Compacted { through: Slot, was_member: bool, core_state: Bytes },
    /// A data batch's content, written ahead of the first record that references it.
    Data { id: DataId, bytes: Bytes },
    /// Immutable replica and cluster identity verified on every restart.
    Genesis(GenesisMeta),
}

#[inline]
fn checked_u32(len: usize, field: &'static str) -> u32 {
    debug_assert!(u32::try_from(len).is_ok(), "durable {field} length {len} exceeds u32::MAX");
    u32::try_from(len).unwrap_or(u32::MAX)
}

impl Record {
    pub fn encode(&self) -> Frame {
        match self {
            Record::Recorder { slot, reg } => Self::encode_recorder(*slot, reg),
            Record::Decided { slot, proposal } => Self::encode_decided(*slot, proposal),
            Record::Incarnation(n) => Self::finish(KIND_INCARNATION, 8, None, |out| {
                out.put_u64_le(*n);
            }),
            Record::Reservation { through } => Self::finish(KIND_RESERVATION, 8, None, |out| {
                out.put_u64_le(through.0);
            }),
            Record::Compacted { through, was_member, core_state } => {
                Self::finish(KIND_COMPACTED, 13, Some(core_state.clone()), |out| {
                    out.put_u64_le(through.0);
                    out.put_u8(u8::from(*was_member));
                    out.put_u32_le(checked_u32(core_state.len(), "core_state"));
                })
            }
            Record::Data { id, bytes } => Self::finish(KIND_DATA, 24, Some(bytes.clone()), |out| {
                put_data_id(out, *id);
                out.put_u32_le(checked_u32(bytes.len(), "data"));
            }),
            Record::Genesis(meta) => {
                let body_cap = 32usize.saturating_add(meta.leaders.len().saturating_mul(4));
                Self::finish(KIND_GENESIS, body_cap, None, |out| {
                    out.put_u32_le(meta.replica_id.0);
                    out.put_slice(&meta.cluster_id);
                    out.put_u32_le(meta.max_batch_bytes);
                    out.put_u32_le(meta.max_message_bytes);
                    out.put_u32_le(checked_u32(meta.leaders.len(), "genesis leaders"));
                    for n in &meta.leaders {
                        out.put_u32_le(n.0);
                    }
                })
            }
        }
    }

    pub fn encode_data_with_crc(id: DataId, bytes: Bytes, bytes_crc: u32) -> Frame {
        let mut out = Vec::with_capacity(HEADER_LEN + 24);
        out.put_slice(&MAGIC);
        out.put_u8(FORMAT_VERSION);
        out.put_u8(0);
        out.put_u32_le(0);
        out.put_u8(KIND_DATA);
        let body_len = checked_u32(24usize.saturating_add(bytes.len()), "data body");
        out.put_u32_le(body_len);
        put_data_id(&mut out, id);
        out.put_u32_le(checked_u32(bytes.len(), "data"));
        debug_assert_eq!(out.len(), out.capacity());
        let head_crc = crc32c_append(HEADER_PREFIX_CRC_V4, &out[8..]);
        let crc = crc32c_combine(head_crc, bytes_crc, bytes.len());
        debug_assert_eq!(crc, crc32c_append2(HEADER_PREFIX_CRC_V4, &out[8..], &bytes));
        out[4..8].copy_from_slice(&crc.to_le_bytes());
        Frame::from_parts(Bytes::from(out), bytes)
    }

    pub fn encode_recorder(slot: Slot, reg: &Register) -> Frame {
        let (first, agg, prev_agg) = (reg.first.as_ref(), reg.agg.as_ref(), reg.prev_agg.as_ref());
        let body_cap = 12 + opt_len(first) + shared_len(agg, &[first]) + shared_len(prev_agg, &[first, agg]);
        Self::finish(KIND_RECORDER, body_cap, None, |out| {
            out.put_u64_le(slot.0);
            out.put_u32_le(reg.step);
            put_opt_proposal(out, first);
            put_shared(out, agg, &[(SAME_AS_FIRST, first)]);
            put_shared(out, prev_agg, &[(SAME_AS_FIRST, first), (SAME_AS_AGG, agg)]);
        })
    }

    pub fn encode_decided(slot: Slot, proposal: &Proposal) -> Frame {
        if proposal.value.len() <= INLINE_RECORD_MAX_BYTES {
            return Self::finish(KIND_DECIDED, 40 + proposal.value.len(), None, |out| {
                out.put_u64_le(slot.0);
                put_head(out, proposal.priority, proposal.key);
                put_value(out, &proposal.value);
            });
        }
        Self::finish(KIND_DECIDED, 40, Some(proposal.value.clone()), |out| {
            out.put_u64_le(slot.0);
            put_head(out, proposal.priority, proposal.key);
            out.put_u32_le(checked_u32(proposal.value.len(), "decided value"));
        })
    }

    #[inline]
    fn finish(
        kind: u8,
        head_body_cap: usize,
        tail: Option<Bytes>,
        write_head_body: impl FnOnce(&mut Vec<u8>),
    ) -> Frame {
        let mut out = Vec::with_capacity(HEADER_LEN + head_body_cap);
        out.put_slice(&MAGIC);
        out.put_u8(FORMAT_VERSION);
        out.put_u8(0); // flags
        out.put_u32_le(0); // crc32c placeholder
        out.put_u8(kind);
        out.put_u32_le(0); // body_len placeholder
        write_head_body(&mut out);
        debug_assert_eq!(out.len(), out.capacity());
        let tail_len = tail.as_ref().map_or(0, Bytes::len);
        let total_body = (out.len() - HEADER_LEN).saturating_add(tail_len);
        let body_len = checked_u32(total_body, "record body");
        out[9..13].copy_from_slice(&body_len.to_le_bytes());
        let crc = match &tail {
            Some(t) => crc32c_append2(HEADER_PREFIX_CRC_V4, &out[8..], t),
            None => crc32c_append(HEADER_PREFIX_CRC_V4, &out[8..]),
        };
        out[4..8].copy_from_slice(&crc.to_le_bytes());
        match tail {
            Some(t) => Frame::from_parts(Bytes::from(out), t),
            None => Frame::from_bytes(Bytes::from(out)),
        }
    }

    pub fn decode(buf: &Bytes) -> Result<Self, DecodeError> {
        if buf.len() < HEADER_LEN {
            return Err(DecodeError::Truncated);
        }
        if buf[0..2] != MAGIC {
            return Err(DecodeError::BadMagic);
        }
        if buf[2] != FORMAT_VERSION {
            return Err(DecodeError::BadVersion);
        }
        let flags = buf[3];
        let expected_crc = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let prefix_crc = if flags == 0 { HEADER_PREFIX_CRC_V4 } else { crc32c(&buf[0..4]) };
        let actual_crc = crc32c_append(prefix_crc, &buf[8..]);
        if actual_crc != expected_crc {
            return Err(DecodeError::BadChecksum);
        }
        if flags & CRITICAL_MASK != 0 {
            return Err(DecodeError::BadTag);
        }
        let kind = buf[8];
        let body_len = u32::from_le_bytes([buf[9], buf[10], buf[11], buf[12]]) as usize;
        let mut r = Reader::new(buf);
        r.take(HEADER_LEN)?;
        let mut body_r = r.sub_reader(body_len)?;
        let rec = match kind {
            KIND_INCARNATION => Record::Incarnation(body_r.u64()?),
            KIND_RECORDER => {
                let slot = Slot(body_r.u64()?);
                let step = body_r.u32()?;
                let first = body_r.opt_proposal()?;
                let agg = shared(&mut body_r, &[(SAME_AS_FIRST, &first)])?;
                let prev_agg = shared(&mut body_r, &[(SAME_AS_FIRST, &first), (SAME_AS_AGG, &agg)])?;
                Record::Recorder { slot, reg: Register { step, first, agg, prev_agg } }
            }
            KIND_RESERVATION => Record::Reservation { through: Slot(body_r.u64()?) },
            KIND_DECIDED => Record::Decided { slot: Slot(body_r.u64()?), proposal: body_r.proposal()? },
            KIND_COMPACTED => {
                let through = Slot(body_r.u64()?);
                let was_member = match body_r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(DecodeError::BadTag),
                };
                Record::Compacted { through, was_member, core_state: body_r.value()? }
            }
            KIND_DATA => Record::Data { id: body_r.data_id()?, bytes: body_r.value()? },
            KIND_GENESIS => Record::Genesis(decode_genesis(&mut body_r)?),
            _ => return Err(DecodeError::UnknownKind),
        };
        if flags & FLAG_HAS_EXT != 0 {
            let ext_len = r.u16()? as usize;
            r.take(ext_len)?;
        }
        r.finish()?;
        Ok(rec)
    }
}

fn decode_genesis(r: &mut Reader<'_>) -> Result<GenesisMeta, DecodeError> {
    let replica_id = NodeId(r.u32()?);
    let mut cluster_id = [0u8; 16];
    cluster_id.copy_from_slice(r.take(16)?);
    let max_batch_bytes = r.u32()?;
    let max_message_bytes = r.u32()?;
    let n = r.u32()? as usize;
    if n == 0 || n > MAX_MEMBERS {
        return Err(DecodeError::BadTag);
    }
    r.checked_count(n, 4)?;
    let mut leaders = Vec::with_capacity(n);
    for _ in 0..n {
        let id = NodeId(r.u32()?);
        if leaders.contains(&id) {
            return Err(DecodeError::BadTag);
        }
        leaders.push(id);
    }
    Ok(GenesisMeta { replica_id, cluster_id, max_batch_bytes, max_message_bytes, leaders })
}

fn opt_len(p: Option<&Proposal>) -> usize {
    p.map_or(1, |p| 33 + p.value.len())
}

fn same_proposal(a: &Proposal, b: &Proposal) -> bool {
    a.priority == b.priority && a.key == b.key && a.value == b.value
}

fn shared_len(p: Option<&Proposal>, earlier: &[Option<&Proposal>]) -> usize {
    match p {
        Some(p) if earlier.iter().flatten().any(|e| same_proposal(e, p)) => 1,
        other => opt_len(other),
    }
}

/// Writes `p` as a tag naming an identical earlier field, or in full.
fn put_shared(out: &mut Vec<u8>, p: Option<&Proposal>, earlier: &[(u8, Option<&Proposal>)]) {
    match p.and_then(|p| earlier.iter().find(|(_, e)| e.is_some_and(|e| same_proposal(e, p)))) {
        Some((tag, _)) => out.put_u8(*tag),
        None => put_opt_proposal(out, p),
    }
}

fn shared(r: &mut Reader<'_>, earlier: &[(u8, &Option<Proposal>)]) -> Result<Option<Proposal>, DecodeError> {
    let tag = r.peek_u8()?;
    match earlier.iter().find(|(t, _)| *t == tag) {
        Some((_, Some(p))) => {
            r.u8()?;
            Ok(Some(p.clone()))
        }
        Some((_, None)) => Err(DecodeError::BadTag),
        None => r.opt_proposal(),
    }
}
