//! Durable record format v4 (spec §4): what a replica asks the caller to persist.
//!
//! Header-CRC layout: `"QR"`, version 4, flags, CRC-32C covering `[0..4] ++ [8..]`, kind,
//! `body_len`, `body`, and optional header extension. `Data`, `Decided`, and `Compacted`
//! emit 2-segment [`Frame`]s without copying their payloads.

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use crate::batch::DataId;
use crate::codec::{put_data_id, put_head, put_opt_proposal, put_value};
use crate::crc::{crc32c, crc32c_append, crc32c_append2, crc32c_combine};
use crate::frame::Frame;
use crate::proposal::Proposal;
use crate::recorder::Register;
use crate::types::Slot;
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

// Field tags of `KIND_RECORDER` beyond the codec's nil/present.
const SAME_AS_FIRST: u8 = 3;
const SAME_AS_AGG: u8 = 4;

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
    Compacted { through: Slot, core_state: Bytes },
    /// A data batch's content, written ahead of the first record that references it.
    Data { id: DataId, bytes: Bytes },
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
            Record::Compacted { through, core_state } => {
                Self::finish(KIND_COMPACTED, 12, Some(core_state.clone()), |out| {
                    out.put_u64_le(through.0);
                    out.put_u32_le(core_state.len() as u32);
                })
            }
            Record::Data { id, bytes } => Self::finish(KIND_DATA, 24, Some(bytes.clone()), |out| {
                put_data_id(out, *id);
                out.put_u32_le(bytes.len() as u32);
            }),
        }
    }

    pub fn encode_data_with_crc(id: DataId, bytes: Bytes, bytes_crc: u32) -> Frame {
        let mut out = Vec::with_capacity(HEADER_LEN + 24);
        out.put_slice(&MAGIC);
        out.put_u8(FORMAT_VERSION);
        out.put_u8(0);
        out.put_u32_le(0);
        out.put_u8(KIND_DATA);
        out.put_u32_le((24 + bytes.len()) as u32);
        put_data_id(&mut out, id);
        out.put_u32_le(bytes.len() as u32);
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
            out.put_u32_le(proposal.value.len() as u32);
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
        let body_len = ((out.len() - HEADER_LEN) + tail_len) as u32;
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
            KIND_COMPACTED => Record::Compacted { through: Slot(body_r.u64()?), core_state: body_r.value()? },
            KIND_DATA => Record::Data { id: body_r.data_id()?, bytes: body_r.value()? },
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proposal::tests::prop;

    fn data_id() -> DataId {
        DataId { origin: crate::types::NodeId(3), incarnation: 4, seq: 5 }
    }

    fn samples() -> [Record; 7] {
        let v = prop(9, 1, 0);
        [
            Record::Incarnation(3),
            Record::Recorder {
                slot: Slot(3),
                reg: Register {
                    step: 5,
                    first: Some(v.clone()),
                    agg: Some(prop(10, 2, 0)),
                    prev_agg: Some(v),
                },
            },
            Record::Recorder {
                slot: Slot(9),
                reg: Register {
                    step: 6,
                    first: Some(prop(4, 1, 0)),
                    agg: Some(prop(8, 2, 1)),
                    prev_agg: None,
                },
            },
            Record::Reservation { through: Slot(40) },
            Record::Decided { slot: Slot(9), proposal: prop(8, 2, 1) },
            Record::Compacted { through: Slot(7), core_state: Bytes::from_static(b"state") },
            Record::Data { id: data_id(), bytes: Bytes::from_static(b"batch") },
        ]
    }

    fn seal_v4(flags: u8, kind: u8, body: &[u8], ext: Option<&[u8]>) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&MAGIC);
        out.push(FORMAT_VERSION);
        out.push(flags);
        out.extend_from_slice(&[0u8; 4]);
        out.push(kind);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(body);
        if let Some(ext_bytes) = ext {
            out.extend_from_slice(&(ext_bytes.len() as u16).to_le_bytes());
            out.extend_from_slice(ext_bytes);
        }
        let crc = crc32c_append(crc32c(&out[0..4]), &out[8..]);
        out[4..8].copy_from_slice(&crc.to_le_bytes());
        out
    }

    #[test]
    fn every_kind_round_trips() {
        assert_eq!(HEADER_PREFIX_CRC_V4, crc32c(&[MAGIC[0], MAGIC[1], FORMAT_VERSION, 0]));
        for rec in samples() {
            assert_eq!(Record::decode(&rec.encode().to_bytes()), Ok(rec));
        }
    }

    #[test]
    fn two_segment_records_share_payload_without_copying() {
        let payload = Bytes::from(alloc::vec![0xAB; 2048]);
        let data = Record::Data { id: data_id(), bytes: payload.clone() }.encode();
        assert_eq!(data.head().len(), 37);
        assert_eq!(data.tail().as_ptr(), payload.as_ptr());
        assert_eq!(
            Record::decode(&data.to_bytes()),
            Ok(Record::Data { id: data_id(), bytes: payload.clone() })
        );

        let mut p = prop(8, 2, 1);
        p.value = payload.clone();
        let decided = Record::Decided { slot: Slot(9), proposal: p.clone() }.encode();
        assert_eq!(decided.head().len(), 53);
        assert_eq!(decided.tail().as_ptr(), payload.as_ptr());
        assert_eq!(Record::decode(&decided.to_bytes()), Ok(Record::Decided { slot: Slot(9), proposal: p }));

        let compacted = Record::Compacted { through: Slot(7), core_state: payload.clone() }.encode();
        assert_eq!(compacted.head().len(), 25);
        assert_eq!(compacted.tail().as_ptr(), payload.as_ptr());
        assert_eq!(
            Record::decode(&compacted.to_bytes()),
            Ok(Record::Compacted { through: Slot(7), core_state: payload })
        );
    }

    #[test]
    fn decided_inlines_small_and_splits_above_threshold() {
        let mut small = prop(8, 2, 1);
        small.value = Bytes::from(alloc::vec![0x11; INLINE_RECORD_MAX_BYTES]);
        let small_frame = Record::Decided { slot: Slot(9), proposal: small.clone() }.encode();
        assert!(small_frame.tail().is_empty());
        assert_eq!(
            Record::decode(&small_frame.to_bytes()),
            Ok(Record::Decided { slot: Slot(9), proposal: small })
        );

        let mut large = prop(8, 2, 1);
        large.value = Bytes::from(alloc::vec![0x22; INLINE_RECORD_MAX_BYTES + 1]);
        let large_frame = Record::Decided { slot: Slot(9), proposal: large.clone() }.encode();
        assert_eq!(large_frame.tail().as_ptr(), large.value.as_ptr());
        assert_eq!(
            Record::decode(&large_frame.to_bytes()),
            Ok(Record::Decided { slot: Slot(9), proposal: large })
        );
    }

    proptest::proptest! {
        #[test]
        fn every_register_round_trips(
            fields in proptest::collection::vec(proptest::option::of((1u64..3, 1u32..3, 0u8..2)), 3),
            step in 0u32..100,
        ) {
            let p = |f: Option<(u64, u32, u8)>| f.map(|(prio, origin, v)| Proposal {
                priority: prio,
                key: crate::proposal::ValueKey { origin: crate::types::NodeId(origin), incarnation: 1, seq: 0 },
                value: Bytes::from(alloc::vec![v]),
            });
            let reg = Register { step, first: p(fields[0]), agg: p(fields[1]), prev_agg: p(fields[2]) };
            let rec = Record::Recorder { slot: Slot(1), reg };
            proptest::prop_assert_eq!(Record::decode(&rec.encode().to_bytes()), Ok(rec));
        }
    }

    #[test]
    fn fast_path_registers_store_their_value_once() {
        let v = prop(9, 1, 0);
        let reg =
            Register { step: 4, first: Some(v.clone()), agg: Some(v.clone()), prev_agg: Some(v.clone()) };
        let rec = Record::Recorder { slot: Slot(3), reg };
        let bytes = rec.encode().to_bytes();
        assert_eq!(Record::decode(&bytes), Ok(rec));
        let single = Record::Decided { slot: Slot(3), proposal: v }.encode().to_bytes();
        assert_eq!(bytes.len(), single.len() + 4 + 1 + 1 + 1, "step, one present tag, two references");
    }

    #[test]
    fn an_earlier_recorder_encoding_is_rejected() {
        let mut body = Vec::new();
        body.extend_from_slice(&9u64.to_le_bytes());
        body.extend_from_slice(&6u32.to_le_bytes());
        body.extend_from_slice(&[0, 0, 0]);
        let old = seal_v4(0, 2, &body, None);
        assert_eq!(Record::decode(&Bytes::from(old)), Err(DecodeError::UnknownKind));
    }

    #[test]
    fn a_reference_to_an_absent_field_is_rejected() {
        let mut body = Vec::new();
        body.extend_from_slice(&9u64.to_le_bytes());
        body.extend_from_slice(&6u32.to_le_bytes());
        body.extend_from_slice(&[0, SAME_AS_FIRST, 0]);
        let bad = seal_v4(0, KIND_RECORDER, &body, None);
        assert_eq!(Record::decode(&Bytes::from(bad)), Err(DecodeError::BadTag));
    }

    #[test]
    fn incarnation_and_data_match_golden_bytes_v4() {
        let expected_inc = seal_v4(0, KIND_INCARNATION, &3u64.to_le_bytes(), None);
        assert_eq!(Record::Incarnation(3).encode().to_bytes().as_ref(), expected_inc.as_slice());

        let id = [3u32.to_le_bytes().as_slice(), &4u64.to_le_bytes(), &5u64.to_le_bytes()].concat();
        let value = [2u32.to_le_bytes().as_slice(), b"hi"].concat();
        let expected_data = seal_v4(0, KIND_DATA, &[id, value].concat(), None);
        let rec = Record::Data { id: data_id(), bytes: Bytes::from_static(b"hi") };
        assert_eq!(rec.encode().to_bytes().as_ref(), expected_data.as_slice());
    }

    #[test]
    fn extensions_and_trailing_body_bytes_are_skipped_and_critical_flags_rejected() {
        let mut body = 3u64.to_le_bytes().to_vec();
        body.extend_from_slice(b"minor-extra");
        let with_ext = seal_v4(FLAG_HAS_EXT, KIND_INCARNATION, &body, Some(b"ext"));
        assert_eq!(Record::decode(&Bytes::from(with_ext)), Ok(Record::Incarnation(3)));

        let critical = seal_v4(0x10, KIND_INCARNATION, &3u64.to_le_bytes(), None);
        assert_eq!(Record::decode(&Bytes::from(critical)), Err(DecodeError::BadTag));
    }

    #[test]
    fn previous_formats_are_refused() {
        for v in [1u8, 2u8, 3u8] {
            let mut old = seal_v4(0, KIND_INCARNATION, &3u64.to_le_bytes(), None);
            old[2] = v;
            assert_eq!(Record::decode(&Bytes::from(old)), Err(DecodeError::BadVersion));
        }
    }

    #[test]
    fn any_flipped_bit_is_detected() {
        for rec in samples() {
            let bytes = rec.encode().to_bytes().to_vec();
            for i in 0..bytes.len() * 8 {
                let mut v = bytes.clone();
                v[i / 8] ^= 1 << (i % 8);
                let err = Record::decode(&Bytes::from(v)).unwrap_err();
                if i / 8 == 3 {
                    assert_eq!(err, DecodeError::BadChecksum, "flags bit {i} must fail CRC first");
                }
            }
        }
    }

    #[test]
    fn torn_record_is_rejected() {
        let bytes = samples()[1].encode().to_bytes();
        for len in 0..bytes.len() {
            assert!(Record::decode(&bytes.slice(..len)).is_err());
        }
    }

    #[test]
    fn exact_header_len_fails_checksum_not_truncated() {
        let buf = Bytes::from_static(b"QR\x04\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00");
        assert_eq!(buf.len(), HEADER_LEN);
        assert_eq!(Record::decode(&buf), Err(DecodeError::BadChecksum));
    }

    #[test]
    fn decode_never_panics() {
        bolero::check!().for_each(|input: &[u8]| {
            let _ = Record::decode(&Bytes::copy_from_slice(input));
        });
    }
}
