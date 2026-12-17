use super::*;
use crate::proposal::tests::prop;

fn data_id() -> DataId {
    DataId { origin: NodeId(3), incarnation: 4, seq: 5 }
}

fn genesis_meta() -> GenesisMeta {
    GenesisMeta {
        replica_id: NodeId(1),
        cluster_id: [0x42; 16],
        max_batch_bytes: 1 << 20,
        max_message_bytes: 16 << 20,
        leaders: alloc::vec![NodeId(0), NodeId(1), NodeId(2)],
    }
}

fn samples() -> [Record; 8] {
    let v = prop(9, 1, 0);
    [
        Record::Incarnation(3),
        Record::Recorder {
            slot: Slot(3),
            reg: Register { step: 5, first: Some(v.clone()), agg: Some(prop(10, 2, 0)), prev_agg: Some(v) },
        },
        Record::Recorder {
            slot: Slot(9),
            reg: Register { step: 6, first: Some(prop(4, 1, 0)), agg: Some(prop(8, 2, 1)), prev_agg: None },
        },
        Record::Reservation { through: Slot(40) },
        Record::Decided { slot: Slot(9), proposal: prop(8, 2, 1) },
        Record::Compacted { through: Slot(7), was_member: true, core_state: Bytes::from_static(b"state") },
        Record::Data { id: data_id(), bytes: Bytes::from_static(b"batch") },
        Record::Genesis(genesis_meta()),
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
    assert_eq!(Record::decode(&data.to_bytes()), Ok(Record::Data { id: data_id(), bytes: payload.clone() }));

    let mut p = prop(8, 2, 1);
    p.value = payload.clone();
    let decided = Record::Decided { slot: Slot(9), proposal: p.clone() }.encode();
    assert_eq!(decided.head().len(), 53);
    assert_eq!(decided.tail().as_ptr(), payload.as_ptr());
    assert_eq!(Record::decode(&decided.to_bytes()), Ok(Record::Decided { slot: Slot(9), proposal: p }));

    let compacted =
        Record::Compacted { through: Slot(7), was_member: false, core_state: payload.clone() }.encode();
    assert_eq!(compacted.head().len(), 26);
    assert_eq!(compacted.tail().as_ptr(), payload.as_ptr());
    assert_eq!(
        Record::decode(&compacted.to_bytes()),
        Ok(Record::Compacted { through: Slot(7), was_member: false, core_state: payload })
    );
}

#[test]
fn compacted_invalid_was_member_tag_and_genesis_invalid_leaders_are_rejected() {
    let mut bad_comp = 7u64.to_le_bytes().to_vec();
    bad_comp.push(2); // invalid bool byte
    bad_comp.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        Record::decode(&Bytes::from(seal_v4(0, KIND_COMPACTED, &bad_comp, None))),
        Err(DecodeError::BadTag)
    );

    // Empty leaders list
    let mut empty_gen = Vec::new();
    empty_gen.extend_from_slice(&0u32.to_le_bytes());
    empty_gen.extend_from_slice(&[1u8; 16]);
    empty_gen.extend_from_slice(&1024u32.to_le_bytes());
    empty_gen.extend_from_slice(&4096u32.to_le_bytes());
    empty_gen.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        Record::decode(&Bytes::from(seal_v4(0, KIND_GENESIS, &empty_gen, None))),
        Err(DecodeError::BadTag)
    );

    // Duplicate leaders
    let mut dup_gen = empty_gen[..28].to_vec();
    dup_gen.extend_from_slice(&2u32.to_le_bytes());
    dup_gen.extend_from_slice(&1u32.to_le_bytes());
    dup_gen.extend_from_slice(&1u32.to_le_bytes());
    assert_eq!(
        Record::decode(&Bytes::from(seal_v4(0, KIND_GENESIS, &dup_gen, None))),
        Err(DecodeError::BadTag)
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
            key: crate::proposal::ValueKey { origin: NodeId(origin), incarnation: 1, seq: 0 },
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
    let reg = Register { step: 4, first: Some(v.clone()), agg: Some(v.clone()), prev_agg: Some(v.clone()) };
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
