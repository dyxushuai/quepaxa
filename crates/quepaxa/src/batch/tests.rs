use super::*;
use alloc::vec;

fn entry(o: u32, id: u64, p: &'static [u8]) -> Item {
    let entry =
        Entry { origin: NodeId(o), incarnation: 2, id: ProposalId(id), payload: Bytes::from_static(p) };
    Item { entry, kind: [Kind::App, Kind::Barrier, Kind::Reconfigure][id as usize % 3] }
}

#[test]
fn empty_batch_is_four_zero_bytes() {
    assert_eq!(encode(&[]).to_vec(), vec![0, 0, 0, 0]);
}

#[test]
fn batch_round_trips() {
    let es = vec![entry(1, 7, b"put a"), entry(3, 9, b"")];
    assert_eq!(decode(&encode(&es)), Ok(es));
}

#[test]
fn builder_fills_batches_exactly_up_to_the_limit() {
    let item = entry(1, 7, b"put a");
    let max = encode(&[item.clone(), item.clone()]).len();
    assert!(fits_alone(&item, max) && !fits_alone(&item, encode(core::slice::from_ref(&item)).len() - 1));
    let mut b = Builder::new(max);
    for _ in 0..2 {
        assert!(b.fits(&item));
        b.push(item.clone());
    }
    assert!(!b.fits(&item));
    assert_eq!(encode(&b.take()).len(), max);
    assert!(b.is_empty() && b.fits(&item));
}

#[test]
fn builder_takes_one_oversized_item() {
    assert!(Builder::new(1).fits(&entry(1, 7, b"put a")));
}

#[test]
fn changes_come_only_from_batches_that_decode() {
    let es = vec![entry(1, 2, b"\x01\0\0\0\x05\0\0\0"), entry(1, 3, b"")];
    let good = encode(&es);
    assert_eq!(changes(&good).len(), 1);
    // The same batch with an unknown kind in its last entry is corrupt as a whole.
    let mut bad = good.to_vec();
    let at = bad.len() - 4 - 1;
    bad[at] = 9;
    let bad = Bytes::from(bad);
    assert!(decode(&bad).is_err());
    assert!(changes(&bad).is_empty());
}

#[test]
fn the_largest_id_is_rejected() {
    let ok = encode(&[entry(1, u64::MAX - 1, b"\x01\0\0\0\x05\0\0\0")]);
    assert!(decode(&ok).is_ok());
    assert_eq!(changes(&ok).len(), 1);
    let mut bad = ok.to_vec();
    // The id follows the entry count (4 bytes), origin (4) and incarnation (8).
    bad[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    let bad = Bytes::from(bad);
    assert!(decode(&bad).is_err());
    assert!(changes(&bad).is_empty());
}

#[test]
fn huge_entry_count_does_not_preallocate() {
    let buf = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF]);
    assert_eq!(decode(&buf), Err(DecodeError::Truncated));
}

fn reference() -> Ref {
    Ref { id: DataId { origin: NodeId(3), incarnation: 4, seq: 5 }, len: 0x0102, crc: 0xA1B2_C3D4 }
}

fn push_ref(batch: &Bytes, r: Ref) -> Bytes {
    let mut out = batch.to_vec();
    let header = u32::from_le_bytes([out[0], out[1], out[2], out[3]]);
    let updated = (header & HEADER_FLAGS) | HAS_REFS_FLAG | ((header & !HEADER_FLAGS) + 1);
    out[..4].copy_from_slice(&updated.to_le_bytes());
    put_ref(&mut out, r);
    Bytes::from(out)
}

#[test]
fn a_reference_matches_golden_bytes_in_33_bytes() {
    let bytes = push_ref(&encode(&[]), reference());
    let golden = "01000040 03000000 0400000000000000 0500000000000000 03 08000000 02010000 d4c3b2a1";
    let golden: Vec<u8> = golden
        .split(' ')
        .flat_map(|w| (0..w.len()).step_by(2).map(move |i| u8::from_str_radix(&w[i..i + 2], 16).unwrap()))
        .collect();
    assert_eq!(bytes.to_vec(), golden);
    assert_eq!(bytes.len() - HEADER, 33);
}

#[test]
fn missing_header_flags_are_rejected_for_refs_and_changes() {
    let mut bad_ref = encode_pieces(&[Piece::Ref(reference())]).to_vec();
    bad_ref[3] &= !(HAS_REFS_FLAG >> 24) as u8;
    let bad_ref = Bytes::from(bad_ref);
    assert_eq!(decode_pieces(&bad_ref), Err(DecodeError::BadTag));
    assert!(refs(&bad_ref).is_empty());

    let mut bad_chg = encode(&[entry(1, 2, b"\x01\0\0\0\x05\0\0\0")]).to_vec();
    bad_chg[3] &= !(HAS_CHANGES_FLAG >> 24) as u8;
    let bad_chg = Bytes::from(bad_chg);
    assert_eq!(decode_pieces(&bad_chg), Err(DecodeError::BadTag));
    assert!(changes(&bad_chg).is_empty());
}

#[test]
fn references_and_inline_items_round_trip_together() {
    let es = vec![entry(1, 2, b"\x01\0\0\0\x05\0\0\0"), entry(1, 3, b"")];
    let inline = encode(&es);
    assert!(refs(&inline).is_empty());
    let mixed = push_ref(&inline, reference());
    assert_eq!(refs(&mixed), vec![reference()]);
    let pieces = vec![Piece::Entry(es[0].clone()), Piece::Entry(es[1].clone()), Piece::Ref(reference())];
    assert_eq!(encode_pieces(&pieces), mixed);
    assert_eq!(decode_pieces(&mixed), Ok(pieces));
    // Control entries in the same batch remain visible without resolving references.
    assert_eq!(changes(&mixed).len(), 1);
    // Data batch content allows only application entries.
    let app = vec![Item { kind: Kind::App, ..es[0].clone() }];
    assert_eq!(decode_content(&encode(&app)), Ok(app));
    assert_eq!(decode_content(&mixed), Err(DecodeError::BadTag));
    assert_eq!(decode_content(&inline), Err(DecodeError::BadTag));
}

#[test]
fn a_reference_with_a_wrong_payload_is_corrupt() {
    let mut bad = push_ref(&encode(&[]), reference()).to_vec();
    // Its payload length (after count 4, id 20, kind 1) says 7, and one byte is dropped.
    bad[25..29].copy_from_slice(&7u32.to_le_bytes());
    bad.pop();
    let bad = Bytes::from(bad);
    assert_eq!(decode_pieces(&bad), Err(DecodeError::BadTag));
    assert!(refs(&bad).is_empty());
    // Trailing bytes after a good reference make the whole batch corrupt.
    let mut long = push_ref(&encode(&[]), reference()).to_vec();
    long.push(0);
    assert!(refs(&Bytes::from(long)).is_empty());
}

#[test]
fn hedged_batches_round_trip_with_zero_overhead_and_flag_checks_framing() {
    let pieces = vec![
        Piece::Entry(entry(1, 2, b"\x01\0\0\0\x05\0\0\0")),
        Piece::Entry(entry(1, 3, b"put a")),
        Piece::Ref(reference()),
    ];
    let plain = encode_pieces(&pieces);
    let hedged = encode_hedged_pieces(&pieces);
    assert_eq!(hedged.len(), plain.len(), "hedge flag adds no bytes");
    assert!(!is_hedge(&plain));
    assert!(is_hedge(&hedged));
    assert!(is_hedge(&encode_hedged_pieces(&[])));
    assert!(!is_hedge(&encode(&[])));
    assert_eq!(decode_pieces(&hedged), Ok(pieces));
    assert_eq!(refs(&hedged), vec![reference()]);
    assert_eq!(changes(&hedged).len(), 1);
    assert_eq!(decode_expanded(&hedged, |_| Ok(vec![entry(2, 4, b"data")])).map(|v| v.len()), Ok(3));
    // Data batch content rejects the hedge flag.
    let app = vec![Piece::Entry(Item { kind: Kind::App, ..entry(1, 1, b"a") })];
    assert!(decode_content(&encode_hedged_pieces(&app)).is_err());
    // A corrupt batch with bit 31 set is not treated as a hedge.
    let mut corrupt = hedged.to_vec();
    corrupt.push(0);
    assert!(!is_hedge(&Bytes::from(corrupt)));
    assert!(!is_hedge(&Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF])));
    // A cleanly framed hedged batch whose ENTRY_REF payload length != REF_PAYLOAD is invalid.
    let mut bad_ref = encode_hedged_pieces(&[Piece::Ref(reference())]).to_vec();
    bad_ref[25..29].copy_from_slice(&7u32.to_le_bytes());
    bad_ref.truncate(29 + 7);
    let bad_ref = Bytes::from(bad_ref);
    assert_eq!(decode_pieces(&bad_ref), Err(DecodeError::BadTag));
    assert!(!is_hedge(&bad_ref));
}

#[test]
fn decode_never_panics() {
    bolero::check!().for_each(|input: &[u8]| {
        let buf = Bytes::copy_from_slice(input);
        let decoded = decode_pieces(&buf);
        let found = refs(&buf);
        if let Ok(pieces) = &decoded {
            let expected: Vec<Ref> = pieces
                .iter()
                .filter_map(|p| match p {
                    Piece::Ref(r) => Some(*r),
                    Piece::Entry(_) => None,
                })
                .collect();
            assert_eq!(found, expected);
        } else {
            assert!(found.is_empty());
            assert!(!is_hedge(&buf));
        }
        let _ = decode_content(&buf);
        let _ = changes(&buf);
    });
}

fn clear_header_bits(bytes: &Bytes, bits: u32) -> Bytes {
    let mut raw = bytes.to_vec();
    let header = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) & !bits;
    raw[0..4].copy_from_slice(&header.to_le_bytes());
    Bytes::from(raw)
}

#[test]
fn batch_flag_mismatch_and_all_content_keys_rejected() {
    let reconf = Piece::Entry(Item { kind: Kind::Reconfigure, ..entry(1, 2, b"\x01") });
    let rf = Piece::Ref(reference());

    // Valid mixed batch has both HAS_CHANGES_FLAG and HAS_REFS_FLAG set.
    let both = encode_hedged_pieces(&[reconf.clone(), rf]);
    assert!(is_hedge(&both));
    assert_eq!(changes(&both).len(), 1);
    assert_eq!(refs(&both), vec![reference()]);

    // Missing HAS_CHANGES_FLAG with ENTRY_RECONFIGURE present is rejected everywhere.
    let no_chg = clear_header_bits(&both, HAS_CHANGES_FLAG);
    assert!(!is_hedge(&no_chg));
    assert!(refs(&no_chg).is_empty());
    assert!(matches!(decode_expanded(&no_chg, |_| Ok(Vec::new())), Err(DecodeError::BadTag)));

    // Missing HAS_REFS_FLAG with ENTRY_REF present is rejected everywhere.
    let no_ref = clear_header_bits(&both, HAS_REFS_FLAG);
    assert!(changes(&no_ref).is_empty());
    assert!(matches!(decode_expanded(&no_ref, |_| Ok(Vec::new())), Err(DecodeError::BadTag)));

    // Reconfigure-only hedged batch without HAS_CHANGES_FLAG is rejected even when HAS_REFS_FLAG is false.
    let reconf_only_bad = clear_header_bits(&encode_hedged_pieces(&[reconf]), HAS_CHANGES_FLAG);
    assert!(!is_hedge(&reconf_only_bad));
    assert!(matches!(decode_expanded(&reconf_only_bad, |_| Ok(Vec::new())), Err(DecodeError::BadTag)));

    // `all_content_keys` must reject `seq == u64::MAX` (even when ENTRY_APP) and non-ENTRY_APP tags.
    let mut max_seq = encode(&[Item { kind: Kind::App, ..entry(1, 0, b"a") }]).to_vec();
    max_seq[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(!all_content_keys(&Bytes::from(max_seq), |_, _, _| true));
    let barrier = encode(&[Item { kind: Kind::Barrier, ..entry(1, 1, b"") }]);
    assert!(!all_content_keys(&barrier, |_, _, _| true));
}

proptest::proptest! {
    #[test]
    fn piece_builder_first_always_fits_and_bounds_hold(
        max in 0usize..=4096,
        first_is_entry in proptest::bool::ANY,
        first_tag in 0u8..6,
        first_origin in 0u32..16,
        first_inc in 0u64..16,
        first_id in 0u64..1024,
        first_ref_len in 0u32..2048,
        first_ref_crc in 0u32..=u32::MAX,
        second_tag in 0u8..6,
        second_origin in 0u32..16,
        second_inc in 0u64..16,
        second_id in 0u64..1024,
    ) {
        let mk_entry = |tag: u8, origin: u32, inc: u64, seq: u64| {
            let payload: &'static [u8] = match tag % 3 {
                0 => b"",
                1 => b"ab",
                _ => b"payload",
            };
            let kind = match tag % 3 {
                0 => Kind::App,
                1 => Kind::Barrier,
                _ => Kind::Reconfigure,
            };
            Piece::Entry(Item {
                entry: Entry {
                    origin: NodeId(origin),
                    incarnation: inc,
                    id: ProposalId(seq),
                    payload: Bytes::from_static(payload),
                },
                kind,
            })
        };
        let mut builder = PieceBuilder::new(max);
        proptest::prop_assert!(builder.is_empty());

        let p0 = if first_is_entry {
            mk_entry(first_tag, first_origin, first_inc, first_id)
        } else {
            Piece::Ref(Ref {
                id: DataId { origin: NodeId(first_origin), incarnation: first_inc, seq: first_id },
                len: first_ref_len,
                crc: first_ref_crc,
            })
        };
        proptest::prop_assert!(builder.fits(&p0));
        builder.push(p0);
        proptest::prop_assert!(!builder.is_empty());

        let p1 = mk_entry(second_tag, second_origin, second_inc, second_id);
        let w1 = piece_weight(&p1);
        if builder.size().saturating_add(w1) <= max {
            proptest::prop_assert!(builder.fits(&p1));
            builder.push(p1);
        } else {
            proptest::prop_assert!(!builder.fits(&p1));
        }

        let taken = builder.take();
        proptest::prop_assert!(!taken.is_empty() && taken.len() <= 2);
        proptest::prop_assert!(builder.is_empty());
        proptest::prop_assert_eq!(builder.size(), HEADER);
    }

    #[test]
    fn parse_ref_and_hedge_header_invariants(
        len_val in proptest::num::u32::ANY,
        crc_val in proptest::num::u32::ANY,
        origin in proptest::num::u32::ANY,
        incarnation in proptest::num::u64::ANY,
        seq in proptest::num::u64::ANY,
        bad_len in 0usize..8,
        n in 0u32..(1 << 29),
        hedge in proptest::bool::ANY,
        has_refs in proptest::bool::ANY,
        has_changes in proptest::bool::ANY,
    ) {
        let mut ref_bytes = [0u8; 8];
        ref_bytes[..4].copy_from_slice(&len_val.to_le_bytes());
        ref_bytes[4..8].copy_from_slice(&crc_val.to_le_bytes());

        let id = DataId { origin: NodeId(origin), incarnation, seq };
        let parsed = parse_ref(id, &ref_bytes).expect("8-byte ref payload must parse");
        proptest::prop_assert_eq!(parsed, Ref { id, len: len_val, crc: crc_val });
        proptest::prop_assert!(parse_ref(id, &ref_bytes[..bad_len]).is_none());

        let raw = n
            | if hedge { HEDGE_FLAG } else { 0 }
            | if has_refs { HAS_REFS_FLAG } else { 0 }
            | if has_changes { HAS_CHANGES_FLAG } else { 0 };
        proptest::prop_assert_eq!(raw & !HEADER_FLAGS, n);
        proptest::prop_assert_eq!((raw & HEDGE_FLAG) != 0, hedge);
        proptest::prop_assert_eq!((raw & HAS_REFS_FLAG) != 0, has_refs);
        proptest::prop_assert_eq!((raw & HAS_CHANGES_FLAG) != 0, has_changes);

        let buf = Bytes::copy_from_slice(&raw.to_le_bytes());
        let mut reader = crate::wire::Reader::new(&buf);
        let (count, flags) = read_header(&mut reader).expect("4-byte header parses");
        proptest::prop_assert_eq!(count, n as usize);
        proptest::prop_assert_eq!((flags & HEDGE_FLAG) != 0, hedge);
        proptest::prop_assert_eq!((flags & HAS_REFS_FLAG) != 0, has_refs);
        proptest::prop_assert_eq!((flags & HAS_CHANGES_FLAG) != 0, has_changes);
    }
}

#[test]
fn all_content_keys_checks_every_entry_in_data_batch() {
    let encoded = encode(&[
        Item { entry: Entry::new(NodeId(1), 1, ProposalId(0), Bytes::from_static(b"a")), kind: Kind::App },
        Item { entry: Entry::new(NodeId(2), 1, ProposalId(1), Bytes::from_static(b"b")), kind: Kind::App },
    ]);
    assert!(all_content_keys(&encoded, |o, inc, id| {
        (o == NodeId(1) && inc == 1 && id == ProposalId(0))
            || (o == NodeId(2) && inc == 1 && id == ProposalId(1))
    }));
    assert!(!all_content_keys(&encoded, |o, _, _| o == NodeId(1)));
    assert!(!all_content_keys(&Bytes::from_static(b"bad"), |_, _, _| true));
}
