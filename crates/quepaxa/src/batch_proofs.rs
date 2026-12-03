use bytes::Bytes;

use crate::codec::Reader;

use super::*;

fn static_piece(tag: u8) -> Piece {
    let payload: &'static [u8] = match tag & 1 {
        0 => b"",
        _ => b"ab",
    };
    let kind = match tag % 3 {
        0 => Kind::App,
        1 => Kind::Barrier,
        _ => Kind::Reconfigure,
    };
    Piece::Entry(Item {
        entry: Entry {
            origin: NodeId(kani::any()),
            incarnation: kani::any(),
            id: ProposalId(kani::any()),
            payload: Bytes::from_static(payload),
        },
        kind,
    })
}

#[kani::proof]
#[kani::unwind(4)]
fn piece_builder_first_always_fits_and_bounds_hold() {
    let max: usize = kani::any();
    let mut builder = PieceBuilder::new(max);
    assert!(builder.is_empty());

    let p0 = if kani::any() {
        static_piece(kani::any())
    } else {
        Piece::Ref(Ref {
            id: DataId { origin: NodeId(kani::any()), incarnation: kani::any(), seq: kani::any() },
            len: kani::any(),
            crc: kani::any(),
        })
    };
    assert!(builder.fits(&p0));
    builder.push(p0);
    assert!(!builder.is_empty());

    let p1 = static_piece(kani::any());
    let w1 = piece_weight(&p1);
    if builder.size().saturating_add(w1) <= max {
        assert!(builder.fits(&p1));
        builder.push(p1);
    } else {
        assert!(!builder.fits(&p1));
    }

    let taken = builder.take();
    assert!(!taken.is_empty() && taken.len() <= 2);
    assert!(builder.is_empty());
    assert!(builder.size() == HEADER);
}

#[kani::proof]
fn parse_ref_and_hedge_header_invariants() {
    let len_val: u32 = kani::any();
    let crc_val: u32 = kani::any();
    let mut ref_bytes = [0u8; 8];
    ref_bytes[..4].copy_from_slice(&len_val.to_le_bytes());
    ref_bytes[4..8].copy_from_slice(&crc_val.to_le_bytes());

    let id = DataId { origin: NodeId(kani::any()), incarnation: kani::any(), seq: kani::any() };
    let parsed = parse_ref(id, &ref_bytes).expect("8-byte ref payload must parse");
    assert!(parsed == Ref { id, len: len_val, crc: crc_val });

    let bad_len: usize = kani::any();
    kani::assume(bad_len < 8);
    assert!(parse_ref(id, &ref_bytes[..bad_len]).is_none());

    let n: u32 = kani::any();
    kani::assume(n < (1 << 29));
    let hedge: bool = kani::any();
    let has_refs: bool = kani::any();
    let has_changes: bool = kani::any();
    let raw = n
        | if hedge { HEDGE_FLAG } else { 0 }
        | if has_refs { HAS_REFS_FLAG } else { 0 }
        | if has_changes { HAS_CHANGES_FLAG } else { 0 };
    assert!((raw & !HEADER_FLAGS) == n);
    assert!(((raw & HEDGE_FLAG) != 0) == hedge);
    assert!(((raw & HAS_REFS_FLAG) != 0) == has_refs);
    assert!(((raw & HAS_CHANGES_FLAG) != 0) == has_changes);

    for (hdr, expected_count, expected_hedge) in [
        (&b"\x00\x00\x00\x00"[..], 0usize, false),
        (&b"\x01\x00\x00\x80"[..], 1usize, true),
        (&b"\xff\xff\xff\x1f"[..], ((1u32 << 29) - 1) as usize, false),
        (&b"\xff\xff\xff\x9f"[..], ((1u32 << 29) - 1) as usize, true),
    ] {
        let buf = Bytes::from_static(hdr);
        let mut reader = Reader::new(&buf);
        let (count, flags) = read_header(&mut reader).expect("4-byte header parses");
        assert!(count == expected_count);
        assert!(((flags & HEDGE_FLAG) != 0) == expected_hedge);
    }
}
