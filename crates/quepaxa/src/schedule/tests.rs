use super::*;

fn ids(v: &[u32]) -> Vec<NodeId> {
    v.iter().copied().map(NodeId).collect()
}

#[test]
fn initial_leader_is_the_smallest_member() {
    let s = Schedule::new(&ids(&[3, 1, 2]));
    assert_eq!((s.leader(Slot(0)), s.position(NodeId(3), Slot(0))), (NodeId(1), 2));
}

#[test]
fn eight_missed_slots_rotate_the_leader_after_the_lag() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    for slot in 0..8 {
        s.observe(Slot(slot), NodeId(1), BatchKind::Normal);
    }
    assert_eq!(s.leader(Slot(7 + LAG - 1)), NodeId(0));
    assert_eq!(s.leader(Slot(7 + LAG)), NodeId(1));
    assert_eq!(s.position(NodeId(0), Slot(7 + LAG)), 2);
}

#[test]
fn a_slot_led_by_its_leader_resets_the_streak() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    for slot in 0..7 {
        s.observe(Slot(slot), NodeId(2), BatchKind::Normal);
    }
    s.observe(Slot(7), NodeId(0), BatchKind::Normal);
    for slot in 8..15 {
        s.observe(Slot(slot), NodeId(2), BatchKind::Normal);
    }
    assert_eq!(s.leader(Slot(200)), NodeId(0));
}

#[test]
fn hedged_slots_do_not_rotate_or_reset_streak() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    // Even many consecutive hedged slots leave the leader unchanged.
    for slot in 0..20 {
        s.observe(Slot(slot), NodeId(1), BatchKind::Hedged);
    }
    assert_eq!(s.leader(Slot(20 + LAG)), NodeId(0));
    // Interleaved hedges do not reset a real miss streak either.
    for slot in 20..27 {
        s.observe(Slot(slot), NodeId(1), BatchKind::Normal);
    }
    for slot in 27..35 {
        s.observe(Slot(slot), NodeId(2), BatchKind::Hedged);
    }
    assert_eq!(s.leader(Slot(35 + LAG)), NodeId(0), "still 7 real misses");
    s.observe(Slot(35), NodeId(1), BatchKind::Normal);
    assert_eq!(s.leader(Slot(35 + LAG)), NodeId(1), "8th real miss rotates");
}

#[test]
fn misses_before_a_rotation_takes_effect_do_not_rotate_again() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    for slot in 0..(8 + LAG) {
        s.observe(Slot(slot), NodeId(2), BatchKind::Normal);
    }
    assert_eq!(s.leader(Slot(8 + LAG)), NodeId(1));
}

#[test]
fn decode_rejects_an_empty_or_unsorted_history() {
    let members = ids(&[0, 1, 2]);
    let encoded = |froms: &[u64]| {
        let mut out = Vec::new();
        out.put_u64_le(0);
        out.put_u64_le(0);
        out.put_u64_le(0);
        out.put_u32_le(0);
        out.put_u64_le(0);
        out.put_u32_le(froms.len() as u32);
        for from in froms {
            out.put_u64_le(*from);
            out.put_u32_le(3);
            [0, 1, 2].into_iter().for_each(|n| out.put_u32_le(n));
        }
        bytes::Bytes::from(out)
    };
    let decode = |b: &bytes::Bytes| Schedule::decode(&mut Reader::new(b), &members).map(|s| s.history.len());
    assert_eq!(decode(&encoded(&[0, 9])), Ok(2));
    assert!(decode(&encoded(&[])).is_err());
    assert!(decode(&encoded(&[9, 0])).is_err());
}

#[test]
fn a_membership_change_takes_effect_a_window_later() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    assert_eq!(s.reconfigure(Slot(10), 0, ids(&[3, 1, 2])), Some((1, 10 + LAG)));
    assert_eq!(s.members(Slot(10 + LAG - 1)), ids(&[0, 1, 2]));
    assert_eq!((s.members(Slot(10 + LAG)), s.leader(Slot(10 + LAG))), (&ids(&[3, 1, 2])[..], NodeId(3)));
    assert!(s.knows(NodeId(3)) && s.knows(NodeId(0)));
    assert_eq!(s.everyone(), &ids(&[0, 1, 2, 3])[..]);
}

#[test]
fn one_change_at_a_time_and_never_twice() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    s.reconfigure(Slot(10), 0, ids(&[1, 2, 3])).unwrap();
    assert_eq!(s.reconfigure(Slot(11), 1, ids(&[0, 1])), None, "the first is still pending");
    assert_eq!(s.reconfigure(Slot(10 + LAG), 0, ids(&[1, 2, 3])), None, "a late duplicate");
    assert_eq!(s.reconfigure(Slot(10 + LAG), 1, ids(&[0, 1])), Some((2, 10 + 2 * LAG)));
    assert_eq!(s.epoch(), (2, 10 + 2 * LAG));
}

#[test]
fn a_change_computed_before_a_newer_one_never_undoes_it() {
    let mut s = Schedule::new(&ids(&[0, 1, 2, 4]));
    // B is computed at generation 0, A removes 4, and B is decided only once A is in
    // force: it would put 4 back.
    s.reconfigure(Slot(10), 0, ids(&[0, 1, 2])).unwrap();
    assert_eq!(s.reconfigure(Slot(10 + LAG + 5), 0, ids(&[0, 1, 2, 4])), None, "a stale change");
    assert_eq!(s.members(Slot(10 + 3 * LAG)), ids(&[0, 1, 2]));
    assert_eq!(s.epoch(), (1, 10 + LAG));
}

#[test]
fn a_change_computed_before_a_rotation_is_ignored() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    let base = s.generation();
    for slot in 0..8 {
        s.observe(Slot(slot), NodeId(1), BatchKind::Normal);
    }
    assert_eq!(s.generation(), base + 1, "the rotation counts");
    assert_eq!(s.reconfigure(Slot(8 + LAG), base, ids(&[0, 1, 2])), None);
    assert_eq!(s.leader(Slot(8 + LAG)), NodeId(1));
    assert!(s.reconfigure(Slot(8 + LAG), base + 1, ids(&[0, 1, 2])).is_some());
}

#[test]
fn a_change_decided_in_the_slot_that_counts_a_rotation_is_ignored() {
    // Its proposer computed it before learning that slot, so before the rotation.
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    for slot in 0..8 {
        s.observe(Slot(slot), NodeId(1), BatchKind::Normal);
    }
    assert_eq!(s.reconfigure(Slot(7), 0, ids(&[2, 0])), None);
    // Not even one carrying the new generation, which no proposer could have known.
    assert_eq!(s.reconfigure(Slot(7), 1, ids(&[2, 0])), None);
    assert_eq!(s.members(Slot(7 + LAG)), ids(&[1, 2, 0]));
    // Rotations resume once the change after it takes effect, counted from its leader.
    s.reconfigure(Slot(8 + LAG), 1, ids(&[2, 0])).unwrap();
    for slot in (8 + 2 * LAG)..(8 + 2 * LAG + 8) {
        s.observe(Slot(slot), NodeId(0), BatchKind::Normal);
    }
    assert_eq!(s.leader(Slot(8 + 3 * LAG + 7)), NodeId(0));
}

#[test]
fn epochs_round_trip() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    s.reconfigure(Slot(3), 0, ids(&[4, 5, 6, 7])).unwrap();
    let mut out = Vec::new();
    s.encode(&mut out);
    let b = bytes::Bytes::from(out);
    let mut restored = Schedule::decode(&mut Reader::new(&b), &ids(&[0, 1, 2]));
    assert_eq!(restored, Ok(s));
    // Restored between the change's decision and its effect, it still ignores a copy.
    let restored = restored.as_mut().unwrap();
    assert_eq!(restored.reconfigure(Slot(3 + LAG), 0, ids(&[4, 5, 6, 7])), None);
    assert_eq!(restored.epoch(), (1, 3 + LAG));
}

#[test]
fn changes_decode_only_when_well_formed() {
    assert_eq!(decode_change(&encode_change(3, &ids(&[2, 0]))), Some((3, ids(&[2, 0]))));
    assert_eq!(decode_change(&encode_change(0, &[])), None);
    assert_eq!(decode_change(&encode_change(0, &ids(&[1, 1]))), None);
    assert_eq!(decode_change(&bytes::Bytes::from_static(&[0; 8])), None);
    assert_eq!(decode_change(&bytes::Bytes::from_static(&[1, 0, 0, 0, 5, 0, 0, 0])), None);
}

#[test]
fn changes_are_bounded_in_size() {
    let at_most = (0..MAX_MEMBERS as u32).map(NodeId).collect::<Vec<_>>();
    assert!(decode_change(&encode_change(0, &at_most)).is_some());
    let too_many = (0..=MAX_MEMBERS as u32).map(NodeId).collect::<Vec<_>>();
    assert_eq!(decode_change(&encode_change(0, &too_many)), None);
}

#[test]
fn old_schedules_are_pruned() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    for slot in 0..10_000 {
        s.observe(Slot(slot), NodeId(9), BatchKind::Normal);
    }
    assert!(s.history.len() <= 2, "{} orders kept", s.history.len());
}

/// One schedule encoding with a single order: before epochs (`None`) or in `epoch`.
fn encoded(epoch: u64, order: &[u32]) -> bytes::Bytes {
    let mut out = Vec::new();
    out.put_u64_le(epoch);
    out.put_u64_le(0);
    out.put_u64_le(epoch);
    out.put_u32_le(0);
    out.put_u64_le(0);
    out.put_u32_le(1);
    out.put_u64_le(0);
    out.put_u32_le(order.len() as u32);
    order.iter().for_each(|n| out.put_u32_le(*n));
    bytes::Bytes::from(out)
}

#[test]
fn decoding_checks_every_order() {
    let members = ids(&[0, 1, 2]);
    let decode = |epoch: u64, order: &[u32]| {
        Schedule::decode(&mut Reader::new(&encoded(epoch, order)), &members).is_ok()
    };
    // Before any change, orders are permutations of the configured members.
    assert!(decode(0, &[2, 0, 1]));
    assert!(!decode(0, &[0, 1]) && !decode(0, &[0, 1, 7]) && !decode(0, &[0, 1, 1]));
    // After one, any non-empty order of distinct replicas, up to the bound.
    assert!(decode(1, &[7, 8]) && decode(1, &[5]));
    assert!(!decode(1, &[]) && !decode(1, &[7, 7]));
    let max: Vec<u32> = (0..MAX_MEMBERS as u32).collect();
    let over: Vec<u32> = (0..=MAX_MEMBERS as u32).collect();
    assert!(decode(1, &max) && !decode(1, &over));
    // An epoch needs a generation at least as large.
    let mut short = encoded(2, &[5]).to_vec();
    short[16..24].copy_from_slice(&1u64.to_le_bytes());
    let short = bytes::Bytes::from(short);
    assert!(Schedule::decode(&mut Reader::new(&short), &members).is_err());
}

proptest::proptest! {
    // Replicas that observe the same decided prefix agree on every slot's leader.
    #[test]
    fn same_log_same_leaders(slots in proptest::collection::vec((0u32..3, proptest::bool::ANY), 0..400)) {
        let (mut a, mut b) = (Schedule::new(&ids(&[0, 1, 2])), Schedule::new(&ids(&[2, 1, 0])));
        for (slot, (o, hedge)) in slots.iter().enumerate() {
            let batch = if *hedge { BatchKind::Hedged } else { BatchKind::Normal };
            a.observe(Slot(slot as u64), NodeId(*o), batch);
            b.observe(Slot(slot as u64), NodeId(*o), batch);
        }
        for k in 0..(slots.len() as u64 + LAG) {
            proptest::prop_assert_eq!(a.leader(Slot(k)), b.leader(Slot(k)));
        }
    }
}

#[test]
fn fits_only_what_feeding_the_slots_below_next_can_build() {
    let s = Schedule::new(&ids(&[0, 1, 2]));
    assert!(s.fits(0) && s.fits(10));
    // The first order starting after the last slot fed: a change at slot 10 would then
    // replace the only order, and slot 11 would change members at once.
    let ahead = Schedule { history: alloc::vec![(74, ids(&[0, 1, 2]))], ..s.clone() };
    assert!(!ahead.fits(10) && ahead.fits(75));
    let tied = Schedule {
        history: alloc::vec![(0, ids(&[0, 1, 2])), (5, ids(&[1, 2, 0])), (5, ids(&[2, 0, 1]))],
        ..s.clone()
    };
    assert!(!tied.fits(10));
    let far = Schedule { history: alloc::vec![(0, ids(&[0, 1, 2])), (10 + LAG, ids(&[1, 2, 0]))], ..s };
    assert!(!far.fits(10) && far.fits(11));
}

#[test]
fn fits_bounds_the_generation_by_the_slots_fed() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    s.reconfigure(Slot(3), 0, ids(&[0, 1])).unwrap();
    assert!(s.fits(4));
    // A generation no run of slots could reach would overflow at the next change.
    let forged = Schedule { generation: u64::MAX, ..s.clone() };
    assert!(!forged.fits(4) && !forged.fits(u64::MAX));
    let quiet_ahead = Schedule { quiet_until: 4 + LAG, ..s };
    assert!(!quiet_ahead.fits(4) && quiet_ahead.fits(5));
    // Even one bump moved a bound `LAG` on.
    let fresh = Schedule::new(&ids(&[0, 1, 2]));
    assert!(!Schedule { generation: 1, ..fresh }.fits(10));
}

#[test]
fn before_any_slot_only_the_initial_schedule_fits() {
    let s = Schedule::new(&ids(&[0, 1, 2]));
    assert!(s.fits(0));
    let two = Schedule { history: alloc::vec![(0, ids(&[0, 1, 2])), (0, ids(&[1, 2, 0]))], ..s.clone() };
    let later = Schedule { history: alloc::vec![(1, ids(&[0, 1, 2]))], ..s.clone() };
    let quiet = Schedule { quiet_until: 1, ..s.clone() };
    let epoch = Schedule { epoch_from: 1, ..s };
    assert!(!two.fits(0) && !later.fits(0) && !quiet.fits(0) && !epoch.fits(0));
}

#[test]
fn read_members_union_excludes_retired_past_epochs() {
    let mut s = Schedule::new(&ids(&[0, 1, 2]));
    let (_, from) = s.reconfigure(Slot(0), 0, ids(&[1, 2, 3])).unwrap();
    assert_eq!(s.read_members_union(Slot(from - 1)), &ids(&[0, 1, 2, 3]));
    assert_eq!(s.read_members_union(Slot(from)), &ids(&[1, 2, 3]));
}

#[test]
fn decode_rejects_oversized_history_and_epoch_zero_with_positive_from() {
    use bytes::BufMut;
    // Count n > LAG + 1 must be rejected before allocating history (40-byte header).
    let mut oversized = alloc::vec::Vec::new();
    oversized.put_u64_le(0); // epoch
    oversized.put_u64_le(0); // epoch_from
    oversized.put_u64_le(0); // generation
    oversized.put_u32_le(0); // streak
    oversized.put_u64_le(0); // quiet_until
    oversized.put_u32_le(LAG as u32 + 2);
    let oversized = bytes::Bytes::from(oversized);
    assert_eq!(
        Schedule::decode(&mut crate::wire::Reader::new(&oversized), &ids(&[0, 1, 2])).err(),
        Some(crate::wire::DecodeError::BadTag)
    );

    // epoch == 0 && epoch_from > 0 must be rejected.
    let mut bad_epoch = alloc::vec::Vec::new();
    bad_epoch.put_u64_le(0); // epoch == 0
    bad_epoch.put_u64_le(1); // epoch_from > 0
    bad_epoch.put_u64_le(1); // generation >= epoch
    bad_epoch.put_u32_le(0); // streak < ROTATE_AFTER
    bad_epoch.put_u64_le(0); // quiet_until
    bad_epoch.put_u32_le(1); // n == 1
    bad_epoch.put_u64_le(0); // at == 0
    bad_epoch.put_u32_le(3); // len
    for n in 0..3u32 {
        bad_epoch.put_u32_le(n);
    }
    let bad_epoch = bytes::Bytes::from(bad_epoch);
    assert_eq!(
        Schedule::decode(&mut crate::wire::Reader::new(&bad_epoch), &ids(&[0, 1, 2])).err(),
        Some(crate::wire::DecodeError::BadTag)
    );

    // Exact upper bound n == LAG + 1 must decode cleanly.
    let n_max = LAG as usize + 1;
    let mut exact_max = alloc::vec::Vec::new();
    exact_max.put_u64_le(0); // epoch
    exact_max.put_u64_le(0); // epoch_from
    exact_max.put_u64_le(0); // generation
    exact_max.put_u32_le(0); // streak
    exact_max.put_u64_le(0); // quiet_until
    exact_max.put_u32_le(n_max as u32);
    for idx in 0..n_max {
        exact_max.put_u64_le(idx as u64);
        exact_max.put_u32_le(3);
        for n in 0..3u32 {
            exact_max.put_u32_le(n);
        }
    }
    let exact_max = bytes::Bytes::from(exact_max);
    let decoded = Schedule::decode(&mut crate::wire::Reader::new(&exact_max), &ids(&[0, 1, 2])).unwrap();
    assert_eq!(decoded.history.len(), n_max);
}
