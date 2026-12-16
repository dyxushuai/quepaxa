use super::*;
use alloc::collections::BTreeSet;
use alloc::vec;

fn id(origin: u32, seq: u64) -> DataId {
    DataId { origin: NodeId(origin), incarnation: 1, seq }
}

fn batch(len: usize, fill: u8) -> Bytes {
    Bytes::from(vec![fill; len])
}

fn reference(id: DataId, bytes: &Bytes) -> Ref {
    Ref { id, len: bytes.len() as u32, crc: crc32c(bytes) }
}

/// The loose byte counts agree with the batches, and each fits the cap.
fn check_accounting(s: &Store) {
    let mut loose: BTreeMap<NodeId, usize> = BTreeMap::new();
    for (id, h) in &s.batches {
        if !h.pinned(s.floor) {
            *loose.entry(id.origin).or_default() += h.bytes.len();
        }
    }
    assert_eq!(s.loose, loose);
    assert!(s.loose.values().all(|&n| n <= s.cap as usize), "{:?} over {}", s.loose, s.cap);
    let total: usize = s.loose.values().sum();
    assert!(total <= s.global_cap as usize, "{} over {}", total, s.global_cap);
}

#[test]
fn a_batch_is_held_once() {
    let mut s = Store::new(100);
    assert!(s.insert(id(1, 0), batch(10, 1)));
    assert!(s.insert(id(1, 0), batch(10, 2)));
    assert_eq!(s.get(&id(1, 0)), Some(&batch(10, 1)));
    assert_eq!(s.get(&id(1, 1)), None);
    check_accounting(&s);
}

#[test]
fn unpinned_batches_are_capped_per_origin_oldest_first() {
    let mut s = Store::new(25);
    for seq in 0..3 {
        assert!(s.insert(id(1, seq), batch(10, 0)));
    }
    // 30 bytes from origin 1 over a cap of 25: its oldest goes, another origin's stay.
    assert!(s.insert(id(2, 0), batch(20, 0)));
    assert_eq!(s.get(&id(1, 0)), None);
    assert!(s.get(&id(1, 1)).is_some() && s.get(&id(1, 2)).is_some() && s.get(&id(2, 0)).is_some());
    // Older than everything held: it is the one to go.
    assert!(!s.insert(id(1, 0), batch(10, 0)));
    check_accounting(&s);
}

#[test]
fn a_pin_checks_length_and_crc() {
    let mut s = Store::new(100);
    let bytes = batch(10, 7);
    s.insert(id(1, 0), bytes.clone());
    let good = reference(id(1, 0), &bytes);
    assert_eq!(s.pin(Ref { len: 9, ..good }, Slot(3)), Err(PinError::Mismatch));
    assert_eq!(s.pin(Ref { crc: good.crc ^ 1, ..good }, Slot(3)), Err(PinError::Mismatch));
    assert_eq!(s.pin(Ref { id: id(1, 1), ..good }, Slot(3)), Err(PinError::Missing));
    assert_eq!(s.pin(good, Slot(3)), Ok(()));
    check_accounting(&s);
}

// `Content.tla`'s seeded bug "evict content a register holds": a pinned batch outlives any
// pressure from its origin's later batches.
#[test]
fn a_pinned_batch_is_never_evicted_by_the_cap() {
    let mut s = Store::new(10);
    let bytes = batch(10, 1);
    s.insert(id(1, 0), bytes.clone());
    s.pin(reference(id(1, 0), &bytes), Slot(4)).unwrap();
    for seq in 1..5 {
        s.insert(id(1, seq), batch(10, 0));
    }
    assert_eq!(s.get(&id(1, 0)), Some(&bytes));
    assert_eq!(s.get(&id(1, 3)), None);
    assert!(s.get(&id(1, 4)).is_some());
    check_accounting(&s);
}

#[test]
fn a_slot_pin_lasts_until_compaction_passes_the_slot() {
    let mut s = Store::new(100);
    let (a, b) = (batch(10, 1), batch(10, 2));
    s.insert(id(1, 0), a.clone());
    s.insert(id(1, 1), b.clone());
    s.pin(reference(id(1, 0), &a), Slot(2)).unwrap();
    s.pin(reference(id(1, 0), &a), Slot(5)).unwrap();
    s.raise_floor(5);
    assert_eq!(s.get(&id(1, 0)), Some(&a), "slot 5 is above the floor");
    assert_eq!(s.referenced().map(|(i, _)| i).collect::<Vec<_>>(), [id(1, 0)]);
    s.raise_floor(6);
    assert_eq!(s.get(&id(1, 0)), None, "gone with its slots");
    assert_eq!(s.get(&id(1, 1)), Some(&b), "never referenced: loose, within the cap");
    assert_eq!(s.referenced().count(), 0);
    // Below the floor a slot pins nothing.
    s.pin(reference(id(1, 1), &b), Slot(3)).unwrap();
    assert_eq!(s.referenced().count(), 0);
    check_accounting(&s);
}

#[test]
fn a_kept_batch_stays_until_released() {
    let mut s = Store::new(10);
    let bytes = batch(10, 1);
    assert!(!s.keep(id(1, 0)));
    s.insert(id(1, 0), bytes.clone());
    assert!(s.keep(id(1, 0)));
    s.pin(reference(id(1, 0), &bytes), Slot(1)).unwrap();
    s.raise_floor(2);
    s.insert(id(1, 1), batch(10, 0));
    assert_eq!(s.get(&id(1, 0)), Some(&bytes), "kept past compaction and the cap");
    check_accounting(&s);
    s.release(id(1, 0));
    assert_eq!(s.get(&id(1, 0)), None, "loose again, the oldest goes");
    assert!(s.get(&id(1, 1)).is_some());
    check_accounting(&s);
}

#[test]
fn restored_batches_wait_for_their_records_before_the_cap() {
    let mut s = Store::new(10);
    let bytes: Vec<Bytes> = (0..3).map(|i| batch(10, i)).collect();
    for (seq, b) in bytes.iter().enumerate() {
        s.restore(id(1, seq as u64), b.clone());
    }
    s.pin(reference(id(1, 0), &bytes[0]), Slot(0)).unwrap();
    s.pin(reference(id(1, 1), &bytes[1]), Slot(1)).unwrap();
    s.raise_floor(0);
    assert!(s.get(&id(1, 0)).is_some() && s.get(&id(1, 1)).is_some());
    assert!(s.get(&id(1, 2)).is_some(), "10 loose bytes fit the cap");
    check_accounting(&s);
}

#[derive(Clone, Debug)]
enum Op {
    Insert(u32, u64, usize),
    Pin(u32, u64, u64),
    Keep(u32, u64),
    Release(u32, u64),
    Raise(u64),
}

fn arb_op() -> impl proptest::strategy::Strategy<Value = Op> {
    use proptest::prelude::*;
    prop_oneof![
        (0u32..2, 0u64..6, 1usize..12).prop_map(|(o, s, l)| Op::Insert(o, s, l)),
        (0u32..2, 0u64..6, 0u64..8).prop_map(|(o, s, t)| Op::Pin(o, s, t)),
        (0u32..2, 0u64..6).prop_map(|(o, s)| Op::Keep(o, s)),
        (0u32..2, 0u64..6).prop_map(|(o, s)| Op::Release(o, s)),
        (0u64..8).prop_map(Op::Raise),
    ]
}

proptest::proptest! {
    // Against a model of the pins: whatever a register, decision or keep pins is never
    // evicted, the byte accounting stays exact, and loose bytes stay within the cap.
    #[test]
    fn pinned_content_survives_any_sequence(ops in proptest::collection::vec(arb_op(), 1..60)) {
        let mut s = Store::new(20);
        let mut slots: BTreeMap<DataId, u64> = BTreeMap::new();
        let mut kept: BTreeSet<DataId> = BTreeSet::new();
        let mut floor = 0;
        for op in ops {
            match op {
                Op::Insert(o, seq, len) => {
                    s.insert(id(o, seq), batch(len, seq as u8));
                }
                Op::Pin(o, seq, slot) => {
                    let Some(b) = s.get(&id(o, seq)).cloned() else { continue };
                    s.pin(reference(id(o, seq), &b), Slot(slot)).unwrap();
                    if slot >= floor {
                        let t = slots.entry(id(o, seq)).or_default();
                        *t = (*t).max(slot);
                    }
                }
                Op::Keep(o, seq) => {
                    if s.keep(id(o, seq)) {
                        kept.insert(id(o, seq));
                    }
                }
                Op::Release(o, seq) => {
                    s.release(id(o, seq));
                    kept.remove(&id(o, seq));
                }
                Op::Raise(f) => {
                    floor = floor.max(f);
                    s.raise_floor(f);
                    slots.retain(|_, t| *t >= floor);
                }
            }
            for i in slots.keys().chain(&kept) {
                proptest::prop_assert!(s.get(i).is_some(), "{i:?} evicted while pinned");
            }
            check_accounting(&s);
        }
    }
}

#[test]
fn was_evicted_tracks_trimmed_batches_per_origin() {
    let mut s = Store::new(10);
    assert!(!s.was_evicted(id(0, 0)));
    assert!(s.insert(id(0, 0), batch(6, 1)));
    assert!(!s.was_evicted(id(0, 0)));
    assert!(s.insert(id(0, 1), batch(6, 2)));
    assert!(s.get(&id(0, 0)).is_none());
    assert!(s.was_evicted(id(0, 0)));
    assert!(!s.was_evicted(id(0, 1)));
    assert!(!s.was_evicted(id(1, 0)));
    // Pruning drops departed origins once they hold no loose batches while keeping active ones.
    assert!(s.insert(id(1, 0), batch(6, 3)));
    assert!(s.insert(id(1, 1), batch(6, 4)));
    assert!(s.was_evicted(id(1, 0)));
    s.raise_floor(10);
    s.prune_evicted(|o| o == NodeId(0));
    assert!(s.was_evicted(id(0, 0)));
    // Origin 1 still has unpinned batch (1, 1), so its mark stays until its loose bytes clear.
    assert!(s.was_evicted(id(1, 0)));
    assert!(s.pin(reference(id(1, 1), &batch(6, 4)), Slot(10)).is_ok());
    s.prune_evicted(|o| o == NodeId(0));
    assert!(!s.was_evicted(id(1, 0)));
}

#[test]
fn get_checked_requires_both_len_and_crc_to_match() {
    let mut s = Store::new(100);
    let bytes = batch(10, 7);
    s.insert(id(1, 0), bytes.clone());
    let good = reference(id(1, 0), &bytes);
    assert_eq!(s.get_checked(good), Some(&bytes));
    assert_eq!(s.get_checked(Ref { len: 9, ..good }), None);
    assert_eq!(s.get_checked(Ref { crc: good.crc ^ 1, ..good }), None);
}

#[test]
fn is_written_tracks_durable_writes_and_checkpoints() {
    let mut s = Store::new(100);
    let i = id(1, 0);
    let p = id(1, 1);
    let p_bytes = batch(8, 9);
    assert!(!s.is_written(&i));
    assert!(s.insert(i, batch(8, 3)));
    assert!(s.insert(p, p_bytes.clone()));
    s.pin(reference(p, &p_bytes), Slot(0)).unwrap();
    assert!(!s.is_written(&i), "insert alone does not mark written");
    assert_eq!(s.take_unwritten(&i), Some(batch(8, 3)));
    assert!(s.is_written(&i));
    assert!(!s.is_written(&p));
    s.mark_checkpointed();
    assert!(!s.is_written(&i), "unpinned batch written mark resets on checkpoint");
    assert!(s.is_written(&p), "pinned batch at/above floor stays written on checkpoint");
}

#[test]
fn pin_refs_keeps_mismatch_over_later_missing() {
    let mut s = Store::new(100);
    let held = batch(8, 4);
    let r0 = reference(id(1, 0), &held);
    s.insert(id(1, 0), held);
    let mismatch = Ref { crc: r0.crc ^ 1, ..r0 };
    let missing = reference(id(1, 1), &batch(8, 5));
    let val =
        crate::batch::encode_pieces(&[crate::batch::Piece::Ref(mismatch), crate::batch::Piece::Ref(missing)]);
    assert_eq!(s.pin_refs(&val, Slot(0)), Err(PinError::Mismatch));
}

#[test]
fn insert_kept_with_crc_never_evicts_and_trims_on_release() {
    let mut s = Store::new(10);
    let loose = batch(8, 1);
    assert!(s.insert(id(1, 0), loose.clone()));
    let kept = batch(12, 2);
    let crc = crate::crc::crc32c(&kept);
    assert!(s.insert_kept_with_crc(id(1, 1), kept.clone(), crc));
    assert!(!s.insert_kept_with_crc(id(1, 1), batch(12, 9), crate::crc::crc32c(&batch(12, 9))));
    assert_eq!(s.get(&id(1, 0)), Some(&loose), "kept insert does not evict unpinned batches");
    assert_eq!(s.get(&id(1, 1)), Some(&kept), "duplicate keep preserves first bytes");
    s.release(id(1, 1));
    assert_eq!(s.get(&id(1, 0)), None, "releasing trims oldest unpinned over cap");
    assert_eq!(s.get(&id(1, 1)), None, "releasing oversised unpinned batch trims it too");
}

#[test]
fn global_cap_evicts_largest_origin_fairly() {
    let mut s = Store::with_caps(30, 40);
    // Origin 1 holds 30 B (within per-origin cap); origin 2 inserts 20 B -> total 50 > 40.
    for seq in 0..3 {
        assert!(s.insert(id(1, seq), batch(10, 1)));
    }
    assert!(s.insert(id(2, 0), batch(20, 2)));
    // Eviction must target origin 1 (largest consumer: 30 B > 20 B), keeping origin 2 intact.
    assert_eq!(s.get(&id(1, 0)), None);
    assert!(s.get(&id(1, 1)).is_some() && s.get(&id(1, 2)).is_some() && s.get(&id(2, 0)).is_some());
    check_accounting(&s);
}

#[test]
fn evict_mismatched_releases_loose_accounting_for_unpinned_batches() {
    let mut s = Store::new(100);
    assert!(s.insert(id(1, 0), batch(60, 1)));
    s.evict_mismatched(id(1, 0));
    assert_eq!(s.get(&id(1, 0)), None);
    assert!(s.insert(id(1, 1), batch(60, 2)));
    assert!(s.get(&id(1, 1)).is_some(), "unpinned eviction must decrement loose bytes");
    check_accounting(&s);
}

#[test]
fn global_cap_trims_multiple_batches_when_one_eviction_is_not_enough() {
    let mut s = Store::with_caps(10, 12);
    assert!(s.insert(id(1, 0), batch(6, 1)));
    assert!(s.insert(id(1, 1), batch(4, 2)));
    assert!(s.insert(id(2, 0), batch(6, 3)));
    // Inserting 4 B from origin 2 brings total loose to 20 > 12; one 6 B eviction leaves 14 > 12,
    // so trim must loop a second time and evict origin 2's oldest 6 B batch as well.
    assert!(s.insert(id(2, 1), batch(4, 4)));
    assert_eq!(s.get(&id(1, 0)), None);
    assert_eq!(s.get(&id(2, 0)), None);
    assert!(s.get(&id(1, 1)).is_some() && s.get(&id(2, 1)).is_some());
    check_accounting(&s);
}
