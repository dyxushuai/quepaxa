//! Test inspection helpers and model-probe unit tests for [`Entries`].

use alloc::vec::Vec;

#[cfg(test)]
pub(in crate::replica) struct BatchView {
    pub(in crate::replica) seq: u64,
    pub(in crate::replica) key: crate::proposal::ValueKey,
    pub(in crate::replica) slot: Option<u64>,
    pub(in crate::replica) handed: bool,
    pub(in crate::replica) entries: Vec<(NodeId, u64, ProposalId)>,
}

use super::Entries;
use crate::batch::Piece;
use crate::types::{NodeId, ProposalId, Timestamp};

impl Entries {
    pub(in crate::replica) fn received(
        &mut self,
        pieces: Vec<Piece>,
        to_pending: bool,
        cap: usize,
        now: Timestamp,
    ) -> bool {
        self.received_capped(pieces, to_pending, cap, usize::MAX, now)
    }

    pub(in crate::replica) fn pending_keys(&self) -> impl Iterator<Item = (NodeId, u64, ProposalId)> + '_ {
        self.pending.iter().filter_map(|p| match p {
            Piece::Entry(i) => Some(i.key()),
            Piece::Ref(_) => None,
        })
    }

    pub(in crate::replica) fn relayed_keys(&self) -> impl Iterator<Item = (NodeId, u64, ProposalId)> + '_ {
        self.relayed.iter().filter_map(|p| match p {
            Piece::Entry(i) => Some(i.key()),
            Piece::Ref(_) => None,
        })
    }

    pub(in crate::replica) fn batch_views(&self) -> Vec<BatchView> {
        self.batches
            .iter()
            .map(|(&seq, b)| BatchView {
                seq,
                key: b.key,
                slot: b.slot.map(|s| s.0),
                handed: b.handed,
                entries: b.entries.clone(),
            })
            .collect()
    }
}

#[cfg(quepaxa_model)]
mod route_model_tests {
    use bytes::Bytes;

    use super::*;
    use crate::batch::{Entry, Item, Kind};
    use crate::dedup::Dedup;
    use crate::types::Timestamp;

    #[test]
    fn route_increments_d2_restarts_only_on_strictly_later_reforwards() {
        let mut entries = Entries::new(NodeId(0), 1);
        let item = Item {
            entry: Entry {
                origin: NodeId(0),
                incarnation: 1,
                id: ProposalId(1),
                payload: Bytes::from_static(b"x"),
            },
            kind: Kind::App,
        };
        let dedup = Dedup::default();
        entries.submit(Timestamp(10), item.clone());
        entries.route(false, Timestamp(10), &dedup);
        assert_eq!(entries.probes.view().d2_restarts, 0);

        // Re-routing the same own entry at identical timestamp keeps `old_at < now` false.
        assert!(entries.received(alloc::vec![Piece::Entry(item.clone())], true, 16, Timestamp(10)));
        entries.route(false, Timestamp(10), &dedup);
        assert_eq!(entries.probes.view().d2_restarts, 0);

        // Strictly later re-forwards accumulate `d2_restarts` additively (1 -> 2, not *= 1).
        assert!(entries.received(alloc::vec![Piece::Entry(item.clone())], true, 16, Timestamp(20)));
        entries.route(false, Timestamp(20), &dedup);
        assert_eq!(entries.probes.view().d2_restarts, 1);

        assert!(entries.received(alloc::vec![Piece::Entry(item)], true, 16, Timestamp(30)));
        entries.route(false, Timestamp(30), &dedup);
        assert_eq!(entries.probes.view().d2_restarts, 2);
    }

    #[test]
    fn batch_count_tracks_live_batches() {
        let mut entries = Entries::new(NodeId(0), 1);
        assert_eq!(entries.batch_count(), 0);
        entries.new_batch(&[]);
        assert_eq!(entries.batch_count(), 1);
        entries.new_batch(&[]);
        assert_eq!(entries.batch_count(), 2);
    }
}

#[cfg(test)]
mod batch_unit_tests {
    use bytes::Bytes;

    use super::*;
    use crate::batch::{DataId, Entry, Item, Kind, Ref};
    use crate::dedup::Dedup;
    use crate::schedule::BatchKind;
    use crate::types::Timestamp;

    fn own_item(id: u64) -> Item {
        Item {
            entry: Entry {
                origin: NodeId(0),
                incarnation: 1,
                id: ProposalId(id),
                payload: Bytes::from_static(b"x"),
            },
            kind: Kind::App,
        }
    }

    #[test]
    fn batch_tracking_contains_ref_cut_and_duplicate_batched() {
        let dedup = Dedup::default();
        let r1 = Ref { id: DataId { origin: NodeId(2), incarnation: 1, seq: 7 }, len: 4, crc: 1 };
        let other_id = DataId { origin: NodeId(2), incarnation: 1, seq: 8 };

        let mut e = Entries::new(NodeId(0), 1);
        let _ = e.new_batch(&[]);
        assert_eq!(e.waiting(), None);
        let s1 = e.new_batch(&[Piece::Entry(own_item(1))]);
        assert_eq!(e.waiting(), Some(s1));

        let mut e2 = Entries::new(NodeId(0), 1);
        let s2 = e2.new_batch(&[Piece::Ref(r1)]);
        assert_eq!(e2.waiting(), Some(s2));
        assert!(e2.contains_ref(r1.id));
        assert!(!e2.contains_ref(other_id));
        let key = e2.batch_key(s2).unwrap();
        assert!(e2.batch_value(key).is_some());

        let mut e3 = Entries::new(NodeId(0), 1);
        e3.submit(Timestamp(1), own_item(1));
        assert_eq!(
            e3.cut(false, BatchKind::Normal, 1024, Timestamp(1), &dedup, |_| false),
            (None, false, Vec::new())
        );
        assert_eq!(e3.pending_keys().count(), 1);

        let mut e4 = Entries::new(NodeId(0), 1);
        let it = own_item(1);
        e4.submit(Timestamp(1), it.clone());
        assert!(e4.received(alloc::vec![Piece::Entry(it)], false, 16, Timestamp(1)));
        let (Some(seq), _, _) = e4.cut(true, BatchKind::Normal, 1024, Timestamp(1), &dedup, |_| false) else {
            panic!("cut must produce batch");
        };
        assert_eq!(e4.own[&ProposalId(1)].at, super::super::At::Batched { seq });
        assert!(e4.own[&ProposalId(1)].copied);
        assert!(e4.check(true, &dedup).is_ok());
    }

    #[test]
    fn entries_is_idle_checks_each_queue_independently() {
        let mut e = Entries::new(NodeId(0), 1);
        assert!(e.is_idle());

        e.pending.push_back(Piece::Entry(own_item(1)));
        assert!(!e.is_idle());
        e.pending.clear();

        e.relayed.push_back(Piece::Entry(own_item(2)));
        assert!(!e.is_idle());
        e.relayed.clear();

        e.forwarded.insert(ProposalId(3), (own_item(3), Timestamp(5)));
        assert!(!e.is_idle());
        e.forwarded.clear();

        let _ = e.new_batch(&[]);
        assert!(!e.is_idle());
        e.batches.clear();

        e.unslotted.insert(7);
        assert!(!e.is_idle());
        e.unslotted.clear();

        e.own.insert(
            ProposalId(4),
            super::super::Own {
                since: Timestamp(1),
                kind: Kind::App,
                hedged: false,
                at: super::super::At::Pending,
                bytes: 0,
                copied: false,
            },
        );
        assert!(!e.is_idle());
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(48))]

        /// Gap 3: `Entries` E1–E5 invariants hold across arbitrary submit, route, cut,
        /// received_capped, step_aside, and resolution sequences.
        #[test]
        fn entries_state_machine_upholds_e1_to_e5_invariants(
            ops in proptest::collection::vec((0u8..6, 0u32..3, 1usize..=32), 1..30),
        ) {
            let mut entries = Entries::new(NodeId(0), 1);
            let dedup = crate::dedup::Dedup::default();
            let mut next_own = 0u64;
            let mut next_foreign = 0u64;
            let mut live_own = Vec::new();

            for (step, (op, peer, len)) in ops.into_iter().enumerate() {
                let ts = Timestamp(step as u64 + 1);
                match op {
                    0 => {
                        let id = ProposalId(next_own);
                        next_own += 1;
                        let item = crate::batch::Item {
                            entry: crate::batch::Entry::new(
                                NodeId(0),
                                1,
                                id,
                                bytes::Bytes::from(alloc::vec![b'a'; len]),
                            ),
                            kind: Kind::App,
                        };
                        entries.submit(ts, item);
                        live_own.push(id);
                    }
                    1 => {
                        let _ = entries.route(false, ts, &dedup);
                    }
                    2 => {
                        let _ = entries.cut(
                            true,
                            crate::schedule::BatchKind::Normal,
                            1024,
                            ts,
                            &dedup,
                            |_| false,
                        );
                    }
                    3 => {
                        let item = crate::batch::Item {
                            entry: crate::batch::Entry::new(
                                NodeId(peer + 1),
                                1,
                                ProposalId(next_foreign),
                                bytes::Bytes::from(alloc::vec![b'f'; len]),
                            ),
                            kind: Kind::App,
                        };
                        next_foreign += 1;
                        let _ = entries.received_capped(alloc::vec![Piece::Entry(item)], peer % 2 == 0, 64, 4096, ts);
                    }
                    4 => {
                        let _ = entries.route(true, ts, &dedup);
                    }
                    _ => {
                        if let Some(id) = live_own.pop() {
                            let _ = entries.resolved(id);
                        }
                    }
                }
                proptest::prop_assert!(entries.check(true, &dedup).is_ok());
            }
        }
    }
}

#[test]
fn foreign_in_counts_foreign_refs_and_received_capped_allows_exact_bytes_cap() {
    let mut e = Entries::new(NodeId(0), 1);
    let d = crate::dedup::Dedup::default();
    let foreign_ref = Piece::Ref(crate::batch::Ref {
        id: crate::batch::DataId { origin: NodeId(1), incarnation: 1, seq: 0 },
        len: 100,
        crc: 7,
    });
    let exact_weight = crate::batch::piece_weight(&foreign_ref);
    assert!(e.received_capped(alloc::vec![foreign_ref], false, 4, exact_weight, Timestamp(1)));
    assert!(e.deputy());
    let (seq, _, _) = e.cut(true, crate::schedule::BatchKind::Normal, 1024, Timestamp(2), &d, |_| false);
    assert!(seq.is_some());
    assert!(e.deputy(), "foreign ref in cut LocalBatch must keep deputy() true");
    assert!(e.check(true, &d).is_ok());

    let mut e2 = Entries::new(NodeId(0), 1);
    let own_ref = Piece::Ref(crate::batch::Ref {
        id: crate::batch::DataId { origin: NodeId(0), incarnation: 1, seq: 0 },
        len: 100,
        crc: 9,
    });
    assert!(e2.received_capped(alloc::vec![own_ref], false, 4, 1024, Timestamp(1)));
    assert!(!e2.deputy());
    let (seq2, _, _) = e2.cut(true, crate::schedule::BatchKind::Normal, 1024, Timestamp(2), &d, |_| false);
    assert!(seq2.is_some());
    assert!(!e2.deputy(), "own ref in cut LocalBatch must not count as foreign");
    assert!(e2.check(true, &d).is_ok());
}
