//! Test inspection helpers and model-probe unit tests for [`Entries`].

use alloc::vec::Vec;

use super::{BatchView, Entries};
use crate::batch::Piece;
use crate::types::{NodeId, ProposalId};

impl Entries {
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

#[cfg(feature = "model")]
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
        assert_eq!(entries.probes.d2_restarts, 0);

        // Re-routing the same own entry at identical timestamp keeps `old_at < now` false.
        assert!(entries.received(alloc::vec![Piece::Entry(item.clone())], true, 16, Timestamp(10)));
        entries.route(false, Timestamp(10), &dedup);
        assert_eq!(entries.probes.d2_restarts, 0);

        // Strictly later re-forwards accumulate `d2_restarts` additively (1 -> 2, not *= 1).
        assert!(entries.received(alloc::vec![Piece::Entry(item.clone())], true, 16, Timestamp(20)));
        entries.route(false, Timestamp(20), &dedup);
        assert_eq!(entries.probes.d2_restarts, 1);

        assert!(entries.received(alloc::vec![Piece::Entry(item)], true, 16, Timestamp(30)));
        entries.route(false, Timestamp(30), &dedup);
        assert_eq!(entries.probes.d2_restarts, 2);
    }
}
