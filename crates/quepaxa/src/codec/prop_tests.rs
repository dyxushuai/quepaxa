use super::*;
use crate::proposal::tests::prop;

fn arb_prop() -> impl proptest::strategy::Strategy<Value = Proposal> {
    use proptest::prelude::*;
    (any::<u64>(), any::<u32>(), any::<u64>(), any::<u64>(), proptest::collection::vec(any::<u8>(), 0..64))
        .prop_map(|(priority, o, i, s, v)| Proposal {
            priority,
            key: ValueKey { origin: NodeId(o), incarnation: i, seq: s },
            value: Bytes::from(v),
        })
}

fn arb_wire() -> impl proptest::strategy::Strategy<Value = Option<WireProposal>> {
    use proptest::prelude::*;
    proptest::option::of((arb_prop(), any::<bool>()).prop_map(|(p, elide)| WireProposal {
        priority: p.priority,
        key: p.key,
        value: (!elide).then_some(p.value),
    }))
}

proptest::proptest! {
    #[test]
    fn request_and_reply_round_trip(
        slot: u64, step: u32, rs: u32, from: u32, to: u32, ci: u64,
        p in arb_prop(), f in arb_wire(), a in arb_wire()
    ) {
        let env = Envelope { from: NodeId(from), to: NodeId(to), commit_index: ci, ..env() };
        let req = Message { env, body: Body::RecordRequest { slot: Slot(slot), step, proposal: p } };
        proptest::prop_assert_eq!(Message::decode(&req.encode(), &CTX).unwrap(), req);
        let rep = Message { env, body: Body::RecordReply { slot: Slot(slot), req_step: rs, step, first: f, prev_agg: a } };
        proptest::prop_assert_eq!(Message::decode(&rep.encode(), &CTX).unwrap(), rep);
    }

    #[test]
    fn all_bodies_round_trip(from: u64, round: u64, ps in proptest::collection::vec(arb_prop(), 0..4)) {
        let batch = ps.first().map(|p| p.value.clone()).unwrap_or_default();
        for body in [
            Body::CatchUp { from: Slot(from) },
            Body::Decided { slot: Slot(from), priority: round, key: ValueKey { origin: NodeId(round as u32), incarnation: from, seq: round } },
            Body::Forward { seq: round, batch },
            Body::Compacted { through: Slot(from) },
            Body::ReadQuery { incarnation: from, round },
            Body::ReadReply { incarnation: from, round, high: Slot(from) },
            Body::ForwardAck { seqs: alloc::vec![from, round] },
            Body::RttProbe { incarnation: 2, sent: from, commit: round, table: alloc::vec![(NodeId(round as u32), from)] },
            Body::RttReply { incarnation: 2, sent: round },
            Body::Data { id: DataId { origin: NodeId(round as u32), incarnation: from, seq: round }, bytes: ps.first().map(|p| p.value.clone()).unwrap_or_default() },
            Body::Fetch { slot: Slot(from), ids: ps.iter().map(|p| DataId { origin: p.key.origin, incarnation: p.key.incarnation, seq: p.key.seq }).collect() },
            Body::Entries { first: Slot(from), proposals: ps.clone(), content: ps.iter().map(|p| (DataId { origin: p.key.origin, incarnation: p.key.incarnation, seq: p.key.seq }, p.value.clone())).collect() },
        ] {
            let m = Message { env: env(), body };
            proptest::prop_assert_eq!(Message::decode(&m.encode(), &CTX).unwrap(), m);
        }
    }
}

#[test]
fn decode_never_panics_on_arbitrary_input() {
    bolero::check!().for_each(|input: &[u8]| {
        let _ = peek_header(input);
        let _ = decode_fast(&Bytes::copy_from_slice(input), &CTX);
    });
}

#[test]
fn decode_never_panics_on_mutated_content_messages() {
    let did = DataId { origin: NodeId(3), incarnation: 4, seq: 5 };
    let content = alloc::vec![(did, Bytes::from_static(b"hi")), (did, Bytes::new())];
    let entries = Body::Entries { first: Slot(6), proposals: alloc::vec![prop(9, 1, 0)], content };
    let fetch = Body::Fetch { slot: Slot(6), ids: alloc::vec![did, did] };
    let bases: Vec<Vec<u8>> =
        [entries, fetch].into_iter().map(|body| Message { env: env(), body }.encode().to_vec()).collect();
    bolero::check!().with_type::<(bool, u16, u8, u8)>().for_each(|&(which, pos, val, cut)| {
        let mut v = bases[usize::from(which)].clone();
        let i = pos as usize % v.len();
        v[i] = val;
        v.truncate(v.len().saturating_sub(cut as usize % 4));
        let _ = decode_fast(&Bytes::from(v), &CTX);
    });
}

#[test]
fn decode_never_panics_on_mutated_valid_messages() {
    let base = request().encode().to_vec();
    bolero::check!().with_type::<(u16, u8, u8)>().for_each(|&(pos, val, cut)| {
        let mut v = base.clone();
        let i = pos as usize % v.len();
        v[i] = val;
        v.truncate(v.len().saturating_sub(cut as usize % 4));
        let _ = decode_fast(&Bytes::from(v), &CTX);
    });
}
