use super::*;

fn put(k: &str, v: &str) -> Request {
    Request::Put { key: k.into(), value: v.into(), prev_kv: true }
}

fn get(k: &str) -> Request {
    Request::Range(RangeReq { key: k.into(), end: Vec::new(), limit: 0, count_only: false, keys_only: false })
}

fn cas(k: &str, modified: u64, v: &str) -> Request {
    Request::Txn {
        compares: vec![Compare { key: k.into(), cmp: Cmp::Equal, target: Target::Mod(modified) }],
        success: vec![put(k, v)],
        failure: vec![get(k)],
    }
}

#[test]
fn puts_take_a_revision_each_and_report_the_previous_entry() {
    let mut kv = Kv::default();
    let a = apply(&mut kv, &put("a", "1"));
    assert_eq!(a, Applied { revision: 1, response: Response::Put { prev: None } });
    let b = apply(&mut kv, &put("a", "2"));
    let Response::Put { prev: Some(prev) } = b.response else { panic!("{b:?}") };
    assert_eq!((b.revision, &*prev.value, prev.modified), (2, &b"1"[..], 1));
    let e = kv.get(b"a").unwrap();
    assert_eq!((e.create, e.modified, e.version), (1, 2, 2));
}

#[test]
fn a_delete_range_takes_one_revision_and_a_recreated_key_starts_over() {
    let mut kv = Kv::default();
    for k in ["k1", "k2", "k3", "l"] {
        apply(&mut kv, &put(k, "v"));
    }
    let d = apply(&mut kv, &Request::Delete { key: b"k".to_vec(), end: b"l".to_vec(), prev_kv: false });
    assert_eq!(d, Applied { revision: 5, response: Response::Delete { deleted: 3, prev: Vec::new() } });
    let none = apply(&mut kv, &Request::Delete { key: b"k".to_vec(), end: b"l".to_vec(), prev_kv: false });
    assert_eq!(none.revision, 5, "deleting nothing is not a write");
    apply(&mut kv, &put("k2", "again"));
    let e = kv.get(b"k2").unwrap();
    assert_eq!((e.create, e.version), (6, 1));
}

#[test]
fn compare_and_swap_on_mod_revision_succeeds_once() {
    let mut kv = Kv::default();
    apply(&mut kv, &put("lock", "free"));
    let first = apply(&mut kv, &cas("lock", 1, "mine"));
    assert!(matches!(first.response, Response::Txn { succeeded: true, .. }));
    assert_eq!(first.revision, 2);
    let retry = apply(&mut kv, &cas("lock", 1, "theirs"));
    let Response::Txn { succeeded: false, responses } = retry.response else { panic!("{retry:?}") };
    let Response::Range { kvs, .. } = &responses[0] else { panic!() };
    assert_eq!(&*kvs[0].1.value, b"mine");
    assert_eq!(retry.revision, 2, "a transaction that only reads takes no revision");
}

#[test]
fn a_missing_key_compares_as_zero_and_fails_value_comparisons() {
    let mut kv = Kv::default();
    let create_if_absent = |v: &str| Request::Txn {
        compares: vec![Compare { key: b"x".to_vec(), cmp: Cmp::Equal, target: Target::Create(0) }],
        success: vec![put("x", v)],
        failure: Vec::new(),
    };
    assert!(matches!(apply(&mut kv, &create_if_absent("1")).response, Response::Txn { succeeded: true, .. }));
    assert!(matches!(
        apply(&mut kv, &create_if_absent("2")).response,
        Response::Txn { succeeded: false, .. }
    ));
    let on_missing = Request::Txn {
        compares: vec![Compare {
            key: b"y".to_vec(),
            cmp: Cmp::NotEqual,
            target: Target::Value(b"z".to_vec()),
        }],
        success: Vec::new(),
        failure: Vec::new(),
    };
    assert!(matches!(apply(&mut kv, &on_missing).response, Response::Txn { succeeded: false, .. }));
}

#[test]
fn ranges_honour_limit_count_only_and_keys_only() {
    let mut kv = Kv::default();
    for k in ["a", "b", "c"] {
        apply(&mut kv, &put(k, "value"));
    }
    let r = |limit, count_only, keys_only| {
        let req = RangeReq { key: b"a".to_vec(), end: b"\0".to_vec(), limit, count_only, keys_only };
        apply(&mut kv.clone(), &Request::Range(req)).response
    };
    let Response::Range { kvs, more, count } = r(2, false, false) else { panic!() };
    assert_eq!((kvs.len(), more, count, &*kvs[1].0), (2, true, 3, &b"b"[..]));
    let Response::Range { kvs, count, .. } = r(0, true, false) else { panic!() };
    assert_eq!((kvs.len(), count), (0, 3));
    let Response::Range { kvs, .. } = r(0, false, true) else { panic!() };
    assert!(kvs.iter().all(|(_, e)| e.value.is_empty()) && kvs.len() == 3);
}

#[test]
fn requests_round_trip_with_any_bytes_and_reject_nested_transactions() {
    let reqs = [
        Request::Put { key: vec![0, 255, 0], value: vec![], prev_kv: false },
        Request::Delete { key: b"a".to_vec(), end: vec![0], prev_kv: true },
        cas("k", u64::MAX, "v"),
        Request::Txn {
            compares: [Cmp::Equal, Cmp::NotEqual, Cmp::Less, Cmp::Greater]
                .into_iter()
                .map(|cmp| Compare { key: vec![3], cmp, target: Target::Version(7) })
                .collect(),
            success: Vec::new(),
            failure: Vec::new(),
        },
        Request::Txn {
            compares: vec![Compare { key: vec![1], cmp: Cmp::Greater, target: Target::Value(vec![0, 1]) }],
            success: vec![Request::Delete { key: vec![2], end: Vec::new(), prev_kv: false }],
            failure: vec![get("q")],
        },
        Request::Split { key: b"m".to_vec(), child: 10, members: vec![0, 1, 2] },
        Request::MergeFreeze { target: 1, source_start: b"m".to_vec(), source_end: None },
        Request::MergeUnfreeze { target: 1, attempt: 7 },
        Request::MergeAbort { source: 10, attempt: 7 },
        Request::AbsorbChunk {
            source: 10,
            attempt: 7,
            part: 0,
            is_last: false,
            source_start: b"m".to_vec(),
            source_end: None,
            entries: vec![(b"m".to_vec(), b"1".to_vec())],
        },
        Request::AbsorbChunk {
            source: 11,
            attempt: 8,
            part: 1,
            is_last: true,
            source_start: b"m".to_vec(),
            source_end: Some(b"z".to_vec()),
            entries: vec![(b"n".to_vec(), b"2".to_vec())],
        },
    ];
    for r in reqs {
        assert_eq!(Request::decode(&r.encode()), Some(r.clone()));
        let mut longer = r.encode();
        longer.push(0);
        assert_eq!(Request::decode(&longer), None);
    }
    let nested = Request::Txn { compares: Vec::new(), success: vec![cas("k", 1, "v")], failure: Vec::new() };
    assert_eq!(Request::decode(&nested.encode()), None);
    let nested_split = Request::Txn {
        compares: Vec::new(),
        success: vec![Request::Split { key: b"m".to_vec(), child: 2, members: vec![0] }],
        failure: Vec::new(),
    };
    assert_eq!(Request::decode(&nested_split.encode()), None);
    let nested_freeze = Request::Txn {
        compares: Vec::new(),
        success: vec![Request::MergeFreeze { target: 1, source_start: Vec::new(), source_end: None }],
        failure: Vec::new(),
    };
    assert_eq!(Request::decode(&nested_freeze.encode()), None);
    let nested_unfreeze = Request::Txn {
        compares: Vec::new(),
        success: vec![Request::MergeUnfreeze { target: 1, attempt: 1 }],
        failure: Vec::new(),
    };
    assert_eq!(Request::decode(&nested_unfreeze.encode()), None);
    let nested_abort = Request::Txn {
        compares: Vec::new(),
        success: vec![Request::MergeAbort { source: 2, attempt: 1 }],
        failure: Vec::new(),
    };
    assert_eq!(Request::decode(&nested_abort.encode()), None);
    assert_eq!(Request::decode(&[10]), None);
}

#[test]
fn replicas_applying_the_same_requests_agree() {
    let reqs = [
        put("a", "1"),
        cas("a", 1, "2"),
        Request::Delete { key: b"a".to_vec(), end: Vec::new(), prev_kv: true },
        put("b", "3"),
    ];
    let (mut x, mut y) = (Kv::default(), Kv::default());
    let rx: Vec<_> = reqs.iter().map(|r| apply(&mut x, r)).collect();
    let ry: Vec<_> = reqs.iter().map(|r| apply(&mut y, &Request::decode(&r.encode()).unwrap())).collect();
    assert_eq!((rx, &x), (ry, &y));
}

#[test]
fn count_only_ignores_limit_for_more_flag() {
    let mut kv = Kv::default();
    let _ = apply(&mut kv, &put("k1", "1"));
    let _ = apply(&mut kv, &put("k2", "2"));
    let _ = apply(&mut kv, &put("k3", "3"));
    let res = read(
        &kv,
        &RangeReq { key: b"k".to_vec(), end: b"l".to_vec(), limit: 1, count_only: true, keys_only: false },
    );
    assert_eq!(res.response, Response::Range { kvs: Vec::new(), more: false, count: 3 });
}
