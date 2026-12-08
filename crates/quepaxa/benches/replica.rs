//! Hot paths of the replica through its public API (codec, recorder and proposer included).

use std::collections::VecDeque;
use std::hint::black_box;

use bytes::Bytes;
use criterion::{BatchSize, Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use quepaxa::{Action, Config, Input, NodeId, Outbound, Replica, Slot, Timestamp, peek_header};

fn replica(id: u32, n: u32) -> Replica {
    let cfg = Config::new([5; 16], NodeId(id), (0..n).map(NodeId).collect(), [id as u8 + 1; 32]);
    Replica::bootstrap(cfg, Timestamp(0)).unwrap()
}

/// Delivers every action between `rs` instantly (persists complete at once) until quiet;
/// returns how many entries replica 0 committed.
fn settle(rs: &mut [Replica], queue: &mut VecDeque<(usize, Input)>) -> usize {
    deliver(rs, queue, usize::MAX).0
}

/// As `settle`, but stops once replica 0 has seen `acked` of its own proposals committed;
/// returns the entries it committed and its proposals acknowledged.
fn deliver(rs: &mut [Replica], queue: &mut VecDeque<(usize, Input)>, acked: usize) -> (usize, usize) {
    let (mut committed, mut acks) = (0, 0);
    let mut out = Vec::new();
    loop {
        for (i, r) in rs.iter_mut().enumerate() {
            r.poll_actions(&mut out);
            for a in out.drain(..) {
                match a {
                    Action::Send(o) => {
                        queue.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes())))
                    }
                    Action::Persist { id, then, .. } => {
                        queue.extend(
                            then.into_iter().map(|o| (o.to.0 as usize, Input::Message(o.frame.into_bytes()))),
                        );
                        queue.push_back((i, Input::Persisted(id)));
                    }
                    Action::Commit { entries, .. } if i == 0 => committed += entries.len(),
                    Action::Committed { .. } if i == 0 => acks += 1,
                    _ => {}
                }
            }
        }
        if acks >= acked {
            return (committed, acks);
        }
        let Some((to, input)) = queue.pop_front() else { return (committed, acks) };
        rs[to].handle(Timestamp(1), input).unwrap();
    }
}

fn run_propose_to_commit(replicas: u32, proposer: usize, payload: &Bytes, iters: u64) -> std::time::Duration {
    let mut rs: Vec<Replica> = (0..replicas).map(|id| replica(id, replicas)).collect();
    let mut q = VecDeque::new();
    settle(&mut rs, &mut q);
    let start = std::time::Instant::now();
    for _ in 0..iters {
        rs[proposer].propose(Timestamp(1), payload.clone()).unwrap();
        black_box(settle(&mut rs, &mut q));
    }
    let elapsed = start.elapsed();
    drop((rs, q));
    elapsed
}

fn bench(c: &mut Criterion) {
    let mut g = c.benchmark_group("replica");
    g.throughput(Throughput::Elements(1));

    let small = Bytes::from_static(b"PUT abcdefgh 1");
    g.bench_function("single_member_propose_to_commit", |b| {
        b.iter_custom(|iters| run_propose_to_commit(1, 0, &small, iters))
    });

    g.bench_function("three_members_leader_propose_to_commit", |b| {
        b.iter_custom(|iters| run_propose_to_commit(3, 0, &small, iters))
    });

    g.bench_function("three_members_follower_propose_to_commit", |b| {
        b.iter_custom(|iters| run_propose_to_commit(3, 1, &small, iters))
    });

    // A 64 KiB command forwarded by a follower: the leader encodes it into n−1 requests and
    // n−1 decisions, the large-command case of issue #172. Flat sampling keeps every sample's
    // working set constant instead of ramping 64 KiB logs past L3 cache and skewing slope.
    g.sampling_mode(SamplingMode::Flat);
    let big = Bytes::from(vec![0x42; 64 << 10]);
    g.bench_function("three_members_follower_propose_to_commit_64k", |b| {
        b.iter_custom(|iters| run_propose_to_commit(3, 1, &big, iters))
    });
    g.sampling_mode(SamplingMode::Auto);

    // The leader keeps 1,000 of its own entries waiting: each iteration proposes one more and
    // delivers until as many have committed, so every call scans a full backlog.
    const BACKLOG: usize = 1_000;
    // The backlog is topped up to `BACKLOG` before every delivery, so every call sees a full
    // backlog; a slot commits many entries at once, so the time is divided by the entries
    // committed: the cost per entry.
    g.bench_function("three_members_leader_1000_outstanding_propose_to_commit", |b| {
        b.iter_custom(|iters| {
            let mut q = VecDeque::new();
            let mut three = [replica(0, 3), replica(1, 3), replica(2, 3)];
            settle(&mut three, &mut q);
            let mut out = Vec::new();
            for _ in 0..BACKLOG {
                three[0].propose(Timestamp(1), small.clone()).unwrap();
                // Held back: the backlog must not commit before the measurement starts.
                three[0].poll_actions(&mut out);
            }
            let mut held = VecDeque::new();
            for a in out.drain(..) {
                match a {
                    Action::Send(o) => {
                        held.push_back((o.to.0 as usize, Input::Message(o.frame.into_bytes())))
                    }
                    Action::Persist { id, then, .. } => {
                        held.extend(
                            then.into_iter().map(|o| (o.to.0 as usize, Input::Message(o.frame.into_bytes()))),
                        );
                        held.push_back((0, Input::Persisted(id)));
                    }
                    _ => {}
                }
            }
            let mut outstanding = BACKLOG;
            let start = std::time::Instant::now();
            let mut done = 0u64;
            while done < iters {
                while outstanding <= BACKLOG {
                    three[0].propose(Timestamp(1), small.clone()).unwrap();
                    outstanding += 1;
                }
                let (_, acked) = black_box(deliver(&mut three, &mut held, 1));
                outstanding -= acked;
                done += acked as u64;
            }
            let elapsed = start.elapsed();
            drop((three, held, q, out));
            elapsed
        })
    });

    {
        let mut lone = replica(0, 3);
        let mut out = Vec::new();
        lone.poll_actions(&mut out);
        let junk = Bytes::from(vec![0x51; 128]);
        g.bench_function("reject_malformed_message", |b| {
            b.iter(|| {
                lone.handle(Timestamp(1), Input::Message(junk.clone())).unwrap();
                lone.poll_actions(&mut out);
            })
        });
    }
    g.finish();

    // Compaction after a snapshot interval of 10,000 decided slots (kv-tokio's default).
    let mut g = c.benchmark_group("compaction");
    g.sample_size(20);
    g.bench_function("compact_10k_slots", |b| {
        b.iter_batched(
            || {
                let mut r = [replica(0, 1)];
                let mut q = VecDeque::new();
                settle(&mut r, &mut q);
                for i in 0..10_000u32 {
                    r[0].propose(Timestamp(1), Bytes::from(format!("PUT key{i} value{i}"))).unwrap();
                    settle(&mut r, &mut q);
                }
                let [r] = r;
                (r.emitted_index(), r.core_state(), r)
            },
            |(next, state, mut r)| {
                let mut out = Vec::new();
                r.compact(Timestamp(2), Slot(next - 1), state).unwrap();
                r.poll_actions(&mut out);
                out.clear();
                r
            },
            BatchSize::LargeInput,
        )
    });
    g.finish();

    bench_phase2_broadcast_and_coalesce(c);
}

fn verify_five_member_broadcast_zero_copy(payload_len: usize) {
    let mut rs: Vec<Replica> = (0..5).map(|id| replica(id, 5)).collect();
    let mut q = VecDeque::new();
    settle(&mut rs, &mut q);
    let payload = Bytes::from(vec![0x42; payload_len]);
    rs[1].propose(Timestamp(1), payload).unwrap();

    let mut out = Vec::new();
    rs[1].poll_actions(&mut out);
    let data_sends: Vec<Outbound> = out
        .drain(..)
        .flat_map(|a| match a {
            Action::Send(o) => vec![o],
            Action::Persist { then, .. } => then,
            _ => vec![],
        })
        .filter(|o| !o.frame.tail().is_empty())
        .collect();
    assert_eq!(data_sends.len(), 4, "expected 4 zero-copy Data broadcast frames");
    let data_tail_ptr = data_sends[0].frame.tail_bytes().as_ptr();
    for o in &data_sends {
        assert!(peek_header(o.frame.head()).unwrap().is_broadcast());
        assert_eq!(o.frame.tail_bytes().as_ptr(), data_tail_ptr);
    }
}

fn verify_multi_slot_coalesce_and_fence() {
    let mut cfg = Config::new([5; 16], NodeId(0), (0..5).map(NodeId).collect(), [1; 32]);
    cfg.max_in_flight_slots = 16;
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    for a in out.drain(..) {
        if let Action::Persist { id, .. } = a {
            r.handle(Timestamp(0), Input::Persisted(id)).unwrap();
        }
    }
    r.poll_actions(&mut out);
    out.clear();

    for i in 0..8u32 {
        r.propose(Timestamp(1), Bytes::from(format!("PUT k{i} v{i}"))).unwrap();
        r.poll_actions(&mut out);
        if i == 0 {
            assert!(
                out.iter().any(|a| matches!(a, Action::Persist { then, .. } if then.len() == 4)),
                "initial slot must gate RecordRequests behind Reservation Persist fence: {out:?}"
            );
            assert!(
                out.iter().all(|a| !matches!(a, Action::Send(_))),
                "gated sends must not bypass Persist fence: {out:?}"
            );
        }
        for a in out.drain(..) {
            if let Action::Persist { id, .. } = a {
                r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
            }
        }
        r.poll_actions(&mut out);
        out.clear();
    }

    r.handle_timeout(Timestamp(2_000_000_000)).unwrap();
    r.poll_actions(&mut out);
    let sends: Vec<&Outbound> =
        out.iter().filter_map(|a| if let Action::Send(o) = a { Some(o) } else { None }).collect();
    assert_eq!(sends.len(), 4, "8 slots x 4 peers should coalesce to 4 packets: {sends:?}");
    for o in sends {
        assert_eq!(peek_header(o.frame.head()).unwrap().msg_count, 8);
    }
}

fn bench_phase2_broadcast_and_coalesce(c: &mut Criterion) {
    verify_five_member_broadcast_zero_copy(4 << 10);
    verify_five_member_broadcast_zero_copy(64 << 10);
    verify_multi_slot_coalesce_and_fence();

    let mut g = c.benchmark_group("broadcast");
    g.throughput(Throughput::Elements(1));
    g.sampling_mode(SamplingMode::Flat);
    let p4k = Bytes::from(vec![0x42; 4 << 10]);
    g.bench_function("five_members_follower_4k", |b| {
        b.iter_custom(|iters| run_propose_to_commit(5, 1, &p4k, iters))
    });
    let p64k = Bytes::from(vec![0x42; 64 << 10]);
    g.bench_function("five_members_follower_64k", |b| {
        b.iter_custom(|iters| run_propose_to_commit(5, 1, &p64k, iters))
    });
    g.finish();

    let mut g = c.benchmark_group("coalesce");
    g.throughput(Throughput::Elements(8));
    g.bench_function("multi_slot_small_message_flush", |b| {
        b.iter_custom(|iters| {
            let mut r = replica(0, 5);
            let mut out = Vec::new();
            r.poll_actions(&mut out);
            for a in out.drain(..) {
                if let Action::Persist { id, .. } = a {
                    r.handle(Timestamp(0), Input::Persisted(id)).unwrap();
                }
            }
            r.poll_actions(&mut out);
            out.clear();

            for i in 0..8u32 {
                r.propose(Timestamp(1), Bytes::from(format!("PUT k{i} v{i}"))).unwrap();
                r.poll_actions(&mut out);
                for a in out.drain(..) {
                    if let Action::Persist { id, .. } = a {
                        r.handle(Timestamp(1), Input::Persisted(id)).unwrap();
                    }
                }
                r.poll_actions(&mut out);
                out.clear();
            }

            let mut now = 2_000_000_000u64;
            let start = std::time::Instant::now();
            for _ in 0..iters {
                r.handle_timeout(Timestamp(now)).unwrap();
                r.poll_actions(&mut out);
                black_box(out.len());
                out.clear();
                now += 2_000_000_000;
            }
            start.elapsed()
        })
    });
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
