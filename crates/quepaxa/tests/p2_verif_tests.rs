//! Regression tests for P2 verification audit (Verif-H4 mutant kills).

mod common;

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use bytes::Bytes;
use common::{T0, drain, msg, settle};
use quepaxa::{Action, Config, Input, NodeId, OutboundClass, PersistId, Replica, Timestamp};

fn tuned_cfg(id: u32) -> Config {
    let mut cfg =
        Config::new([11; 16], NodeId(id), vec![NodeId(0), NodeId(1), NodeId(2)], [id as u8 + 1; 32]);
    cfg.tune_in_flight_slots = true;
    cfg.max_in_flight_slots = 4;
    cfg.max_batch_bytes = 256;
    cfg.inline_batch_bytes = 256;
    cfg.retransmit_interval = Duration::from_millis(10);
    cfg.hedge_min = Duration::from_millis(1);
    cfg.hedge_max = Duration::from_millis(100);
    cfg
}

fn pump_from_timed(rs: &mut [Replica], root_idx: usize, start_at: Timestamp, commit_at: Timestamp) {
    let mut q: VecDeque<(usize, Timestamp, Input)> = VecDeque::new();
    let push_actions =
        |idx: usize, ts: Timestamp, actions: Vec<Action>, q: &mut VecDeque<(usize, Timestamp, Input)>| {
            for a in actions {
                match a {
                    Action::Persist { id, then, .. } => {
                        for o in then {
                            let (to, inp) = msg(o);
                            q.push_back((to, ts, inp));
                        }
                        q.push_back((idx, ts, Input::Persisted(id)));
                    }
                    Action::Send(o) => {
                        let (to, inp) = msg(o);
                        q.push_back((to, ts, inp));
                    }
                    _ => {}
                }
            }
        };
    let init = drain(&mut rs[root_idx]);
    push_actions(root_idx, start_at, init, &mut q);
    while let Some((idx, ts, inp)) = q.pop_front() {
        rs[idx].handle(ts, inp).unwrap();
        let next_ts = commit_at.max(ts);
        let out = drain(&mut rs[idx]);
        push_actions(idx, next_ts, out, &mut q);
    }
}

/// Seeds `r1`'s `commit_latency` and `reply_delay(0)` so `silence_wait(0) < hedge_delay`
/// and `suspect_target()` fires once leader 0 goes silent.
fn seed_r1_latency_via_r0(rs: &mut [Replica]) {
    // r1 proposes at t=1ms -> forwards to r0. Deliver Forward to r0 at t=6ms (reply_delay=20ms after Decided).
    rs[1].propose(Timestamp(1_000_000), Bytes::from_static(b"seed_lat")).unwrap();
    let mut q: VecDeque<(usize, Timestamp, Input)> = VecDeque::new();
    for a in drain(&mut rs[1]) {
        if let Action::Send(o) = a {
            let (to, inp) = msg(o);
            q.push_back((to, Timestamp(6_000_000), inp));
        }
    }
    while let Some((idx, ts, inp)) = q.pop_front() {
        rs[idx].handle(ts, inp).unwrap();
        let out_ts = if idx == 0 { Timestamp(21_000_000) } else { ts };
        for a in drain(&mut rs[idx]) {
            match a {
                Action::Persist { id, then, .. } => {
                    for o in then {
                        let (to, i) = msg(o);
                        q.push_back((to, out_ts, i));
                    }
                    q.push_back((idx, out_ts, Input::Persisted(id)));
                }
                Action::Send(o) => {
                    let (to, i) = msg(o);
                    q.push_back((to, out_ts, i));
                }
                _ => {}
            }
        }
    }
}

#[test]
fn follower_hedge_with_tuner_enabled_uses_base_window_not_active_window() {
    let mut rs = [
        Replica::bootstrap(tuned_cfg(0), T0).unwrap(),
        Replica::bootstrap(tuned_cfg(1), T0).unwrap(),
        Replica::bootstrap(tuned_cfg(2), T0).unwrap(),
    ];
    for r in &mut rs {
        let _ = settle(r, &mut Vec::new());
    }
    assert_eq!(rs[1].metrics().in_flight_slots, 1);

    seed_r1_latency_via_r0(&mut rs);

    // Propose first entry at 100ms -> forwarded to leader 0 (silent).
    rs[1].propose(Timestamp(100_000_000), Bytes::from_static(b"first")).unwrap();
    let _ = drain(&mut rs[1]);

    // Advance past silence_wait (sigma = 40ms) so follower 1 suspects leader 0 (`direct == true`) and starts slot 1.
    rs[1].handle_timeout(Timestamp(150_000_000)).unwrap();
    let first_slot = drain(&mut rs[1]);
    assert_eq!(rs[1].metrics().suspicions, 1);
    assert!(
        first_slot.iter().any(|a| matches!(a, Action::Send(o) if o.to == NodeId(2))),
        "suspecting follower must broadcast slot 1 RecordRequest to peer 2"
    );

    // With `as_leader = leads_now() && direct` (false), driving_window(false) = max_in_flight_slots = 4,
    // so a second entry immediately starts slot 2 (sending RecordRequest to peer 2) instead of
    // capping at active_window() = 1.
    rs[1].propose(Timestamp(150_000_000), Bytes::from_static(b"second")).unwrap();
    let second_slot = drain(&mut rs[1]);
    assert!(
        second_slot.iter().any(
            |a| matches!(a, Action::Send(o) if o.to == NodeId(2) && o.class() == OutboundClass::Consensus)
        ),
        "hedging follower must use base window (> 1), not active_window() == 1"
    );
}

#[test]
fn follower_start_while_hedging_does_not_arm_leader_slot_pacing() {
    let mut rs = [
        Replica::bootstrap(tuned_cfg(0), T0).unwrap(),
        Replica::bootstrap(tuned_cfg(1), T0).unwrap(),
        Replica::bootstrap(tuned_cfg(2), T0).unwrap(),
    ];
    for r in &mut rs {
        let _ = settle(r, &mut Vec::new());
    }

    // Seed r1's RTT estimate without starting any leader slot on r1.
    rs[1].note_peer_rtt(Timestamp(1_000_000), NodeId(0), 40_000_000);

    // Slot 0: schedule LeaderOrder [1, 2, 0] (takes effect at slot 64 = LAG).
    rs[0].propose_leader_order(Timestamp(1_000_000), vec![NodeId(1), NodeId(2), NodeId(0)]).unwrap();
    pump_from_timed(&mut rs, 0, Timestamp(2_000_000), Timestamp(2_000_000));

    // Slot 1: seed r1's commit_latency & reply_delay(0) via r0.
    seed_r1_latency_via_r0(&mut rs);

    // Advance slots 2..=62 via leader r0 so committed == 63 (r0 still leads slot 63; r1 leads slot 64).
    for s in 2..=62u64 {
        let ts = Timestamp(22_000_000 + s * 1_000);
        rs[0].propose(ts, Bytes::from_static(b"pad")).unwrap();
        pump_from_timed(&mut rs, 0, ts, ts);
    }
    assert_eq!(rs[1].commit_index(), 63);

    // At 100ms, follower r1 proposes "s63" (forwarded to r0, not delivered); at 150ms (> sigma = 40ms)
    // r1 suspects r0 (`!leads_now() && proposes_directly()`) and starts slot 63.
    rs[1].propose(Timestamp(100_000_000), Bytes::from_static(b"s63")).unwrap();
    let _ = drain(&mut rs[1]);
    rs[1].handle_timeout(Timestamp(150_000_000)).unwrap();
    assert_eq!(rs[1].metrics().suspicions, 1);
    let mut slot63_msgs = Vec::new();
    for a in drain(&mut rs[1]) {
        match a {
            Action::Persist { id, .. } => slot63_msgs.push((1usize, Input::Persisted(id))),
            Action::Send(o) => slot63_msgs.push(msg(o)),
            _ => {}
        }
    }

    // Also start slot 64 on r1 at 150ms (still !leads_now()), holding its network sends so slot 64
    // stays active in r1.proposers when slot 63 commits, while still acknowledging its Reservation persist.
    rs[1].propose(Timestamp(150_000_000), Bytes::from_static(b"s64")).unwrap();
    let mut held_persists: BTreeSet<PersistId> = BTreeSet::new();
    for a in drain(&mut rs[1]) {
        if let Action::Persist { id, .. } = a {
            held_persists.insert(id);
            slot63_msgs.push((1usize, Input::Persisted(id)));
        }
    }

    // Complete slot 63 via slot63_msgs at 151ms so r1.commit_index() advances to 64 (r1 becomes leader)
    // while slot 64 remains active in r1.proposers.
    let mut q: VecDeque<(usize, Input)> = slot63_msgs.into_iter().collect();
    while let Some((idx, inp)) = q.pop_front() {
        let drop_held_then = idx == 1 && matches!(inp, Input::Persisted(pid) if held_persists.contains(&pid));
        rs[idx].handle(Timestamp(151_000_000), inp).unwrap();
        let stop_r1_sends = idx == 1 && (rs[1].commit_index() >= 64 || drop_held_then);
        for a in drain(&mut rs[idx]) {
            match a {
                Action::Persist { id, then, .. } => {
                    if !stop_r1_sends {
                        for o in then {
                            q.push_back(msg(o));
                        }
                    }
                    q.push_back((idx, Input::Persisted(id)));
                }
                Action::Send(o) if !stop_r1_sends => q.push_back(msg(o)),
                _ => {}
            }
        }
    }
    assert_eq!(rs[1].commit_index(), 64);

    // Raise r1's window to 4; because slot 64 started while r1 was not leader, last_slot_started
    // must still be None, so proposing at 151ms (within 8.75ms of 150ms) must immediately start slot 65.
    rs[1].set_in_flight_slots(4).unwrap();
    rs[1].propose(Timestamp(151_000_000), Bytes::from_static(b"s65")).unwrap();
    let actions65 = drain(&mut rs[1]);
    assert!(
        actions65.iter().any(|a| {
            matches!(a, Action::Send(o) if o.class() == OutboundClass::Consensus)
                || matches!(a, Action::Persist { then, .. } if then.iter().any(|o| o.class() == OutboundClass::Consensus))
        }),
        "follower slot start must not arm leader slot_pace_at"
    );
}
