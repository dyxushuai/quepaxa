use super::*;

#[kani::proof]
fn build_ladder_and_bounds_hold() {
    let max_w: u32 = kani::any();
    kani::assume((1..=128).contains(&max_w));
    let tuner = PipelineTuner::new(max_w, kani::any(), Timestamp(kani::any()));

    assert!(tuner.current() == 1);
    assert!(tuner.ladder_len >= 1 && tuner.ladder_len <= MAX_LADDER);
    assert!(tuner.ladder[0] == 1);
    assert!(tuner.ladder[tuner.ladder_len - 1] == tuner.max_w);
    let mut i = 1;
    while i < tuner.ladder_len {
        assert!(tuner.ladder[i - 1] < tuner.ladder[i]);
        i += 1;
    }
}

#[kani::proof]
#[kani::unwind(10)]
fn finish_window_probe_never_panics_and_stays_bounded() {
    let max_w: u32 = kani::any();
    kani::assume((1..=64).contains(&max_w));
    let mut tuner = PipelineTuner::new(max_w, kani::any(), Timestamp(kani::any()));

    let current: u32 = kani::any();
    let origin: u32 = kani::any();
    kani::assume((1..=max_w).contains(&current));
    kani::assume((1..=max_w).contains(&origin));
    tuner.current = current;
    tuner.mode = Mode::Probe { origin, origin_score: kani::any(), origin_lag: kani::any() };
    tuner.win_bytes = kani::any();
    tuner.win_slots = kani::any();
    tuner.win_distress = kani::any();
    tuner.min_rtt = kani::any();
    tuner.baseline_score = kani::any();
    tuner.baseline_lag = kani::any();
    tuner.baseline_bpr = kani::any();
    tuner.residences.push(kani::any());

    let changed = tuner.finish_window(kani::any(), kani::any(), Timestamp(kani::any()));
    assert!(tuner.current() >= 1 && tuner.current() <= tuner.max_w);
    if let Some(next) = changed {
        assert!(next == tuner.current());
    }
}

#[kani::proof]
#[kani::unwind(10)]
fn state_transitions_preserve_window_bounds() {
    let max_w: u32 = kani::any();
    kani::assume((1..=64).contains(&max_w));
    let t0: u64 = kani::any();
    let mut tuner = PipelineTuner::new(max_w, kani::any(), Timestamp(t0));
    let cur: u32 = kani::any();
    kani::assume((1..=max_w).contains(&cur));
    tuner.current = cur;

    let now = Timestamp(t0.saturating_add(kani::any()));
    match kani::any::<u8>() % 6 {
        0 => {
            let _ = tuner.on_saturated(now);
        }
        1 => {
            let _ = tuner.on_distress(now);
        }
        2 => {
            let _ = tuner.on_slot_committed(kani::any(), kani::any(), kani::any(), now);
        }
        3 => {
            tuner.note_decided(Slot(kani::any()), now);
        }
        4 => {
            let _ = tuner.on_peer_commit(NodeId(kani::any()), kani::any(), kani::any(), now, kani::any());
        }
        _ => {
            tuner.reset(kani::any(), now);
        }
    }
    assert!(tuner.current() >= 1 && tuner.current() <= tuner.max_w);
}

#[kani::proof]
#[kani::unwind(10)]
fn peer_tracker_ignores_out_of_order_commits() {
    let mut tracker = PeerTracker::new();
    let peer = NodeId(1);
    let t0: u64 = kani::any();
    let dt: u64 = kani::any();
    let silence_limit: u64 = kani::any();
    kani::assume(dt <= silence_limit);
    let t1 = Timestamp(t0.saturating_add(dt));

    let first_slot: u64 = kani::any();
    let prev_c: u64 = kani::any();
    let stale_c: u64 = kani::any();
    let local_c: u64 = kani::any();
    kani::assume(stale_c < prev_c);

    tracker.note_decided(Slot(first_slot), Timestamp(t0));
    let _ = tracker.observe(
        PeerReport {
            peer,
            committed: prev_c,
            local_committed: local_c,
            now: Timestamp(t0),
            silence_limit_ns: silence_limit,
        },
        false,
        Some(kani::any()),
    );
    let before = tracker.peer_state(peer);

    let out = tracker.observe(
        PeerReport {
            peer,
            committed: stale_c,
            local_committed: local_c,
            now: t1,
            silence_limit_ns: silence_limit,
        },
        false,
        Some(kani::any()),
    );
    assert!(out.is_none());
    assert!(tracker.peer_state(peer) == before);
}
