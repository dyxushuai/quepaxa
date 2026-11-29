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
    match kani::any::<u8>() % 4 {
        0 => {
            let _ = tuner.on_saturated(now);
        }
        1 => {
            let _ = tuner.on_distress(now);
        }
        2 => {
            let _ = tuner.on_slot_committed(kani::any(), kani::any(), kani::any(), now);
        }
        _ => {
            tuner.reset(kani::any(), now);
        }
    }
    assert!(tuner.current() >= 1 && tuner.current() <= tuner.max_w);
}
