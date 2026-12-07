use proptest::prelude::*;

use super::*;

proptest! {
    #[test]
    fn build_ladder_and_bounds_hold(
        max_w in 1u32..=128,
        max_batch in any::<u32>(),
        t0 in any::<u64>(),
    ) {
        let tuner = PipelineTuner::new(max_w, max_batch, Timestamp(t0));
        prop_assert_eq!(tuner.current(), 1);
        prop_assert!((1..=MAX_LADDER).contains(&tuner.ladder_len));
        prop_assert_eq!(tuner.ladder[0], 1);
        prop_assert_eq!(tuner.ladder[tuner.ladder_len - 1], tuner.max_w);
        for i in 1..tuner.ladder_len {
            prop_assert!(tuner.ladder[i - 1] < tuner.ladder[i]);
        }
    }

    #[test]
    fn finish_window_probe_never_panics_and_stays_bounded(
        max_w in 1u32..=64,
        max_batch in any::<u32>(),
        t0 in any::<u64>(),
        current_seed in 1u32..=64,
        origin_seed in 1u32..=64,
        origin_score in any::<u64>(),
        origin_lag in any::<u64>(),
        win_bytes in any::<u64>(),
        win_slots in any::<u32>(),
        win_distress in any::<bool>(),
        min_rtt in any::<u64>(),
        baseline_score in any::<u64>(),
        baseline_lag in any::<u64>(),
        baseline_bpr in any::<u128>(),
        sample in any::<u64>(),
        elapsed in any::<u64>(),
        slot_rtt_ns in any::<u64>(),
        now in any::<u64>(),
    ) {
        let current = ((current_seed - 1) % max_w) + 1;
        let origin = ((origin_seed - 1) % max_w) + 1;
        let mut tuner = PipelineTuner::new(max_w, max_batch, Timestamp(t0));
        tuner.current = current;
        tuner.mode = Mode::Probe { origin, origin_score, origin_lag };
        tuner.win_bytes = win_bytes;
        tuner.win_slots = win_slots;
        tuner.win_distress = win_distress;
        tuner.min_rtt = min_rtt;
        tuner.baseline_score = baseline_score;
        tuner.baseline_lag = baseline_lag;
        tuner.baseline_bpr = baseline_bpr;
        tuner.residences.push(sample);

        let changed = tuner.finish_window(elapsed, slot_rtt_ns, Timestamp(now));
        prop_assert!(tuner.current() >= 1 && tuner.current() <= tuner.max_w);
        if let Some(next) = changed {
            prop_assert_eq!(next, tuner.current());
        }
    }

    #[test]
    fn state_transitions_preserve_window_bounds(
        max_w in 1u32..=64,
        max_batch in any::<u32>(),
        t0 in any::<u64>(),
        cur_seed in 1u32..=64,
        dt in any::<u64>(),
        op in 0u8..6,
        arg_u32 in any::<u32>(),
        arg_u64_a in any::<u64>(),
        arg_u64_b in any::<u64>(),
        arg_u64_c in any::<u64>(),
    ) {
        let mut tuner = PipelineTuner::new(max_w, max_batch, Timestamp(t0));
        tuner.current = ((cur_seed - 1) % max_w) + 1;
        let now = Timestamp(t0.saturating_add(dt));
        match op {
            0 => {
                let _ = tuner.on_saturated(now);
            }
            1 => {
                let _ = tuner.on_distress(now);
            }
            2 => {
                let _ = tuner.on_slot_committed(arg_u32, arg_u64_a, arg_u64_b, now);
            }
            3 => {
                tuner.note_decided(Slot(arg_u64_a), now);
            }
            4 => {
                let _ = tuner.on_peer_commit(NodeId(arg_u32), arg_u64_a, arg_u64_b, now, arg_u64_c);
            }
            _ => {
                tuner.reset(arg_u32, now);
            }
        }
        prop_assert!(tuner.current() >= 1 && tuner.current() <= tuner.max_w);
    }

    #[test]
    fn peer_tracker_ignores_out_of_order_commits(
        t0 in any::<u64>(),
        silence_limit in any::<u64>(),
        dt_frac in 0u64..=1000,
        first_slot in any::<u64>(),
        prev_c in 1u64..=u64::MAX,
        stale_delta in 1u64..=1024,
        local_c in any::<u64>(),
        draining in any::<bool>(),
        abort_a in proptest::option::of(any::<u64>()),
        abort_b in proptest::option::of(any::<u64>()),
    ) {
        let mut tracker = PeerTracker::new();
        let peer = NodeId(1);
        let dt = if silence_limit == 0 { 0 } else { (u128::from(silence_limit) * u128::from(dt_frac) / 1000) as u64 };
        let t1 = Timestamp(t0.saturating_add(dt));
        let stale_c = prev_c.saturating_sub(stale_delta.min(prev_c));
        prop_assert!(stale_c < prev_c);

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
            abort_a,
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
            draining,
            abort_b,
        );
        prop_assert!(out.is_none());
        prop_assert_eq!(tracker.peer_state(peer), before);
    }
}
