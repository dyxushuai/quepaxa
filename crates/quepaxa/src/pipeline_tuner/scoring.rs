//! Window scoring, demand floor, and ladder math for [`super::PipelineTuner`].

pub(super) const MAX_LADDER: usize = 8;
pub(super) const MIN_SLOTS: u32 = 8;
pub(super) const MIN_LOW_RATE_SLOTS: u32 = 4;
pub(super) const MIN_PROBE_NS: u64 = 120_000_000;
pub(super) const MAX_PROBE_NS: u64 = 500_000_000;
pub(super) const MIN_EXPLOIT_NS: u64 = 400_000_000;
pub(super) const MAX_EXPLOIT_NS: u64 = 800_000_000;
pub(super) const MAX_WINDOW_NS: u64 = 2_000_000_000;
pub(super) const EARLY_ABORT_LAG_SLACK_NS: u64 = 60_000_000;
pub(super) const PROBE_LAG_SLACK_NS: u64 = 40_000_000;
/// Minimum absolute leader-residence gain required for an upward latency probe (10 ms),
/// preventing LAN clusters from trading 1–2 ms batch-wait jitter for 4x–8x fsync churn.
const UP_GAIN_SLACK_NS: u64 = 10_000_000;
const DOWN_TOL_SLACK_NS: u64 = 5_000_000;
const REGIME_SCORE_SLACK_NS: u64 = 10_000_000;
const REGIME_BPR_SLACK_BYTES: u128 = 32_768;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(super) enum Mode {
    Warmup,
    Exploit,
    DrainProbe { origin: u32, origin_score: u64, origin_lag: u64 },
    Probe { origin: u32, origin_score: u64, origin_lag: u64 },
}

#[derive(Clone, Copy)]
pub(super) struct ProbeEval {
    pub(super) upward: bool,
    pub(super) distress: bool,
    pub(super) score: u64,
    pub(super) origin_score: u64,
    pub(super) peer_lag: u64,
    pub(super) origin_lag: u64,
    pub(super) current: u32,
    pub(super) w_floor: u32,
}

pub(super) fn min_window_duration(mode: Mode, slot_rtt_ns: u64) -> u64 {
    match mode {
        Mode::Probe { .. } => slot_rtt_ns.saturating_mul(4).clamp(MIN_PROBE_NS, MAX_PROBE_NS),
        Mode::Warmup | Mode::Exploit | Mode::DrainProbe { .. } => {
            slot_rtt_ns.saturating_mul(6).clamp(MIN_EXPLOIT_NS, MAX_EXPLOIT_NS)
        }
    }
}

pub(super) fn update_min_rtt(min_rtt: u64, raw_rtt: u64, distress: bool) -> u64 {
    if min_rtt == 0 || raw_rtt < min_rtt {
        raw_rtt.max(1)
    } else if !distress {
        // Drift upward very slowly only on clean windows so genuine route changes track while
        // overload RTT spikes cannot inflate `w_floor`.
        min_rtt.saturating_add((raw_rtt - min_rtt) / 32).max(1)
    } else {
        min_rtt
    }
}

pub(super) fn demand_bpr_and_needed(
    win_bytes: u64,
    min_rtt: u64,
    elapsed: u64,
    max_batch_bytes: u32,
    max_w: u32,
) -> (u128, u32) {
    let bpr = (u128::from(win_bytes).saturating_mul(u128::from(min_rtt))) / u128::from(elapsed.max(1));
    let target_fill = ((u128::from(max_batch_bytes) * 3) / 8).max(64);
    let needed = bpr.div_ceil(target_fill).max(1).min(u128::from(max_w)) as u32;
    (bpr, needed)
}

pub(super) fn regime_shifted(score: u64, baseline_score: u64, bpr: u128, baseline_bpr: u128) -> bool {
    let score_shifted = score.abs_diff(baseline_score) > (baseline_score / 2).max(REGIME_SCORE_SLACK_NS);
    let bpr_shifted = bpr.abs_diff(baseline_bpr) > REGIME_BPR_SLACK_BYTES
        && (bpr > baseline_bpr.saturating_mul(2) || baseline_bpr > bpr.saturating_mul(2));
    score_shifted || bpr_shifted
}

pub(super) fn probe_won(eval: ProbeEval) -> bool {
    let lag_slack = (eval.origin_lag.saturating_mul(30) / 100).max(PROBE_LAG_SLACK_NS);
    let lag_ok = eval.peer_lag <= eval.origin_lag.saturating_add(lag_slack);
    if eval.upward {
        let gain_req = (eval.origin_score.saturating_mul(8) / 100).max(UP_GAIN_SLACK_NS);
        !eval.distress && lag_ok && eval.score.saturating_add(gain_req) <= eval.origin_score
    } else {
        let tol = (eval.origin_score.saturating_mul(5) / 100).max(DOWN_TOL_SLACK_NS);
        !eval.distress
            && lag_ok
            && eval.current >= eval.w_floor
            && eval.score <= eval.origin_score.saturating_add(tol)
    }
}

pub(super) fn build_ladder(max_w: u32) -> ([u32; MAX_LADDER], usize) {
    let mut ladder = [0u32; MAX_LADDER];
    let mut len = 0usize;
    let mut r = 1u32;
    while r <= max_w && len < MAX_LADDER {
        ladder[len] = r;
        len += 1;
        match r.checked_mul(2) {
            Some(next) => r = next,
            None => break,
        }
    }
    if len > 0 && ladder[len - 1] < max_w && len < MAX_LADDER {
        ladder[len] = max_w;
        len += 1;
    }
    (ladder, len)
}

pub(super) fn next_rung(ladder: &[u32], max_w: u32, w: u32) -> u32 {
    ladder.iter().copied().find(|&r| r > w).unwrap_or(max_w)
}

pub(super) fn prev_rung(ladder: &[u32], w: u32) -> u32 {
    ladder.iter().copied().take_while(|&r| r < w).last().unwrap_or(1)
}

pub(super) fn ceil_rung(ladder: &[u32], max_w: u32, needed: u32) -> u32 {
    ladder.iter().copied().find(|&r| r >= needed).unwrap_or(max_w)
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(10)]
    fn prove_ladder_strictly_increasing_and_bounded() {
        let max_w: u32 = kani::any();
        kani::assume((1..=64).contains(&max_w));
        let (ladder, len) = build_ladder(max_w);
        assert!(len >= 1 && len <= MAX_LADDER);
        assert_eq!(ladder[0], 1);
        assert_eq!(ladder[len - 1], max_w);
        for i in 1..len {
            assert!(ladder[i - 1] < ladder[i]);
            assert!(ladder[i] <= max_w);
        }
        let w: u32 = kani::any();
        kani::assume((1..=max_w).contains(&w));
        let next = next_rung(&ladder[..len], max_w, w);
        let prev = prev_rung(&ladder[..len], w);
        let ceil = ceil_rung(&ladder[..len], max_w, w);
        assert!(next >= w && next <= max_w);
        assert!(prev >= 1 && prev <= w);
        assert!(ceil >= w && ceil <= max_w);
    }

    #[kani::proof]
    fn prove_probe_won_never_accepts_distress_or_below_floor() {
        let eval = ProbeEval {
            upward: kani::any(),
            distress: kani::any(),
            score: kani::any(),
            origin_score: kani::any(),
            peer_lag: kani::any(),
            origin_lag: kani::any(),
            current: kani::any(),
            w_floor: kani::any(),
        };
        if probe_won(eval) {
            assert!(!eval.distress, "probe must never win under distress");
            if !eval.upward {
                assert!(eval.current >= eval.w_floor, "downward probe must respect w_floor");
            } else {
                assert!(eval.score <= eval.origin_score, "upward probe must improve score");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_min_rtt_tracks_floor_and_clean_upward_drift() {
        assert_eq!(update_min_rtt(0, 5_000_000, false), 5_000_000);
        assert_eq!(update_min_rtt(0, 5_000_000, true), 5_000_000);
        assert_eq!(update_min_rtt(0, 0, false), 1);
        assert_eq!(update_min_rtt(100, 0, false), 1);
        assert_eq!(update_min_rtt(100, 50, false), 50);
        assert_eq!(update_min_rtt(100, 50, true), 50);
        assert_eq!(update_min_rtt(100, 100, false), 100);
        assert_eq!(update_min_rtt(100, 164, false), 102);
        assert_eq!(update_min_rtt(100, 131, false), 100);
        assert_eq!(update_min_rtt(100, 164, true), 100);
    }

    #[test]
    fn regime_shifted_checks_exact_score_and_bpr_boundaries() {
        // REGIME_SCORE_SLACK_NS (10 ms) dominates when baseline_score / 2 <= 10 ms.
        assert!(!regime_shifted(20_000_000, 10_000_000, 0, 0));
        assert!(regime_shifted(20_000_001, 10_000_000, 0, 0));
        assert!(!regime_shifted(5_000_000, 15_000_000, 0, 0));
        assert!(regime_shifted(4_999_999, 15_000_000, 0, 0));

        // baseline_score / 2 dominates when > 10 ms.
        assert!(!regime_shifted(60_000_000, 40_000_000, 0, 0));
        assert!(regime_shifted(60_000_001, 40_000_000, 0, 0));
        assert!(!regime_shifted(20_000_000, 40_000_000, 0, 0));
        assert!(regime_shifted(19_999_999, 40_000_000, 0, 0));

        // bpr_shifted requires both abs_diff > 32_768 and a >2x ratio.
        assert!(!regime_shifted(100, 100, 33_768, 1_000));
        assert!(regime_shifted(100, 100, 33_769, 1_000));
        assert!(!regime_shifted(100, 100, 1_000, 33_768));
        assert!(regime_shifted(100, 100, 1_000, 33_769));
        assert!(!regime_shifted(100, 100, 100_000, 50_000));
        assert!(regime_shifted(100, 100, 100_001, 50_000));
        assert!(!regime_shifted(100, 100, 50_000, 100_000));
        assert!(regime_shifted(100, 100, 50_000, 100_001));
    }

    #[test]
    fn build_ladder_handles_zero_non_power_of_two_and_exact_power_of_two() {
        let (ladder, len) = build_ladder(0);
        assert_eq!(len, 0);
        assert_eq!(ladder, [0; MAX_LADDER]);

        let (ladder, len) = build_ladder(6);
        assert_eq!(len, 4);
        assert_eq!(&ladder[..len], &[1, 2, 4, 6]);

        let (ladder, len) = build_ladder(8);
        assert_eq!(len, 4);
        assert_eq!(&ladder[..len], &[1, 2, 4, 8]);
    }
}
