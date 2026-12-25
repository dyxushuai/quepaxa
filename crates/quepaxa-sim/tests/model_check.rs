//! Delay-bounded model checking of the real replica.

use quepaxa_sim::model::{ModelConfig, ModelReport, check};

fn assert_bounded_complete(report: &ModelReport, cfg: &ModelConfig) {
    assert!(
        report.states < cfg.max_states && (report.exhausted || report.depth_limited > 0),
        "model check did not finish bounded exploration: {report:?}"
    );
    assert_eq!(
        report.exhausted,
        report.depth_limited == 0,
        "report.exhausted must match depth_limited == 0: {report:?}"
    );
}

fn budget(default: usize) -> usize {
    std::env::var("QPX_MODEL_STATES").ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

fn depth(default: usize) -> usize {
    std::env::var("QPX_MODEL_DEPTH").ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

/// Per-scenario deviation budget; nightly adds `QPX_MODEL_EXTRA_DEVIATIONS` to each.
fn deviations(default: u32) -> u32 {
    let extra: u32 =
        std::env::var("QPX_MODEL_EXTRA_DEVIATIONS").ok().and_then(|s| s.parse().ok()).unwrap_or(0);
    default + extra
}

#[test]
fn leader_and_follower_writes_with_a_crash_are_safe() {
    let cfg = ModelConfig {
        nodes: 3,
        proposals: vec![0, 1],
        deviations: deviations(1),
        crashes: 1,
        max_depth: depth(200),
        max_states: budget(1_000_000),
        ..ModelConfig::new(Vec::new(), 0, 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    // Every schedule within the bounds is explored (states at the depth bound are shown to
    // settle under the default schedule), whatever bounds the run uses.
    assert_bounded_complete(&report, &cfg);
}

/// Targets the durability rules: one leader write, a crash that may lose any suffix of the
/// write in progress, and two deviations (enough to partition the leader after it decides).
#[test]
fn leader_write_survives_a_crash_and_a_partition() {
    let cfg = ModelConfig {
        nodes: 3,
        proposals: vec![0],
        deviations: deviations(2),
        crashes: 1,
        max_depth: depth(200),
        max_states: budget(10_000_000),
        ..ModelConfig::new(Vec::new(), 0, 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
}

#[test]
fn contending_followers_are_safe() {
    let cfg = ModelConfig {
        nodes: 3,
        proposals: vec![1, 2],
        deviations: deviations(2),
        crashes: 0,
        max_depth: depth(200),
        max_states: budget(1_000_000),
        ..ModelConfig::new(Vec::new(), 0, 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    // Every schedule within the bounds is explored (states at the depth bound are shown to
    // settle under the default schedule), whatever bounds the run uses.
    assert_bounded_complete(&report, &cfg);
}

/// A read at another replica, requested once a write is acknowledged, must cover it, under
/// a crash (that may lose an unsynced register) and a partition of any replica.
#[test]
fn a_read_after_an_acknowledged_write_covers_it() {
    let cfg = ModelConfig {
        nodes: 3,
        proposals: vec![0],
        reads: vec![2],
        deviations: deviations(1),
        crashes: 1,
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(Vec::new(), 0, 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
}

const MS: u64 = 1_000_000;

/// The leader goes silent once it has committed a write from each follower: they suspect
/// it, and the next member (the deputy) proposes the other follower's write.
#[test]
fn a_silent_leader_hands_follower_writes_to_a_deputy() {
    let cfg = ModelConfig {
        later: vec![2],
        silenced: Some(0),
        link_delay: 2 * MS,
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![1, 2], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.served > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.deputy > 0 && report.hedged > 0, "{report:?}");
}

/// A read at the deputy, requested once a first write is acknowledged, covers it while the
/// leader goes silent and another write is handed on to the deputy.
#[test]
fn a_read_while_writes_go_to_the_deputy_covers_it() {
    let cfg = ModelConfig {
        later: vec![2],
        reads: vec![1],
        silenced: Some(0),
        link_delay: 2 * MS,
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![1, 2], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.served > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.deputy > 0, "{report:?}");
}

/// The leader's disk is slower than every timeout: the followers commit without it, and it
/// steps aside, handing its own write on.
#[test]
fn a_leader_stuck_on_its_disk_steps_aside() {
    let cfg = ModelConfig {
        slow_disk: Some(0),
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![0, 1], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.stepped_aside > 0, "{report:?}");
}

/// The leader's messages are slower than every timeout: a follower hedges its write.
#[test]
fn a_slow_leader_is_hedged_around() {
    let cfg = ModelConfig {
        slow_net: Some(0),
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![1], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.hedged > 0, "{report:?}");
}

/// A spare replaces the leader while a write commits, with a crash-restart anywhere (losing
/// any suffix of the write in progress): every replica applies the same change in the same
/// slot. Nightly's extra deviation adds a partition, a lost message or a reordering.
#[test]
fn a_member_replaced_during_a_write_with_a_crash_is_agreed() {
    replace_a_member(deviations(0), 1);
}

/// The same change with any one deviation: a partition of any replica, a lost or duplicated
/// message, a reordering or an early timer.
#[test]
fn a_member_replaced_during_a_write_with_a_partition_is_agreed() {
    replace_a_member(deviations(1), 0);
}

fn replace_a_member(deviations: u32, crashes: u32) {
    let cfg = ModelConfig {
        spares: 1,
        reconfigure: Some((1, vec![1, 2, 3])),
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![2], deviations, crashes)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.served > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.reconfigured > 0, "{report:?}");
}

/// A spare joins the three members while a write commits, with a crash-restart anywhere:
/// every replica applies the four members asked for in the same slot, and the spare catches
/// up with the log. Nightly's extra deviation adds a partition, a loss or a reordering.
#[test]
fn a_cluster_grown_during_a_write_with_a_crash_is_agreed() {
    let report = resize(1, vec![0, 1, 2, 3], deviations(0), 1);
    assert!(report.complete > 0, "the spare caught up: {report:?}");
}

/// The same growth with any one deviation.
#[test]
fn a_cluster_grown_during_a_write_with_a_partition_is_agreed() {
    let report = resize(1, vec![0, 1, 2, 3], deviations(1), 0);
    assert!(report.complete > 0, "the spare caught up: {report:?}");
}

/// A member leaves the three while a write commits, with a crash-restart anywhere: every
/// replica, the removed one included, applies the two members asked for in the same slot.
#[test]
fn a_cluster_shrunk_during_a_write_with_a_crash_is_agreed() {
    resize(0, vec![0, 1], deviations(0), 1);
}

/// The same shrink with any one deviation.
#[test]
fn a_cluster_shrunk_during_a_write_with_a_partition_is_agreed() {
    resize(0, vec![0, 1], deviations(1), 0);
}

fn resize(spares: usize, members: Vec<usize>, deviations: u32, crashes: u32) -> ModelReport {
    let cfg = ModelConfig {
        spares,
        reconfigure: Some((1, members)),
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![2], deviations, crashes)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.served > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.reconfigured > 0, "{report:?}");
    report
}

/// Only the leader order changes, during a write, with any one deviation: every replica
/// applies the new order in the same slot and the write commits.
#[test]
fn a_leader_order_change_during_a_write_is_agreed() {
    let cfg = ModelConfig {
        reconfigure: Some((1, vec![2, 0, 1])),
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![0], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.served > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.reconfigured > 0, "{report:?}");
}

/// Two replicas each propose a change computed from the same configuration, with a
/// crash-restart anywhere: whichever is decided second is ignored everywhere, and what is in
/// force is one of the two (a change built on an outdated configuration never applies).
#[test]
fn of_two_rival_changes_only_the_first_decided_applies() {
    let cfg = ModelConfig {
        reconfigure: Some((0, vec![1, 0, 2])),
        rival: Some((2, vec![2, 1, 0])),
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![], deviations(0), 1)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.served > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.reconfigured > 0, "{report:?}");
}

/// Three replicas, follower `n1` with `inline_batch_bytes = 64` (its >64B write disseminates
/// `Data` and forwards a `Ref` to leader `n0`). `n1`'s initial `Data` to recorder `n2` is
/// lost; `n0` and `n1` decide the slot, then origin `n1` crashes. Recorder `n2` parks the
/// request (rule R), fetches the batch from the surviving holder `n0`, applies the slot
/// (`emitted == committed`), and serves a linearizable read covering it.
#[test]
fn lost_data_decided_by_others_fetches_and_applies_after_origin_crashes() {
    let cfg = ModelConfig {
        reads: vec![2],
        inline_batch_bytes: 64,
        drop_data_to: Some(2),
        crash_after_warmup: Some(1),
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![1], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.parked > 0 && report.fetches > 0, "{report:?}");
}

/// Variant: follower `n1`'s `Data` to recorder `n2` is lost, and requester `n0` crashes while
/// `n2` holds its parked record request. `n2` rotates its `Fetch` from crashed requester `n0`
/// to origin `n1`, unparks, and `{n1, n2}` decide and apply the write.
#[test]
fn requester_crashes_while_recorder_is_parked_rotates_fetch_and_commits() {
    let cfg = ModelConfig {
        inline_batch_bytes: 64,
        drop_data_to: Some(2),
        crash_on_parked: Some(0),
        link_delay: 2 * MS,
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![1], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.parked > 0 && report.fetches > 0 && report.fetch_retries > 0, "{report:?}");
}

/// Compaction variant: recorder `n2` misses `n1`'s `Data`, and holders `n0` and `n1` compact
/// past `n2`'s emitted prefix before `n2`'s fetch is answered; `n2` receives `Compacted`,
/// installs the snapshot, and serves the linearizable read.
#[test]
fn replica_missing_content_whose_holders_compact_installs_snapshot() {
    let cfg = ModelConfig {
        reads: vec![2],
        inline_batch_bytes: 64,
        drop_data_to: Some(2),
        compact_on_commit: true,
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![1], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.complete > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
    assert!(report.snapshots_installed > 0, "{report:?}");
}

/// Non-voting observer replica (`n3`, outside `{0, 1, 2}` and never added): serves a
/// linearizable read covering a write with any deviation or crash, including across a
/// leader-order reconfiguration (where it must never retire).
#[test]
fn observer_serves_linearizable_reads_with_a_partition_or_crash() {
    for (deviations, crashes, reconfigure) in
        [(deviations(1), 0, None), (deviations(0), 1, None), (deviations(1), 0, Some((0, vec![1, 2, 0])))]
    {
        let cfg = ModelConfig {
            spares: 1,
            reads: vec![3],
            reconfigure,
            max_depth: depth(200),
            max_states: budget(2_000_000),
            ..ModelConfig::new(vec![0], deviations, crashes)
        };
        let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
        println!("{report:?}");
        assert!(report.served > 0, "{report:?}");
        assert_bounded_complete(&report, &cfg);
    }
}

/// Directed `(from, to)` asymmetric link cuts during concurrent writes stay linearizable and
/// converge once healed.
#[test]
fn asymmetric_directed_partition_is_safe_and_serves() {
    let cfg = ModelConfig {
        asymmetric_partitions: true,
        max_depth: depth(200),
        max_states: budget(2_000_000),
        ..ModelConfig::new(vec![0, 1], deviations(1), 0)
    };
    let report = check(&cfg).unwrap_or_else(|e| panic!("{e}"));
    println!("{report:?}");
    assert!(report.asymmetric_cuts > 0, "{report:?}");
    assert!(report.served > 0, "{report:?}");
    assert_bounded_complete(&report, &cfg);
}
