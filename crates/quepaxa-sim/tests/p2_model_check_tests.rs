//! Regression tests for Verif-H3: depth-aware DFS pruning, `depth_limited => !exhausted`,
//! and state fingerprint coverage (`snapshot`, `installed_snapshot`, `custody`, `required`).

use std::collections::BTreeMap;

use bytes::Bytes;
use quepaxa_sim::model::{DfsStep, ModelConfig, ModelProbe, check, explore_dfs};

#[derive(Clone, Copy)]
struct Node {
    id: u64,
    depth: usize,
}

#[test]
fn depth_blind_dfs_reexplores_shallower_arrival_and_prunes_deeper_or_equal() {
    // LIFO stack pops `A` before `B`:
    // - `0 -> A(1) -> C(2) -> S(3) -> D(4)` hits `max_depth = 4`, never reaching `Goal`.
    // - `0 -> B(1) -> S(2)` reaches `S` at depth 2 (< 3) and must NOT be pruned, allowing
    //   `S(2) -> D(3) -> Goal(4)` to reach `Goal` before the depth bound.
    const MAX_DEPTH: usize = 4;
    let edges: BTreeMap<u64, Vec<u64>> = BTreeMap::from([
        (0, vec![2, 1]), // push B(2) then A(1), so A(1) pops first
        (1, vec![3]),    // A -> C
        (3, vec![10]),   // C -> S (at depth 3)
        (2, vec![10]),   // B -> S (at depth 2)
        (10, vec![11]),  // S -> D
        (11, vec![99]),  // D -> Goal
    ]);

    let mut reached_goal = false;
    let mut s_expansions = 0usize;
    explore_dfs(
        Node { id: 0, depth: 0 },
        0,
        0,
        |n, _, _| {
            if n.id == 99 {
                reached_goal = true;
            }
            if n.depth >= MAX_DEPTH {
                return Ok(DfsStep::DepthLimited);
            }
            Ok(DfsStep::Expand(n))
        },
        |n, _, _, emit| {
            if n.id == 10 {
                s_expansions += 1;
            }
            if let Some(nexts) = edges.get(&n.id) {
                for &next_id in nexts {
                    let next = Node { id: next_id, depth: n.depth + 1 };
                    emit(next, next.id, next.depth, ());
                }
            }
            Ok(())
        },
    )
    .expect("explore_dfs succeeds");

    assert!(reached_goal, "shallower arrival at S(depth 2) must not be pruned by S(depth 3)");
    assert_eq!(s_expansions, 2, "S must be expanded at depth 3 and re-expanded at depth 2");

    // Conversely, once S is reached at depth 2, equal-or-deeper arrivals (depth 2 and 3) are pruned.
    let prune_edges: BTreeMap<u64, Vec<u64>> = BTreeMap::from([
        (0, vec![2, 3, 1]), // pops A(1) first, then D(3), then B(2)
        (1, vec![10]),      // A(1) -> S(2) (first)
        (3, vec![10]),      // D(1) -> S(2) (equal depth, must prune)
        (2, vec![4]),       // B(1) -> C(2)
        (4, vec![10]),      // C(2) -> S(3) (greater depth, must prune)
    ]);
    let mut pruned_expansions = 0usize;
    explore_dfs(
        Node { id: 0, depth: 0 },
        0,
        0,
        |n, _, _| Ok(DfsStep::Expand(n)),
        |n, _, _, emit| {
            if n.id == 10 {
                pruned_expansions += 1;
            }
            if let Some(nexts) = prune_edges.get(&n.id) {
                for &next_id in nexts {
                    let next = Node { id: next_id, depth: n.depth + 1 };
                    emit(next, next.id, next.depth, ());
                }
            }
            Ok(())
        },
    )
    .expect("explore_dfs succeeds");
    assert_eq!(pruned_expansions, 1, "equal or deeper re-arrivals at S must be pruned");
}

#[test]
fn depth_limited_run_marks_exhausted_false() {
    let cfg = ModelConfig { max_depth: 4, ..ModelConfig::new(vec![0], 0, 0) };
    let report = check(&cfg).expect("depth-limited model check settles cleanly");
    assert!(report.depth_limited > 0, "expected depth-limited leaves: {report:?}");
    assert!(!report.exhausted, "depth-limited exploration must not report exhausted: {report:?}");
}

#[test]
fn state_fingerprint_tracks_snapshot_installed_custody_and_required() {
    let cfg = ModelConfig { inline_batch_bytes: 64, ..ModelConfig::new(vec![0], 0, 0) };
    let mut probe = ModelProbe::new(&cfg).expect("probe state");
    let fp0 = probe.fingerprint();

    probe.set_snapshot(0, Some((0, Bytes::from_static(b"core-state"))));
    let fp1 = probe.fingerprint();
    assert_ne!(fp1, fp0, "fingerprint must change when node snapshot changes");

    probe.set_installed_snapshot(0, true);
    let fp2 = probe.fingerprint();
    assert_ne!(fp2, fp1, "fingerprint must change when installed_snapshot changes");

    let applied = probe.apply_queued_persist_to_custody().expect("apply persist to custody");
    assert!(applied, "expected queued persist record from initial propose");
    let fp3 = probe.fingerprint();
    assert_ne!(fp3, fp2, "fingerprint must change when custody changes");

    probe.push_required(Bytes::from_static(b"extra-required"));
    let fp4 = probe.fingerprint();
    assert_ne!(fp4, fp3, "fingerprint must change when required payloads change");
}
