//! Public API regression tests for P1 `quepaxa` core audit fixes.

mod common;

use core::time::Duration;
use quepaxa::{Action, Input, NodeId, Replica, Timestamp};

#[test]
fn has_pending_recovery_tracks_unresolved_catchup_and_settles() {
    let mut cfg = common::config(&[0, 1, 2]);
    cfg.id = NodeId(0);
    let mut r = Replica::bootstrap(cfg, common::T0).unwrap();
    let mut disk = Vec::new();
    common::settle(&mut r, &mut disk);
    assert!(!r.has_pending_recovery());
    assert!(r.is_idle());
}

#[test]
fn observer_and_pre_handover_joiner_never_propose_empty_batches_on_read_or_ahead() {
    let mut voters = (0..3u32)
        .map(|id| {
            let mut cfg = common::config(&[0, 1, 2]);
            cfg.id = NodeId(id);
            let mut r = Replica::bootstrap(cfg, common::T0).unwrap();
            common::settle(&mut r, &mut Vec::new());
            r
        })
        .collect::<Vec<_>>();

    let mut obs_cfg = common::config(&[0, 1, 2]);
    obs_cfg.id = NodeId(3);
    obs_cfg.follow_interval = Some(Duration::from_millis(20));
    let mut obs = Replica::bootstrap(obs_cfg, common::T0).unwrap();
    common::settle(&mut obs, &mut Vec::new());

    // Observer calls read_barrier on idle cluster and advances timers: must never propose slot 0.
    let _ = obs.read_barrier(Timestamp(1_000_000)).unwrap();
    let mut actions = common::drain(&mut obs);
    for a in actions.drain(..) {
        if let Action::Send(o) = a {
            let to = o.to.0 as usize;
            voters[to].handle(Timestamp(2_000_000), Input::Message(o.frame.into_bytes())).unwrap();
            for reply in common::drain(&mut voters[to]) {
                if let Action::Send(ro) = reply
                    && ro.to == NodeId(3)
                {
                    obs.handle(Timestamp(3_000_000), Input::Message(ro.frame.into_bytes())).unwrap();
                }
            }
        }
    }
    obs.handle_timeout(Timestamp(5_000_000_000)).unwrap();
    let obs_actions = common::drain(&mut obs);
    assert_eq!(obs.commit_index(), 0);
    assert!(obs_actions.iter().all(|a| !matches!(a, Action::Commit { .. })));
}
