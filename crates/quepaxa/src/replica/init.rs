//! Replica initialization and replay of durable log/register/snapshot state.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;
use core::num::NonZeroU64;

use super::gate::Gate;
use super::log_state::{LogState, RecoveredLog};
use super::{Replica, custody, entries, follow, placement, reads, recovery, retire, watch};
use crate::api::{Config, Error, Metrics, ValidatedConfig};
use crate::batch;
use crate::codec::WireCtx;
use crate::content::Store;
use crate::core_state::CoreState;
use crate::durable::Record;
use crate::rng::ChaCha20;
use crate::schedule::Schedule;
use crate::types::{MAX_SLOT, Slot, Timestamp};

enum StartupKind {
    Fresh,
    Restarted,
}

impl Replica {
    /// Starts a replica from the durable records of its previous incarnations, in the
    /// order they were persisted (empty for a fresh replica).
    ///
    /// `cfg.seed` must be fresh CSPRNG output on every start. The startup actions are the
    /// [`Action::Commit`](crate::Action::Commit)s of the slots recovered from `durable` (emitted again, in order)
    /// followed by an [`Action::Persist`](crate::Action::Persist) of the new incarnation; nothing is sent before it
    /// is durable. After a restart, that `Persist` also carries a catch-up request to every
    /// known replica, so one that was away learns what it missed without waiting for a
    /// write. See [`guide::durability`](crate::guide::durability).
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidConfig`] if `cfg` breaks a rule documented on [`Config`]; the
    ///   message says which.
    /// - [`Error::CorruptRecord`] if a record fails its checksum, does not decode, or holds
    ///   a value no further incarnation can follow (a slot past the last valid one, a
    ///   reservation through `u64::MAX`, incarnation `u64::MAX`); `index` is its position in
    ///   `durable`. Records are never skipped. Incarnation `u64::MAX` is also what a replica
    ///   restarted from `u64::MAX - 1` writes: after that, the counter is exhausted and
    ///   further restarts fail here, which is not corruption.
    /// - [`Error::InvalidConfig`] also if the durable state was built under another
    ///   [`Config::leader_order`].
    ///
    /// # Examples
    ///
    /// ```
    /// use quepaxa::{Action, Config, NodeId, Replica, Timestamp};
    ///
    /// let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    /// let cfg = Config::new([1; 16], NodeId(0), members, [7; 32]);
    /// let mut replica = Replica::new(cfg, [], Timestamp(0))?;
    /// let mut actions = Vec::new();
    /// replica.poll_actions(&mut actions);
    /// assert!(matches!(actions[..], [Action::Persist { .. }]));
    /// # Ok::<(), quepaxa::Error>(())
    /// ```
    pub fn new(cfg: Config, durable: impl IntoIterator<Item = Bytes>, now: Timestamp) -> Result<Self, Error> {
        let cfg = cfg.into_validated()?;
        let RecoveredLog { log_state, content, incarnation, reservation, missing_decided, started_slots } =
            LogState::recover(cfg.as_config(), durable)?;

        let startup = if incarnation > 1 { StartupKind::Restarted } else { StartupKind::Fresh };
        let mut r = Self::from_parts(cfg, log_state, content, incarnation, reservation, 0, startup, now);

        r.advance_committed();
        for slot in missing_decided {
            if let Some((origin, value)) = r.log_state.missing_decided_info(slot) {
                let refs = batch::refs(&value);
                r.custody.note_missing_slot(slot, None, refs.clone());
                if let Ok(missing) = r.custody.check_refs(&refs)
                    && !missing.is_empty()
                {
                    r.fetch_refs(slot, origin, &missing);
                }
            }
        }
        r.advance_held();
        // Slots with recovered recorder state were started by someone; make sure they get driven.
        for slot in started_slots {
            r.seen.entry(slot).or_insert(now);
        }
        r.emit_commits();
        if r.cfg.placement {
            r.restart_placement_hold();
        }
        // After a restart, ask every known replica where the log is: one that was away, even
        // through its own removal, learns what it missed without waiting for someone to write.
        if incarnation > 1 {
            r.probe_peers();
        }
        r.start_follow(incarnation > 1);
        // Nothing leaves this replica until its new incarnation is durable.
        r.flush();
        Ok(r)
    }

    /// Initializes a replica in a new cluster from a surviving snapshot's `old_core_state`
    /// (covering slots `0..=through`).
    ///
    /// Preserves `next = through + 1` and commit deduplication state while resetting the
    /// leader schedule to `epoch = 0` under `new_cfg.leaders()`. Emits an atomic
    /// [`Action::Persist`](crate::Action::Persist) with `replace: true` containing the new
    /// incarnation and compacted core state.
    ///
    /// # Split Initialization Patterns
    ///
    /// - **Pattern A (fresh child log at `Slot(0)`, recommended for online splits):** start
    ///   every child replica via [`Replica::new`](Self::new) with a distinct `cluster_id` and
    ///   empty durable records, seeded from the deterministic application snapshot captured at
    ///   `split_slot`. Because [`Replica::core_state`](Self::core_state) reflects
    ///   [`Replica::emitted_index`](Self::emitted_index) and a single [`Replica::handle`](Self::handle)
    ///   call can emit contiguous decided slots past `split_slot` on one replica while another
    ///   emits only through `split_slot`, Pattern A avoids cross-replica `through` skew.
    /// - **Pattern B (inherited `dedup` + `through + 1` floor via `recover_new_cluster`):**
    ///   all child replicas must receive the exact same `(through, old_core_state)` pair
    ///   (either by pausing parent proposals so `emitted_index() == through + 1`, or by
    ///   distributing one coordinator snapshot to peers via [`Replica::install_snapshot`](Self::install_snapshot)).
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidConfig`] if `new_cfg` fails validation or `new_cfg.cluster_id` matches
    ///   the recovered `old_core_state.cluster_id`.
    /// - [`Error::InvalidCoreState`] if `through` overflows or exceeds `MAX_SLOT - 1`, or
    ///   `old_core_state` fails recovery decoding or does not cover exactly `0..=through`.
    pub fn recover_new_cluster(
        new_cfg: Config,
        through: Slot,
        old_core_state: Bytes,
        now: Timestamp,
    ) -> Result<Self, Error> {
        let new_cfg = new_cfg.into_validated()?;
        let next = through
            .0
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .filter(|n| n.get() <= MAX_SLOT)
            .ok_or(Error::InvalidCoreState)?;
        let old_state =
            CoreState::decode_for_recovery(&old_core_state).map_err(|_| Error::InvalidCoreState)?;
        if old_state.next != next.get() {
            return Err(Error::InvalidCoreState);
        }
        if old_state.cluster_id == new_cfg.as_config().cluster_id {
            return Err(Error::InvalidConfig("cluster_id must differ from the recovered core_state"));
        }

        let incarnation =
            old_state.dedup.next_incarnation(new_cfg.as_config().id).ok_or(Error::InvalidCoreState)?;
        let schedule = Schedule::with_order(new_cfg.as_config().leaders());
        let new_core_state = CoreState {
            cluster_id: new_cfg.as_config().cluster_id,
            next: next.get(),
            leaders: new_cfg.as_config().leaders(),
            schedule: schedule.clone(),
            dedup: old_state.dedup.clone(),
        }
        .encode();
        let was_member = new_cfg.as_config().members.contains(&new_cfg.as_config().id);
        let log_state =
            LogState::from_compacted(next, new_core_state.clone(), schedule, old_state.dedup, was_member);
        let reservation = recovery::Reservation::recovered(None).ok_or(Error::InvalidCoreState)?;
        let content = Store::new(new_cfg.as_config().content_cache_cap());

        let mut r = Self::from_parts(
            new_cfg,
            log_state,
            content,
            incarnation,
            reservation,
            next.get(),
            StartupKind::Fresh,
            now,
        );
        if r.cfg.placement {
            r.restart_placement_hold();
        }
        r.gate.checkpoint(alloc::vec![
            Record::Incarnation(incarnation).encode(),
            Record::Compacted { through, core_state: new_core_state }.encode(),
        ]);
        if r.outside() && r.cfg.follow_interval > 0 {
            r.start_follow(false);
        }
        r.flush();
        Ok(r)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "private constructor shared by new and recover_new_cluster"
    )]
    fn from_parts(
        validated_cfg: ValidatedConfig,
        log_state: LogState,
        content: Store,
        incarnation: u64,
        reservation: recovery::Reservation,
        next_alloc: u64,
        startup: StartupKind,
        now: Timestamp,
    ) -> Self {
        let cfg = validated_cfg.into_inner();
        let wire = WireCtx {
            cluster_id: cfg.wire_cluster_id(),
            max_message_bytes: cfg.max_message_bytes,
            max_value_bytes: cfg.max_batch_bytes,
        };
        let leader = log_state.schedule().leader(Slot(log_state.floor()));
        let entries = entries::Entries::new(cfg.id, incarnation);
        let tuner = cfg.tune_in_flight_slots.then(|| {
            Box::new(crate::pipeline_tuner::PipelineTuner::new(
                cfg.max_in_flight_slots,
                cfg.max_batch_bytes,
                now,
            ))
        });
        let placement = cfg.placement.then(|| Box::new(placement::Placement::new(now, leader)));
        let in_flight_slots = tuner.as_ref().map_or(cfg.max_in_flight_slots, |t| t.current());
        let metrics = Metrics { in_flight_slots: u64::from(in_flight_slots), ..Metrics::default() };

        Self {
            me: cfg.id,
            wire,
            rng: ChaCha20::new(cfg.seed),
            cfg,
            incarnation,
            now,
            phase: recovery::Phase::start(matches!(startup, StartupKind::Restarted), now),
            metrics,
            gate: Gate::new(Record::Incarnation(incarnation).encode(), wire.max_message_bytes as usize),
            actions: Vec::new(),
            inbox: VecDeque::new(),
            log_state,
            seen: BTreeMap::new(),
            unresolved: BTreeMap::new(),
            catch_up: recovery::CatchUp::default(),
            follow: follow::Follow::default(),
            custody: custody::Custody::new(content),
            in_flight_slots,
            tuner,
            proposers: BTreeMap::new(),
            entries,
            watch: watch::Watch::default(),
            placement,
            reads: reads::Reads::default(),
            commit_latency: None,
            request_rtt: None,
            request_rtt_seeded: false,
            last_committed_at: None,
            last_slot_started: None,
            next_proposal: 0,
            next_alloc,
            reservation,
            snapshot_asked: None,
            retirement: retire::Retirement::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Action, Input};
    use crate::dedup::Dedup;
    use crate::frame::Frame;
    use crate::types::{NodeId, PersistId, ProposalId};

    fn make_old_core_state(cluster_id: [u8; 16], next: u64, leaders: Vec<NodeId>, dedup: Dedup) -> Bytes {
        let mut schedule = Schedule::with_order(leaders.clone());
        for s in 0..next.min(12) {
            schedule.observe(
                Slot(s),
                *leaders.last().unwrap_or(&NodeId(0)),
                crate::schedule::BatchKind::Normal,
            );
        }
        CoreState { cluster_id, next, leaders, schedule, dedup }.encode()
    }

    #[test]
    fn recover_new_cluster_resets_schedule_preserves_dedup_and_persists_replace() {
        let old_cluster = [1u8; 16];
        let new_cluster = [2u8; 16];
        let mut dedup = Dedup::default();
        dedup.first_time(NodeId(9), 4, ProposalId(77));
        let old_cs = make_old_core_state(old_cluster, 5, alloc::vec![NodeId(0), NodeId(1), NodeId(2)], dedup);

        let mut cfg = Config::new(new_cluster, NodeId(5), alloc::vec![NodeId(5), NodeId(6)], [9; 32]);
        cfg.leader_order = alloc::vec![NodeId(6), NodeId(5)];
        cfg.placement = true;
        let expected_wire_id = cfg.wire_cluster_id();

        let mut r = Replica::recover_new_cluster(cfg.clone(), Slot(4), old_cs, Timestamp(100)).unwrap();
        assert_eq!(r.incarnation(), 1);
        assert_eq!(r.emitted_index(), 5);
        assert_eq!(r.commit_index(), 5);
        assert_eq!(r.wire_cluster_id(), expected_wire_id);
        assert_eq!(r.next_alloc, 5);
        assert!(!r.phase.fenced());
        assert_eq!(r.log_state.schedule().epoch(), (0, 0));
        assert_eq!(r.log_state.schedule().generation(), 0);
        assert_eq!(r.log_state.schedule().leader(Slot(5)), NodeId(6));
        assert!(r.log_state.was_member());
        assert!(r.log_state.dedup().contains(NodeId(9), 4, ProposalId(77)));

        let mut actions = Vec::new();
        r.poll_actions(&mut actions);
        assert_eq!(actions.len(), 1);
        let persisted = match actions.pop().unwrap() {
            Action::Persist { id: PersistId(0), records, then, replace: true } => {
                assert!(then.is_empty());
                assert_eq!(records.len(), 2);
                assert_eq!(Record::decode(&records[0].to_bytes()).unwrap(), Record::Incarnation(1));
                assert!(matches!(
                    Record::decode(&records[1].to_bytes()).unwrap(),
                    Record::Compacted { through: Slot(4), .. }
                ));
                records.into_iter().map(Frame::into_bytes).collect::<Vec<_>>()
            }
            other => panic!("unexpected action: {other:?}"),
        };

        // Restarting from the persisted checkpoint preserves slot 5 floor and new cluster config.
        let mut r2 = Replica::new(cfg, persisted, Timestamp(200)).unwrap();
        assert_eq!(r2.incarnation(), 2);
        assert_eq!(r2.emitted_index(), 5);
        assert_eq!(r2.commit_index(), 5);
        let mut a2 = Vec::new();
        r2.poll_actions(&mut a2);
        assert!(matches!(a2[..], [Action::Persist { id: PersistId(0), replace: false, .. }]));
    }

    #[test]
    fn recover_new_cluster_rejects_invalid_inputs() {
        let old_cluster = [1u8; 16];
        let new_cluster = [2u8; 16];
        let old_cs = make_old_core_state(old_cluster, 5, alloc::vec![NodeId(0), NodeId(1)], Dedup::default());

        let mut bad_cfg = Config::new(new_cluster, NodeId(0), Vec::new(), [1; 32]);
        assert!(matches!(
            Replica::recover_new_cluster(bad_cfg.clone(), Slot(4), old_cs.clone(), Timestamp(0)),
            Err(Error::InvalidConfig(_))
        ));
        bad_cfg.members = alloc::vec![NodeId(0)];

        let same_cluster_cfg = Config::new(old_cluster, NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
        assert_eq!(
            Replica::recover_new_cluster(same_cluster_cfg, Slot(4), old_cs.clone(), Timestamp(0))
                .unwrap_err(),
            Error::InvalidConfig("cluster_id must differ from the recovered core_state")
        );

        let good_cfg = Config::new(new_cluster, NodeId(0), alloc::vec![NodeId(0)], [1; 32]);
        assert_eq!(
            Replica::recover_new_cluster(good_cfg.clone(), Slot(3), old_cs.clone(), Timestamp(0))
                .unwrap_err(),
            Error::InvalidCoreState
        );
        assert_eq!(
            Replica::recover_new_cluster(good_cfg.clone(), Slot(MAX_SLOT), old_cs, Timestamp(0)).unwrap_err(),
            Error::InvalidCoreState
        );
        assert_eq!(
            Replica::recover_new_cluster(good_cfg.clone(), Slot(u64::MAX), Bytes::new(), Timestamp(0))
                .unwrap_err(),
            Error::InvalidCoreState
        );
        assert_eq!(
            Replica::recover_new_cluster(good_cfg, Slot(0), Bytes::from_static(b"bad"), Timestamp(0))
                .unwrap_err(),
            Error::InvalidCoreState
        );
    }

    #[test]
    fn recover_new_cluster_single_node_commits_at_next_slot_and_observer_follows() {
        let old_cs = make_old_core_state([1u8; 16], 3, alloc::vec![NodeId(0), NodeId(1)], Dedup::default());
        let cfg = Config::new([3u8; 16], NodeId(7), alloc::vec![NodeId(7)], [5; 32]);
        let mut r = Replica::recover_new_cluster(cfg, Slot(2), old_cs, Timestamp(10)).unwrap();

        let mut actions = Vec::new();
        r.poll_actions(&mut actions);
        let Action::Persist { id, .. } = actions.pop().unwrap() else { panic!("expected Persist") };
        r.handle(Timestamp(11), Input::Persisted(id)).unwrap();
        r.propose(Timestamp(12), Bytes::from_static(b"after-recovery")).unwrap();

        let mut committed = Vec::new();
        for step in 0..10 {
            r.poll_actions(&mut actions);
            if actions.is_empty() {
                break;
            }
            for action in core::mem::take(&mut actions) {
                match action {
                    Action::Persist { id, .. } => {
                        r.handle(Timestamp(13 + step), Input::Persisted(id)).unwrap();
                    }
                    Action::Commit { slot, entries } => committed.push((slot, entries.len())),
                    _ => {}
                }
            }
        }
        assert_eq!(committed, alloc::vec![(Slot(3), 1)]);

        // Outside observer with follow_interval > 0 gates initial CatchUp behind Persist(0).
        let old_cs2 = make_old_core_state([1u8; 16], 3, alloc::vec![NodeId(0)], Dedup::default());
        let mut obs_cfg = Config::new([4u8; 16], NodeId(99), alloc::vec![NodeId(0), NodeId(1)], [6; 32]);
        obs_cfg.follow_interval = 100;
        let mut obs = Replica::recover_new_cluster(obs_cfg, Slot(2), old_cs2, Timestamp(10)).unwrap();
        assert!(!obs.log_state.was_member());
        let mut obs_actions = Vec::new();
        obs.poll_actions(&mut obs_actions);
        assert!(matches!(
            &obs_actions[..],
            [Action::Persist { id: PersistId(0), replace: true, then, .. }] if then.len() == 2
        ));
    }

    #[test]
    fn recover_new_cluster_reused_node_id_advances_incarnation_past_old_dedup() {
        let mut dedup = Dedup::default();
        for inc in 1..=5 {
            dedup.first_time(NodeId(0), inc, ProposalId(0));
        }
        let old_cs = make_old_core_state([1u8; 16], 4, alloc::vec![NodeId(0), NodeId(1)], dedup);
        let multi_cfg = Config::new([5u8; 16], NodeId(0), alloc::vec![NodeId(0), NodeId(1)], [8; 32]);
        let mut multi =
            Replica::recover_new_cluster(multi_cfg, Slot(3), old_cs.clone(), Timestamp(10)).unwrap();
        assert_eq!(multi.incarnation(), 6);
        assert_eq!(multi.next_deadline(), None);
        let mut multi_actions = Vec::new();
        multi.poll_actions(&mut multi_actions);
        assert!(matches!(
            &multi_actions[..],
            [Action::Persist { id: PersistId(0), then, replace: true, .. }] if then.is_empty()
        ));
        multi_actions.clear();
        multi.handle_timeout(Timestamp(10)).unwrap();
        multi.poll_actions(&mut multi_actions);
        assert!(multi_actions.is_empty());
        assert_eq!(multi.next_deadline(), None);

        let cfg = Config::new([6u8; 16], NodeId(0), alloc::vec![NodeId(0)], [8; 32]);
        let mut r = Replica::recover_new_cluster(cfg, Slot(3), old_cs, Timestamp(10)).unwrap();
        assert_eq!(r.incarnation(), 6);
        assert_eq!(r.next_deadline(), None);

        let mut actions = Vec::new();
        r.poll_actions(&mut actions);
        let Action::Persist { id, records, then, replace: true } = actions.pop().unwrap() else {
            panic!("expected Persist");
        };
        assert!(then.is_empty());
        assert_eq!(Record::decode(&records[0].to_bytes()).unwrap(), Record::Incarnation(6));
        r.handle_timeout(Timestamp(10)).unwrap();
        r.poll_actions(&mut actions);
        assert!(actions.is_empty());
        r.handle(Timestamp(11), Input::Persisted(id)).unwrap();
        let pid = r.propose(Timestamp(12), Bytes::from_static(b"fresh-on-reused-id")).unwrap();

        let mut committed = Vec::new();
        for step in 0..10 {
            r.poll_actions(&mut actions);
            if actions.is_empty() {
                break;
            }
            for action in core::mem::take(&mut actions) {
                match action {
                    Action::Persist { id, .. } => {
                        r.handle(Timestamp(13 + step), Input::Persisted(id)).unwrap();
                    }
                    Action::Committed { id, slot } => committed.push((id, slot)),
                    _ => {}
                }
            }
        }
        assert_eq!(committed, alloc::vec![(pid, Slot(4))]);
    }
}
