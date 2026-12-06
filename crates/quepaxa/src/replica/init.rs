//! Replica initialization and replay of durable log/register/snapshot state.

use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;

use super::gate::Gate;
use super::log_state::{LogState, RecoveredLog};
use super::{Replica, custody, entries, follow, placement, reads, recovery, retire, watch};
use crate::api::{Config, Error, Metrics};
use crate::batch;
use crate::codec::WireCtx;
use crate::durable::Record;
use crate::rng::ChaCha20;
use crate::types::{Slot, Timestamp};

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
        cfg.validate()?;
        let RecoveredLog { log_state, content, incarnation, reservation, missing_decided, started_slots } =
            LogState::recover(&cfg, durable)?;

        let wire = WireCtx {
            cluster_id: cfg.wire_cluster_id(),
            max_message_bytes: cfg.max_message_bytes,
            max_value_bytes: cfg.max_batch_bytes,
        };
        let leader = log_state.schedule().leader(Slot(log_state.floor()));
        let entries = entries::Entries::new(cfg.id, incarnation);
        let tuner = cfg.tune_in_flight_slots.then(|| {
            crate::pipeline_tuner::PipelineTuner::new(cfg.max_in_flight_slots, cfg.max_batch_bytes, now)
        });
        let in_flight_slots = tuner.as_ref().map_or(cfg.max_in_flight_slots, |t| t.current());
        let metrics = Metrics { in_flight_slots: u64::from(in_flight_slots), ..Metrics::default() };

        let mut r = Self {
            me: cfg.id,
            wire,
            rng: ChaCha20::new(cfg.seed),
            cfg,
            incarnation,
            now,
            phase: recovery::Phase::start(incarnation > 1, now),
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
            placement: placement::Placement::new(now, leader),
            reads: reads::Reads::default(),
            commit_latency: None,
            request_rtt: None,
            last_committed_at: None,
            last_slot_started: None,
            next_proposal: 0,
            next_alloc: 0,
            reservation,
            snapshot_asked: None,
            retirement: retire::Retirement::default(),
        };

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
}
