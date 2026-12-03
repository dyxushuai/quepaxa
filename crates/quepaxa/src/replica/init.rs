//! Replica initialization and replay of durable log/register/snapshot state.

use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;

use super::gate::Gate;
use super::{
    Decision, Replica, custody, entries, follow, placement, reads, recovery, retire, snapshot, watch,
};
use crate::api::{Config, Error, Metrics};
use crate::batch;
use crate::codec::WireCtx;
use crate::content::{PinError, Store};
use crate::core_state::CoreState;
use crate::dedup::Dedup;
use crate::durable::Record;
use crate::rng::ChaCha20;
use crate::schedule::Schedule;
use crate::types::{MAX_SLOT, MAX_STEP, Slot, Timestamp};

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
        // The next incarnation: one past the largest recorded, 1 on a fresh start.
        let mut incarnation = 1;
        let mut registers = BTreeMap::new();
        let mut log = BTreeMap::new();
        let mut decided_at = BTreeMap::new();
        // The largest reservation, and the index of its record.
        let mut reservation: Option<(u64, usize)> = None;
        let mut snapshot: Option<(CoreState, Bytes)> = None;
        let mut content = Store::new(cfg.content_cache_cap());
        for (index, bytes) in durable.into_iter().enumerate() {
            match Record::decode(&bytes).map_err(|_| Error::CorruptRecord { index })? {
                Record::Incarnation(n) => {
                    let next = n.checked_add(1).ok_or(Error::CorruptRecord { index })?;
                    incarnation = incarnation.max(next);
                }
                Record::Recorder { slot, reg } => {
                    if reg.step > MAX_STEP || slot.0 > MAX_SLOT {
                        return Err(Error::CorruptRecord { index });
                    }
                    // Records are durable in order, and a register's content is written
                    // ahead of it: a reference without its `Data` record breaks promise 1.
                    for p in [&reg.first, &reg.agg, &reg.prev_agg].into_iter().flatten() {
                        content.pin_refs(&p.value, slot).map_err(|_| Error::CorruptRecord { index })?;
                    }
                    registers.insert(slot, reg);
                }
                Record::Reservation { through } => reservation = reservation.max(Some((through.0, index))),
                Record::Decided { slot, proposal } => {
                    if slot.0 > MAX_SLOT {
                        return Err(Error::CorruptRecord { index });
                    }
                    // A decision may lack its content (learned, not yet fetched), but not
                    // hold other bytes under a reference's id.
                    if content.pin_refs(&proposal.value, slot) == Err(PinError::Mismatch) {
                        return Err(Error::CorruptRecord { index });
                    }
                    log.insert(slot, Decision::new(proposal));
                    decided_at.insert(slot, index);
                }
                Record::Compacted { through, core_state } => {
                    let state = snapshot::decode_state(through, &core_state, &cfg.members)
                        .ok_or(Error::CorruptRecord { index })?;
                    if snapshot.as_ref().is_none_or(|(s, _)| s.next < state.next) {
                        snapshot = Some((state, core_state));
                    }
                }
                Record::Data { id, bytes } => content.restore(id, bytes),
            }
        }
        // A checkpoint built under another leader order would disagree on who leads.
        if snapshot.as_ref().is_some_and(|(s, _)| s.leaders != cfg.leaders()) {
            return Err(Error::InvalidConfig(
                "leader_order differs from the one this replica's durable state was built with",
            ));
        }
        let reservation = recovery::Reservation::recovered(reservation.map(|(t, _)| t))
            .ok_or(Error::CorruptRecord { index: reservation.map_or(0, |(_, i)| i) })?;
        let floor = snapshot.as_ref().map_or(0, |(s, _)| s.next);
        log = log.split_off(&Slot(floor));
        registers = registers.split_off(&Slot(floor));
        registers.retain(|slot, _| !log.contains_key(slot));
        // A `Decided` record may precede the `Data` record fetched for it: pin again now that
        // every `Data` record has been restored, before `raise_floor` trims unpinned batches.
        let mut missing_decided = Vec::new();
        for (&slot, d) in &log {
            match content.pin_refs(&d.proposal.value, slot) {
                Ok(()) => {}
                Err(PinError::Missing) => missing_decided.push(slot),
                Err(PinError::Mismatch) => {
                    return Err(Error::CorruptRecord { index: decided_at[&slot] });
                }
            }
        }
        content.raise_floor(floor);
        let wire = WireCtx {
            cluster_id: cfg.wire_cluster_id(),
            max_message_bytes: cfg.max_message_bytes,
            max_value_bytes: cfg.max_batch_bytes,
        };
        let schedule = snapshot
            .as_ref()
            .map_or_else(|| Schedule::with_order(cfg.leaders()), |(s, _)| s.schedule.clone());
        let was_member = cfg.members.contains(&cfg.id) || schedule.knows(cfg.id) || !registers.is_empty();
        let leader = schedule.leader(Slot(floor));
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
            schedule: schedule.clone(),
            applied_schedule: schedule,
            cfg,
            incarnation,
            now,
            phase: recovery::Phase::start(incarnation > 1, now),
            metrics,
            gate: Gate::new(Record::Incarnation(incarnation).encode()),
            actions: Vec::new(),
            inbox: VecDeque::new(),
            registers,
            log,
            committed: floor,
            held: floor,
            emitted: floor,
            seen: BTreeMap::new(),
            unresolved: BTreeMap::new(),
            catch_up: recovery::CatchUp::default(),
            follow: follow::Follow::default(),
            was_member,
            dedup: snapshot.as_ref().map_or_else(Dedup::default, |(s, _)| s.dedup.clone()),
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
            floor,
            snapshot_state: snapshot.map(|(_, b)| b),
            snapshot_asked: None,
            retirement: retire::Retirement::default(),
            #[cfg(feature = "model")]
            decided_steps: BTreeMap::new(),
        };
        r.advance_committed();
        for slot in missing_decided {
            if let Some(d) = r.log.get(&slot) {
                let origin = d.proposal.key.origin;
                let value = d.proposal.value.clone();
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
        let started: Vec<Slot> = r.registers.keys().copied().collect();
        for slot in started {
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
