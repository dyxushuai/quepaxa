//! Replica initialization and replay of durable log/register/snapshot state.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
use bytes::Bytes;
use core::num::NonZeroU64;

use super::gate::Gate;
use super::log_state::{LogState, RecoveredLog, genesis_meta};
use super::reservation::Reservation;
use super::{
    Replica, WindowPolicy, custody, entries, follow, pacing, placement, reads, recovery, retire, watch,
};
use crate::api::{Config, ConfigError, Error, Metrics, ValidatedConfig};
use crate::batch;
use crate::codec::WireCtx;
use crate::content::Store;
use crate::core_state::CoreState;
use crate::durable::Record;
use crate::rng::ChaCha20;
use crate::schedule::Schedule;
use crate::types::{MAX_NEXT_SLOT, Slot, Timestamp};

enum StartupKind {
    Fresh,
    Restarted,
}

impl Replica {
    /// Bootstraps a fresh replica from empty durable storage (cluster genesis).
    ///
    /// Use [`Replica::new`](Self::new) when restarting an existing replica from durable
    /// records. Emits the initial [`Action::Persist`](crate::Action::Persist) of incarnation
    /// `1`; nothing is sent before it is durable.
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidConfig`] if `cfg` breaks a rule documented on [`Config`]; the
    ///   message says which.
    ///
    /// # Examples
    ///
    /// ```
    /// use quepaxa::{Action, Config, NodeId, Replica, Timestamp};
    ///
    /// let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    /// let cfg = Config::new([1; 16], NodeId(0), members, [7; 32]);
    /// let mut replica = Replica::bootstrap(cfg, Timestamp(0))?;
    /// let mut actions = Vec::new();
    /// replica.poll_actions(&mut actions);
    /// assert!(matches!(actions[..], [Action::Persist { .. }]));
    /// # Ok::<(), quepaxa::Error>(())
    /// ```
    pub fn bootstrap(cfg: Config, now: Timestamp) -> Result<Self, Error> {
        Self::init_with_durable(cfg, core::iter::empty(), now)
    }

    /// Recovers a replica from the durable records of its previous incarnations, in the
    /// order they were persisted.
    ///
    /// Rejects empty `durable` with [`Error::InvalidConfig`] to prevent silent amnesia
    /// restarts when a disk directory is missing or replaced; use
    /// [`Replica::bootstrap`](Self::bootstrap) for fresh genesis.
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
    /// - [`Error::InvalidConfig`] if `cfg` breaks a rule documented on [`Config`], if
    ///   `durable` is empty, or if the durable state was built under another config
    ///   (members, batch size, or [`Config::leader_order`]).
    /// - [`Error::CorruptRecord`] if a record fails its checksum, does not decode, or holds
    ///   a value no further incarnation can follow (a slot past the last valid one, a
    ///   reservation through `u64::MAX`, incarnation `u64::MAX`); `index` is its position in
    ///   `durable`. Records are never skipped. Incarnation `u64::MAX` is also what a replica
    ///   restarted from `u64::MAX - 1` writes: after that, the counter is exhausted and
    ///   further restarts fail here, which is not corruption.
    ///
    /// # Examples
    ///
    /// ```
    /// use quepaxa::{Action, Config, Frame, Input, NodeId, Replica, Timestamp};
    ///
    /// let members = vec![NodeId(0), NodeId(1), NodeId(2)];
    /// let cfg = Config::new([1; 16], NodeId(0), members, [7; 32]);
    /// let mut bootstrapped = Replica::bootstrap(cfg.clone(), Timestamp(0))?;
    /// let mut actions = Vec::new();
    /// bootstrapped.poll_actions(&mut actions);
    /// let disk: Vec<_> = match actions.pop() {
    ///     Some(Action::Persist { records, .. }) => {
    ///         records.into_iter().map(Frame::into_bytes).collect()
    ///     }
    ///     _ => unreachable!(),
    /// };
    /// let mut replica = Replica::new(cfg, disk, Timestamp(1))?;
    /// replica.poll_actions(&mut actions);
    /// assert!(matches!(actions[..], [Action::Persist { .. }]));
    /// # Ok::<(), quepaxa::Error>(())
    /// ```
    pub fn new(cfg: Config, durable: impl IntoIterator<Item = Bytes>, now: Timestamp) -> Result<Self, Error> {
        let mut durable = durable.into_iter().peekable();
        if durable.peek().is_none() {
            return Err(Error::InvalidConfig(ConfigError::EmptyDurable));
        }
        Self::init_with_durable(cfg, durable, now)
    }

    fn init_with_durable(
        cfg: Config,
        durable: impl IntoIterator<Item = Bytes>,
        now: Timestamp,
    ) -> Result<Self, Error> {
        let cfg = cfg.into_validated()?;
        let RecoveredLog {
            log_state,
            content,
            incarnation,
            saw_genesis,
            reservation,
            missing_decided,
            started_slots,
        } = LogState::recover(cfg.as_config(), durable)?;

        let startup = if incarnation > 1 { StartupKind::Restarted } else { StartupKind::Fresh };
        let mut r = Self::from_parts(
            cfg,
            log_state,
            content,
            incarnation,
            !saw_genesis,
            reservation,
            0,
            startup,
            now,
        );

        r.advance_committed();
        for slot in missing_decided {
            if let Some((origin, value)) = r.log_state.missing_decided_info(slot) {
                let refs = batch::refs(&value);
                r.custody.note_missing_slot(slot, None, refs.clone());
                let missing = match r.custody.check_refs(&refs) {
                    Ok(missing) => missing,
                    Err(()) => r.custody.evict_mismatched_refs(&refs),
                };
                if !missing.is_empty() {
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
        if r.cfg.has_placement() {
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
    /// [`Action::Persist`](crate::Action::Persist) with [`PersistMode::Replace`](crate::PersistMode::Replace)
    /// containing the new incarnation and compacted core state.
    ///
    /// # Split Initialization Patterns
    ///
    /// - **Pattern A (fresh child log at `Slot(0)`, recommended for online splits):** start
    ///   every child replica via [`Replica::bootstrap`](Self::bootstrap) with a distinct `cluster_id`
    ///   seeded from the deterministic application snapshot captured at `split_slot`. Because [`Replica::core_state`](Self::core_state) reflects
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
    /// - [`Error::InvalidCoreState`] if `through` overflows or exceeds `MAX_SLOT`, or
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
            .filter(|n| n.get() <= MAX_NEXT_SLOT)
            .ok_or(Error::InvalidCoreState)?;
        let old_state =
            CoreState::decode_for_recovery(&old_core_state).map_err(|_| Error::InvalidCoreState)?;
        if old_state.next != next.get() {
            return Err(Error::InvalidCoreState);
        }
        if old_state.cluster_id == new_cfg.as_config().cluster_id {
            return Err(Error::InvalidConfig(ConfigError::ClusterIdMismatch));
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
        let reservation = Reservation::recovered(None).ok_or(Error::InvalidCoreState)?;
        let content = Store::new(new_cfg.as_config().content_cache_cap());

        let mut r = Self::from_parts(
            new_cfg,
            log_state,
            content,
            incarnation,
            false,
            reservation,
            next.get(),
            StartupKind::Fresh,
            now,
        );
        if r.cfg.has_placement() {
            r.restart_placement_hold();
        }
        r.gate.checkpoint(alloc::vec![
            Record::Genesis(genesis_meta(r.cfg.as_config())).encode(),
            Record::Incarnation(incarnation).encode(),
            Record::Compacted { through, was_member, core_state: new_core_state }.encode(),
        ]);
        if r.outside() && r.cfg.follow_interval_ns().is_some() {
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
        emit_genesis: bool,
        reservation: Reservation,
        next_alloc: u64,
        startup: StartupKind,
        now: Timestamp,
    ) -> Self {
        let raw_cfg = validated_cfg.as_config();
        let wire = WireCtx {
            cluster_id: raw_cfg.wire_cluster_id(),
            max_message_bytes: raw_cfg.max_message_bytes,
            max_value_bytes: raw_cfg.max_batch_bytes,
        };
        let leader = log_state.schedule().leader(Slot(log_state.floor()));
        let entries = entries::Entries::new(raw_cfg.id, incarnation);
        let window = WindowPolicy::new(
            raw_cfg.max_in_flight_slots,
            raw_cfg.max_batch_bytes,
            raw_cfg.tune_in_flight_slots,
            now,
        );
        let placement =
            validated_cfg.has_placement().then(|| Box::new(placement::Placement::new(now, leader)));
        let seeded: BTreeMap<_, _> = log_state.dedup().max_incarnations().collect();
        let peer_incarnations = (!seeded.is_empty()).then(|| Box::new(super::PeerIncarnations(seeded)));
        let metrics = Metrics { in_flight_slots: u64::from(window.active()), ..Metrics::default() };
        let gate = if emit_genesis {
            let mut g =
                Gate::new(Record::Genesis(genesis_meta(raw_cfg)).encode(), wire.max_message_bytes as usize);
            g.write(Record::Incarnation(incarnation).encode());
            g
        } else {
            Gate::new(Record::Incarnation(incarnation).encode(), wire.max_message_bytes as usize)
        };

        Self {
            me: raw_cfg.id,
            wire,
            rng: ChaCha20::new(raw_cfg.seed),
            cfg: validated_cfg,
            incarnation,
            now,
            phase: recovery::Phase::start(matches!(startup, StartupKind::Restarted), now),
            metrics,
            gate,
            actions: Vec::new(),
            inbox: VecDeque::new(),
            log_state,
            seen: BTreeMap::new(),
            unresolved: BTreeMap::new(),
            catch_up: recovery::CatchUp::default(),
            follow: follow::Follow::default(),
            custody: custody::Custody::new(content),
            window,
            proposers: BTreeMap::new(),
            entries,
            watch: watch::Watch::default(),
            placement,
            reads: reads::Reads::default(),
            pacing: pacing::Pacing::default(),
            next_proposal: 0,
            next_alloc,
            reservation,
            peer_incarnations,
            snapshot_asked: None,
            retirement: retire::Retirement::default(),
        }
    }
}

#[cfg(test)]
mod tests;
