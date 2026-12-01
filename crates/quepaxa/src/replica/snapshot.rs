//! Compaction and snapshot installation (spec §5).
//!
//! The application owns snapshots of its state; the replica contributes `core_state`
//! (commit dedup and leader schedule as of the last emitted commit), which must travel
//! with the application snapshot. After `compact` or `install_snapshot` the replica emits
//! a checkpoint: a `Persist` that replaces all earlier records.

use bytes::Bytes;

use super::Replica;
use super::entries::Left;
use crate::api::{Action, DropReason, Error};
use crate::batch::Kind;
use crate::core_state::CoreState;
use crate::durable::Record;
use crate::types::{NodeId, Slot, Timestamp};

impl Replica {
    /// Number of slots already returned as [`Action::Commit`] or covered by an installed
    /// snapshot: the application state corresponds to this prefix.
    #[must_use]
    pub fn emitted_index(&self) -> u64 {
        self.emitted
    }

    /// Replica state that must be stored with an application snapshot. It covers exactly
    /// the commits already returned by [`Replica::poll_actions`]; take it after applying them.
    #[must_use]
    pub fn core_state(&self) -> Bytes {
        CoreState {
            next: self.emitted,
            leaders: self.cfg.leaders(),
            schedule: self.applied_schedule.clone(),
            dedup: self.dedup.clone(),
        }
        .encode()
    }

    /// Discards log state up to and including `through`, which the application has
    /// durably snapshotted together with `core_state` (taken right after applying slot
    /// `through`).
    ///
    /// The replica then emits a checkpoint: an [`Action::Persist`] with `replace: true`
    /// that rewrites its durable records without the covered slots. Older or repeated
    /// compactions are ignored. See [`guide::snapshots`](crate::guide::snapshots).
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidCoreState`] if `core_state` is malformed, does not cover exactly
    ///   the slots through `through`, covers slots not yet emitted, or was built under
    ///   another leader order.
    /// - [`Error::Fenced`] after a storage failure; [`Error::NotDrained`] if the previous
    ///   call's actions were not taken.
    pub fn compact(&mut self, now: Timestamp, through: Slot, core_state: Bytes) -> Result<(), Error> {
        self.begin(now)?;
        if self.phase.fenced() {
            return Err(Error::Fenced);
        }
        let state = self.check_state(through, &core_state)?;
        if state.next > self.emitted {
            return Err(Error::InvalidCoreState);
        }
        if state.next > self.floor {
            self.raise_floor(state.next, core_state);
        }
        self.flush();
        Ok(())
    }

    /// Adopts a snapshot covering slots up to `through`: a peer's, after
    /// [`Action::SnapshotNeeded`], or the application's own after a restart (its snapshot
    /// may be newer than the replica's last durable compaction).
    ///
    /// Returns `Ok(false)` without changing anything when this replica already emitted every
    /// slot the snapshot covers (it went stale in transit); replace the application state
    /// only on `Ok(true)`, so the application is never rewound.
    ///
    /// On `Ok(true)` the replica queues a checkpoint `Persist` that discards the log below
    /// the snapshot. Store the application snapshot durably before executing that persist
    /// (and fail it with [`crate::Input::StorageFailed`] if you cannot): otherwise a crash
    /// in between leaves neither the log nor a snapshot covering those slots. See
    /// [`guide::snapshots`](crate::guide::snapshots).
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidCoreState`] if `core_state` is malformed, does not cover exactly
    ///   the slots through `through`, or was built under another leader order.
    /// - [`Error::Fenced`] after a storage failure; [`Error::NotDrained`] if the previous
    ///   call's actions were not taken.
    pub fn install_snapshot(
        &mut self,
        now: Timestamp,
        through: Slot,
        core_state: Bytes,
    ) -> Result<bool, Error> {
        self.begin(now)?;
        if self.phase.fenced() {
            return Err(Error::Fenced);
        }
        let state = self.check_state(through, &core_state)?;
        if state.next <= self.emitted {
            return Ok(false);
        }
        let direct = self.proposes_directly();
        self.applied_schedule = state.schedule.clone();
        self.schedule = state.schedule;
        if self.schedule.knows(self.me) {
            self.was_member = true;
        }
        if !self.outside() {
            self.follow.stop();
        } else if self.cfg.follow_interval > 0 {
            self.follow.arm_if_idle(self.now, self.cfg.follow_interval);
        }
        self.dedup = state.dedup;
        self.emitted = state.next;
        if state.next > self.committed {
            self.last_committed_at = Some(self.now);
        }
        self.committed = state.next;
        self.held = state.next;
        if self.cfg.placement {
            self.restart_hold();
        }
        // Local work the snapshot already contains is resolved from its dedup state. Local
        // batches in covered slots, still proposed or already decided there but not yet
        // applied: whatever of them committed is resolved here, the rest is proposed again.
        let done = self.entries.installed_snapshot(state.next, &self.dedup);
        for Left { id, own } in done {
            self.watch.fwd.forget(id);
            let kind = own.kind;
            if self.retirement.committed(id) {
                continue;
            }
            if self.placement.policy.on_resolved(id) {
                continue;
            }
            // A decided change enters dedup whether it was applied or ignored.
            if kind == Kind::Reconfigure {
                self.actions.push(Action::Dropped { id, reason: DropReason::Unresolved });
                continue;
            }
            self.actions.push(Action::Committed { id, slot: through });
        }
        let kept_proposers = self.proposers.split_off(&Slot(state.next));
        let dropped_proposers = core::mem::replace(&mut self.proposers, kept_proposers);
        for a in dropped_proposers.into_values().filter(|a| a.waiting_content) {
            self.release_value_refs(&a.prop.working().value);
        }
        #[cfg(feature = "model")]
        self.probe_released();
        // The snapshot may carry this replica past its last led slot (`advance_committed`).
        if direct && !self.proposes_directly() {
            self.hand_on_unstarted();
        }
        self.raise_floor(state.next, core_state);
        self.advance_committed();
        self.advance_held();
        self.emit_commits();
        self.check_reads();
        // Resume fetching whatever the cluster decided after the snapshot. The snapshot
        // answered any outstanding request, so if peers compacted past it meanwhile, the
        // next one may be asked for at once.
        self.snapshot_asked = None;
        if let Some(peer) = self.catch_up.installed(self.committed) {
            self.request_catch_up(peer);
        }
        self.pump();
        self.flush();
        Ok(true)
    }

    fn check_state(&self, through: Slot, core_state: &Bytes) -> Result<CoreState, Error> {
        decode_state(through, core_state, &self.cfg.members)
            .filter(|s| s.leaders == self.cfg.leaders())
            .ok_or(Error::InvalidCoreState)
    }

    fn raise_floor(&mut self, next: u64, core_state: Bytes) {
        let floor = Slot(next);
        self.floor = next;
        self.log = self.log.split_off(&floor);
        self.registers = self.registers.split_off(&floor);
        self.seen = self.seen.split_off(&floor);
        self.raise_floor_content(next);
        #[cfg(feature = "model")]
        {
            self.decided_steps = self.decided_steps.split_off(&floor);
        }
        self.next_alloc = self.next_alloc.max(next);
        self.snapshot_state = Some(core_state);
        self.checkpoint();
    }

    /// Rewrites the durable state from scratch: everything recovery needs, nothing below the floor.
    fn checkpoint(&mut self) {
        let mut records = alloc::vec![Record::Incarnation(self.incarnation).encode()];
        if let Some(t) = self.reservation.checkpoint() {
            records.push(Record::Reservation { through: Slot(t) }.encode());
        }
        if let Some(state) = &self.snapshot_state {
            records.push(
                Record::Compacted { through: Slot(self.floor - 1), core_state: state.clone() }.encode(),
            );
        }
        // Content ahead of the registers and decisions that reference it (promise 1).
        records.extend(
            self.content.referenced().map(|(id, bytes)| Record::Data { id, bytes: bytes.clone() }.encode()),
        );
        self.content.mark_checkpointed();
        records.extend(
            self.registers
                .iter()
                .map(|(slot, reg)| Record::Recorder { slot: *slot, reg: reg.clone() }.encode()),
        );
        records.extend(
            self.log
                .iter()
                .map(|(slot, d)| Record::Decided { slot: *slot, proposal: d.proposal.clone() }.encode()),
        );
        // Writes made earlier in this call are already reflected in the checkpoint.
        self.gate.checkpoint(records);
    }

    /// A peer no longer has slots we need. Guarded by `emitted` (not `committed`): a
    /// replica blocked on missing content has `emitted < committed` and still needs a
    /// snapshot when holders compact past `emitted` (#172).
    pub(super) fn on_compacted(&mut self, from: NodeId, through: Slot) {
        if through.0 < self.emitted {
            return;
        }
        let quiet = self.snapshot_asked.is_none_or(|t| t.after(self.cfg.hedge_max) <= self.now);
        if quiet {
            self.snapshot_asked = Some(self.now);
            self.actions.push(Action::SnapshotNeeded { peer: from, through });
        }
    }
}

/// Core state covering every slot through `through`, if `bytes` is one.
pub(super) fn decode_state(through: Slot, bytes: &Bytes, members: &[NodeId]) -> Option<CoreState> {
    let state = CoreState::decode(bytes, members).ok()?;
    (through.0.checked_add(1) == Some(state.next) && state.next <= crate::types::MAX_SLOT).then_some(state)
}
