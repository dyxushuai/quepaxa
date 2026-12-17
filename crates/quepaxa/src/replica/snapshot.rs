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
use crate::types::{NodeId, Slot, Timestamp};

impl Replica {
    /// Number of slots already returned as [`Action::Commit`] or covered by an installed
    /// snapshot: the application state corresponds to this prefix.
    #[must_use]
    pub fn emitted_index(&self) -> u64 {
        self.log_state.emitted()
    }

    /// Replica state that must be stored with an application snapshot. It covers exactly
    /// the commits already returned by [`Replica::poll_actions`]; take it after applying them.
    #[must_use]
    pub fn core_state(&self) -> Bytes {
        let cfg = self.cfg.as_config();
        self.log_state.core_state(cfg.cluster_id, cfg.leaders())
    }

    /// Discards log state up to and including `through`, which the application has
    /// durably snapshotted together with `core_state` (taken right after applying slot
    /// `through`).
    ///
    /// The replica then emits a checkpoint: an [`Action::Persist`] with [`PersistMode::Replace`](crate::PersistMode::Replace)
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
        let cfg = self.cfg.as_config();
        if let Some(next) =
            self.log_state.compact(through, core_state, &cfg.members, &cfg.leaders(), cfg.cluster_id)?
        {
            self.raise_floor_side_effects(next);
        }
        self.flush();
        Ok(())
    }

    /// Checks whether a snapshot covering slots up to `through` with `core_state` is valid
    /// and newer than what this replica has already emitted, without mutating `self` or
    /// requiring [`Replica::poll_actions`] to have drained.
    ///
    /// Returns `Ok(false)` when this replica already emitted every slot the snapshot covers,
    /// and `Ok(true)` when [`Replica::install_snapshot`] would adopt it.
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidCoreState`] if `core_state` is malformed, does not cover exactly
    ///   the slots through `through`, or was built under another leader order.
    /// - [`Error::Fenced`] after a storage failure.
    pub fn can_install_snapshot(&self, through: Slot, core_state: &[u8]) -> Result<bool, Error> {
        if self.phase.fenced() {
            return Err(Error::Fenced);
        }
        let cfg = self.cfg.as_config();
        self.log_state.can_install_snapshot(through, core_state, &cfg.members, &cfg.leaders(), cfg.cluster_id)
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
        let direct = self.proposes_directly();
        let cfg = self.cfg.as_config();
        let Some(installed) = self.log_state.install_snapshot(
            through,
            core_state,
            &cfg.members,
            &cfg.leaders(),
            cfg.cluster_id,
            self.me,
        )?
        else {
            return Ok(false);
        };
        if !self.outside() {
            self.follow.stop();
        } else if let Some(interval) = self.cfg.follow_interval_ns() {
            self.follow.arm_if_idle(self.now, interval);
        }
        if installed.committed_advanced {
            self.pacing.note_committed(self.now);
        }
        if self.placement.is_some() {
            self.restart_placement_hold();
        }
        // Local work the snapshot already contains is resolved from its dedup state. Local
        // batches in covered slots, still proposed or already decided there but not yet
        // applied: whatever of them committed is resolved here, the rest is proposed again.
        let done = self.entries.installed_snapshot(installed.next, self.log_state.dedup());
        for Left { id, own } in done {
            self.watch.forget_entry(id);
            let kind = own.kind;
            if self.retirement.committed(id) {
                continue;
            }
            if self.placement.as_mut().is_some_and(|p| p.on_resolved(id)) {
                continue;
            }
            // A decided change enters dedup whether it was applied or ignored.
            if kind == Kind::Reconfigure {
                self.actions.push(Action::Dropped { id, reason: DropReason::Unresolved });
                continue;
            }
            self.actions.push(Action::Committed { id, slot: through });
        }
        self.proposers = self.proposers.split_off(&Slot(installed.next));
        self.entries.probe_released();
        self.retain_watch_peers();
        // The snapshot may carry this replica past its last led slot (`advance_committed`).
        if direct && !self.proposes_directly() {
            self.hand_on_unstarted();
        }
        self.raise_floor_side_effects(installed.next);
        self.advance_committed();
        self.advance_held();
        self.emit_commits();
        self.check_reads();
        // Resume fetching whatever the cluster decided after the snapshot. The snapshot
        // answered any outstanding request, so if peers compacted past it meanwhile, the
        // next one may be asked for at once.
        self.snapshot_asked = None;
        if let Some(peer) = self.catch_up.installed(self.log_state.committed()) {
            self.request_catch_up(peer);
        }
        self.pump();
        self.flush();
        Ok(true)
    }

    fn raise_floor_side_effects(&mut self, next: u64) {
        self.seen = self.seen.split_off(&Slot(next));
        self.unresolved = self.unresolved.split_off(&Slot(next));
        self.raise_floor_content(next);
        self.prune_peer_incarnations();
        self.next_alloc = self.next_alloc.max(next);
        self.checkpoint();
    }

    /// Rewrites the durable state from scratch: everything recovery needs, nothing below the floor.
    fn checkpoint(&mut self) {
        let records = self.log_state.checkpoint_records(
            super::log_state::genesis_meta(self.cfg.as_config()),
            self.incarnation,
            self.reservation.checkpoint(),
            self.custody.referenced(),
        );
        self.custody.mark_checkpointed();
        // Writes made earlier in this call are already reflected in the checkpoint.
        self.gate.checkpoint(records);
    }

    /// A peer no longer has slots we need. Guarded by `emitted` (not `committed`): a
    /// replica blocked on missing content has `emitted < committed` and still needs a
    /// snapshot when holders compact past `emitted` (#172).
    pub(super) fn on_compacted(&mut self, from: NodeId, through: Slot) {
        if through.0 < self.log_state.emitted() {
            return;
        }
        let quiet = self.snapshot_asked.is_none_or(|t| t.after(self.cfg.hedge_max_ns()) <= self.now);
        if quiet {
            self.snapshot_asked = Some(self.now);
            self.actions.push(Action::SnapshotNeeded { peer: from, through });
        }
    }
}
