//! Public driving and query methods of [`Replica`]: proposals, reads, membership changes,
//! event feeding, timers and action draining.

use alloc::vec::Vec;
use bytes::Bytes;

use super::Replica;
use crate::api::{Action, Error, Input, MemberView, Metrics};
use crate::batch::{self, Entry, Item, Kind};
use crate::schedule::LeaderOrder;
use crate::types::{NodeId, ProposalId, READ_ID_BASE, Slot, Timestamp};

impl Replica {
    /// This replica's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.me
    }

    /// The `cluster_id` bytes sent and expected on the wire (incorporating any custom
    /// [`crate::Config::leader_order`]).
    #[must_use]
    pub fn wire_cluster_id(&self) -> [u8; 16] {
        self.wire.cluster_id
    }

    /// This start's incarnation, advanced on every recovery from durable records.
    ///
    /// Match it with [`Entry::incarnation`] and [`Replica::id`] when associating committed
    /// entries with current client requests: an older start may have used the same proposal id.
    #[must_use]
    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    /// Number of contiguous decided slots from the start of the log (including slots
    /// covered by a snapshot): the next slot to be decided in order.
    #[must_use]
    pub fn commit_index(&self) -> u64 {
        self.log_state.committed()
    }

    /// Counters for observability; see [`Metrics`] and
    /// [`guide::tuning`](crate::guide::tuning) for what they indicate.
    #[must_use]
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Number of slots this replica currently drives concurrently (`1..=cfg.max_in_flight_slots`).
    #[must_use]
    pub fn in_flight_slots(&self) -> u32 {
        self.window.active()
    }

    /// Sets how many slots this replica drives concurrently, within `1..=cfg.max_in_flight_slots`.
    ///
    /// Takes effect on the next call that drives slots ([`propose`](Self::propose),
    /// [`handle`](Self::handle), [`handle_timeout`](Self::handle_timeout)). Slots already in
    /// flight finish normally; the content store, peer-acceptance windows and reservation
    /// horizons keep their configured bounds and do not shrink or evict.
    ///
    /// # Errors
    ///
    /// - [`Error::OutOfRange`] if `slots` is `0` or exceeds `Config::max_in_flight_slots`.
    pub fn set_in_flight_slots(&mut self, slots: u32) -> Result<(), Error> {
        if slots == 0 {
            return Err(Error::OutOfRange("in_flight_slots must be positive"));
        }
        if slots > self.cfg.as_config().max_in_flight_slots {
            return Err(Error::OutOfRange("in_flight_slots must not exceed max_in_flight_slots"));
        }
        self.window.set_active(slots, self.now);
        self.metrics.in_flight_slots = u64::from(slots);
        Ok(())
    }

    /// Whether this replica is a voting member of the epoch in force at the committed prefix.
    ///
    /// Replicas outside the membership (non-voting observers and replicas warming up before
    /// joining) follow the log and serve linearizable reads without voting.
    #[must_use]
    pub fn is_member(&self) -> bool {
        self.log_state.is_member(self.me)
    }

    /// The members of the epoch in force at the committed prefix, in leader order (the
    /// leader first), with what this replica knows of each.
    #[must_use]
    pub fn members(&self) -> Vec<MemberView> {
        let committed = self.log_state.committed();
        self.log_state
            .committed_members()
            .iter()
            .map(|&id| MemberView {
                id,
                round_trip: self.placement.as_ref().and_then(|p| p.fresh_rtt(self.now, id)),
                committed: if id == self.me { Some(committed) } else { self.watch.peer_committed(id) },
                last_heard: self.watch.last_heard(id),
            })
            .collect()
    }

    /// Returns whether this replica has been permanently fenced after a storage or corruption failure.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.phase.fenced()
    }

    /// Permanently fences the replica, dropping all pending proposals and reads, stopping
    /// background timers, and discarding queued writes and sends.
    ///
    /// Leaves the replica in the same fenced state as [`Input::StorageFailed`]. Subsequent
    /// proposals and state-mutating calls fail with [`Error::Fenced`], and any
    /// [`Action::Dropped`] actions are queued for [`Replica::poll_actions`].
    pub fn fence(&mut self) {
        if self.phase.fenced() {
            return;
        }
        self.fence_inner();
        self.flush();
    }

    /// Whether this replica is actively fetching missing content, resolving decided slots,
    /// or waiting on an in-flight bulk catch-up request.
    #[must_use]
    pub fn has_pending_recovery(&self) -> bool {
        self.custody.has_pending_work() || !self.unresolved.is_empty() || self.catch_up.in_flight()
    }

    /// Whether this replica has no pending work, undrained actions, in-flight durability writes,
    /// active timers, or unemitted commits, and can sleep until the next external call.
    ///
    /// When `true` is returned, [`Replica::next_deadline`] is guaranteed to be `None` and the host
    /// needs no timer wakeup until a new request or [`Input`] arrives. Returns `false` when fenced
    /// (a fenced replica requires restart from durable state rather than idle sleep).
    #[must_use]
    pub fn is_idle(&self) -> bool {
        !self.phase.fenced()
            && self.phase.probe_at().is_none()
            && self.actions.is_empty()
            && self.inbox.is_empty()
            && self.gate.idle()
            && self.entries.is_idle()
            && self.proposers.is_empty()
            && self.reads.len() == 0
            && !self.log_state.has_pending_reconfiguration()
            && self.log_state.emitted() == self.log_state.committed()
            && self.log_state.committed() == self.log_state.held()
            && !self.custody.has_pending_work()
            && self.unresolved.is_empty()
            && self.earliest_timer().is_none()
    }

    /// Injects an externally measured physical round-trip time (`rtt_ns`, in nanoseconds) to
    /// `peer` observed at `now`.
    ///
    /// Used by multi-group hosts that probe each physical peer once per node rather than per
    /// group (typically with [`PlacementConfig::rtt_source`](crate::PlacementConfig::rtt_source)
    /// set to [`RttSource::Injected`](crate::RttSource::Injected)). Updates local
    /// `self -> peer` placement RTT (when `placement` is enabled) and seeds cold
    /// `request_rtt` before the first slot completes, without mutating consensus safety
    /// state or queuing [`Action`]s.
    pub fn note_peer_rtt(&mut self, now: Timestamp, peer: NodeId, rtt_ns: u64) {
        if self.phase.fenced() || peer == self.me {
            return;
        }
        self.now = self.now.max(now);
        if let Some(p) = &mut self.placement {
            p.note_rtt(now, peer, rtt_ns);
        }
        if self.pacing.can_seed_rtt() && self.log_state.committed_members().contains(&peer) {
            let members = self.log_state.committed_members();
            let seeded = match &self.placement {
                Some(p) => p.quorum_rtt_estimate(self.now, self.me, members),
                None => Some(self.pacing.request_rtt().map_or(rtt_ns, |prev| prev.max(rtt_ns))),
            };
            if let Some(rtt) = seeded {
                self.pacing.seed(rtt.min(self.cfg.hedge_max_ns()));
            }
        }
    }

    /// Queues `payload` to be appended to the log.
    ///
    /// The returned id later appears in exactly one of [`Action::Committed`] (the entry is
    /// in the log) or [`Action::Dropped`] — unless the replica crashes first, in which case
    /// the outcome is unknown. Entries are batched: concurrent proposals share slots. A
    /// replica that is not the leader forwards the entry to the leader, and proposes it
    /// itself if the leader does not commit it in time; it is committed at most once.
    ///
    /// # Errors
    ///
    /// - [`Error::Busy`] when [`Config::max_outstanding_proposals`](crate::Config::max_outstanding_proposals)
    ///   entries are already waiting: back off and retry after some commit.
    /// - [`Error::PayloadTooLarge`] if the entry alone exceeds
    ///   [`Config::max_batch_bytes`](crate::Config::max_batch_bytes).
    /// - [`Error::Fenced`] after a storage failure; [`Error::NotDrained`] if the previous
    ///   call's actions were not taken.
    /// - [`Error::RequestIdExhausted`] after this incarnation used every logged request id.
    pub fn propose(&mut self, now: Timestamp, payload: Bytes) -> Result<ProposalId, Error> {
        self.enqueue(now, payload, Kind::App)
    }

    /// Queues a batch of `payloads` to be appended to the log, pumping and flushing once so
    /// concurrent entries share consensus slots and timer/action bookkeeping is amortized.
    ///
    /// # Errors
    ///
    /// - [`Error::NotDrained`] if the previous call's actions were not taken.
    pub fn propose_batch(
        &mut self,
        now: Timestamp,
        payloads: impl IntoIterator<Item = Bytes>,
    ) -> Result<Vec<Result<ProposalId, Error>>, Error> {
        self.begin(now)?;
        let iter = payloads.into_iter();
        let mut out = Vec::with_capacity(iter.size_hint().0);
        for payload in iter {
            out.push(self.submit(payload, Kind::App));
        }
        if !out.is_empty() {
            self.pump();
            self.flush();
        }
        Ok(out)
    }

    /// Requests a linearizable read point.
    ///
    /// The returned id later appears in exactly one of [`Action::ReadReady`] or
    /// [`Action::Dropped`]: once the application has applied every commit up to the
    /// reported slot, reading its state reflects every write that completed before this
    /// call, on any replica. The read asks a majority for a bound and waits to apply up to
    /// it; it takes no slot and writes nothing. See [`guide::reads`](crate::guide::reads).
    ///
    /// Also serves as a merge drain barrier after pausing new proposals and draining local
    /// entries on a source group: `Action::ReadReady` is emitted only after all prior
    /// decided writes are applied. If [`Replica::install_snapshot`](Self::install_snapshot)
    /// advances the emitted prefix to or past the read bound, the read resolves immediately
    /// (or resumes catch-up if higher slots exist).
    ///
    /// # Errors
    ///
    /// [`Error::Busy`] (reads count against
    /// [`Config::max_outstanding_proposals`](crate::Config::max_outstanding_proposals) with
    /// proposals), [`Error::Fenced`], [`Error::NotDrained`], [`Error::RequestIdExhausted`].
    pub fn read_barrier(&mut self, now: Timestamp) -> Result<ProposalId, Error> {
        self.begin(now)?;
        let id = self.submit_read()?;
        self.pump();
        self.flush();
        Ok(id)
    }

    /// Proposes new membership: `members`, with `leader_order` as the preferred leaders
    /// (empty: by id).
    ///
    /// Once decided in slot `s` it takes effect at slot `s + 64`, reported by
    /// [`Action::Reconfigured`] in log order; the id is reported like a proposal's. If
    /// nothing else is written, the slots up to it are filled with empty batches (by the
    /// leader after a hedge delay, or another member if it is down), so a change completes
    /// without traffic. A
    /// replica joining the cluster runs with the original [`Config`](crate::Config) (its own
    /// id need not be a member) and catches up before its first slot. See
    /// [`guide::membership`](crate::guide::membership).
    ///
    /// A change carries the generation of the leader orders it was computed from. If
    /// another change or a leader rotation is decided first, every replica ignores it and
    /// its id is reported as [`Action::Dropped`] with [`DropReason::Superseded`](crate::DropReason::Superseded).
    /// [`DropReason::Unresolved`](crate::DropReason::Unresolved) means this replica learned
    /// it from an [`Replica::install_snapshot`](Self::install_snapshot) checkpoint and
    /// cannot tell whether it applied or was superseded (whereas covered `App` proposals
    /// resolve as [`Action::Committed`] at the snapshot's `through`).
    ///
    /// Retiring an entire group during a merge does not shrink `members` to `[]` (empty
    /// memberships are rejected). Instead, pause proposals on the source group, drain local
    /// proposals, wait for [`Replica::read_barrier`](Self::read_barrier)
    /// (`Action::ReadReady`), transfer state to the target, and remove the source locally;
    /// single-node removal from a still-live group uses `propose_reconfiguration` and waits
    /// for [`Action::Retired`].
    ///
    /// # Errors
    ///
    /// - [`Error::ReconfigurationPending`] while a change (decided, or proposed here) has
    ///   not taken effect.
    /// - [`Error::InvalidMembership`] if `members` is empty, has duplicates or more than 1024
    ///   ids, or `leader_order` is not a permutation of `members`.
    /// - As [`Replica::propose`] otherwise.
    pub fn propose_reconfiguration(
        &mut self,
        now: Timestamp,
        members: Vec<NodeId>,
        leader_order: Vec<NodeId>,
    ) -> Result<ProposalId, Error> {
        let validated = if !leader_order.is_empty() {
            LeaderOrder::try_new(&members, leader_order)?
        } else if let Some(p) = &self.placement {
            // Placement owns the order: members that stay are ranked by cost (as last
            // scheduled for ties and for those without one, a rotation not yet in force
            // included), so the change itself puts the best-placed member first; new ones,
            // never measured, go last.
            let by_id = LeaderOrder::validate_members(&members)?;
            let committed = Slot(self.log_state.committed());
            let in_force = self.log_state.schedule().member_sets_from(committed).last().unwrap_or_default();
            let order = p.placed_order(self.now, self.me, in_force, &by_id);
            LeaderOrder::try_new_with_sorted(&by_id, order)?
        } else {
            LeaderOrder::by_id(&members)?
        };
        self.check_no_change_pending()?;
        let change =
            crate::schedule::encode_change(self.log_state.schedule().generation(), validated.as_slice());
        self.enqueue(now, change, Kind::Reconfigure)
    }

    /// Proposes a new leader order for the members in force: `order` lists each of them
    /// once, the preferred leader first. A membership change that keeps the members, decided
    /// and reported like [`Replica::propose_reconfiguration`] (in C, call
    /// `qpx_propose_reconfiguration` with the current members and the new order).
    ///
    /// # Errors
    ///
    /// - [`Error::ReconfigurationPending`] while a change (decided, or proposed here) has
    ///   not taken effect.
    /// - [`Error::InvalidMembership`] if `order` is not a permutation of the members in force.
    /// - As [`Replica::propose`] otherwise.
    pub fn propose_leader_order(&mut self, now: Timestamp, order: Vec<NodeId>) -> Result<ProposalId, Error> {
        self.check_no_change_pending()?;
        let validated = LeaderOrder::try_new(self.log_state.committed_members(), order)?;
        let change =
            crate::schedule::encode_change(self.log_state.schedule().generation(), validated.as_slice());
        self.enqueue(now, change, Kind::Reconfigure)
    }

    fn check_no_change_pending(&self) -> Result<(), Error> {
        if self.log_state.has_pending_reconfiguration() || self.entries.proposing_change() {
            return Err(Error::ReconfigurationPending);
        }
        Ok(())
    }

    fn enqueue(&mut self, now: Timestamp, payload: Bytes, kind: Kind) -> Result<ProposalId, Error> {
        self.begin(now)?;
        let id = self.submit(payload, kind)?;
        self.pump();
        self.flush();
        Ok(id)
    }

    /// Queues a local entry; the caller pumps it.
    pub(super) fn submit(&mut self, payload: Bytes, kind: Kind) -> Result<ProposalId, Error> {
        if self.phase.fenced() {
            return Err(Error::Fenced);
        }
        let cfg = self.cfg.as_config();
        if self.entries.own_len() + self.reads.len() >= cfg.max_outstanding_proposals as usize {
            return Err(Error::Busy);
        }
        if self.next_proposal >= READ_ID_BASE {
            return Err(Error::RequestIdExhausted);
        }
        let id = ProposalId(self.next_proposal);
        let item =
            Item { entry: Entry { origin: self.me, incarnation: self.incarnation, id, payload }, kind };
        if !batch::fits_alone(&item, cfg.max_batch_bytes as usize) {
            return Err(Error::PayloadTooLarge);
        }
        let weight = crate::batch::Weighted::weight(&item);
        if self.entries.own_bytes().saturating_add(weight) > cfg.outstanding_bytes_cap() {
            return Err(Error::Busy);
        }
        self.next_proposal += 1;
        self.entries.submit(self.now, item);
        Ok(id)
    }

    /// Feeds one external event: a message from a peer, or the completion or failure of
    /// a [`Action::Persist`].
    ///
    /// Malformed messages, messages from other clusters, and replies or decisions from
    /// replicas outside every known epoch are counted in [`Metrics::messages_rejected`] and
    /// otherwise ignored. Requests (to record, to catch up, forwarded entries) are served for
    /// any replica of the cluster: a removed replica whose epochs were all pruned still
    /// needs them to retire. After a storage failure the
    /// replica is fenced: it reports outstanding proposals as [`Action::Dropped`] and
    /// ignores further events.
    ///
    /// # Errors
    ///
    /// - [`Error::UnknownPersistId`] if `Persisted` names an id never issued or already
    ///   acknowledged.
    /// - [`Error::NotDrained`] if the previous call's actions were not taken.
    pub fn handle(&mut self, now: Timestamp, input: Input) -> Result<(), Error> {
        self.begin(now)?;
        if self.phase.fenced() {
            return Ok(());
        }
        match input {
            Input::Message(bytes) => self.on_message(&bytes),
            Input::Persisted(id) => self.on_persisted(id)?,
            Input::StorageFailed => self.fence_inner(),
        }
        self.pump();
        self.flush();
        Ok(())
    }

    /// Fires the timers due at `now`: retransmission, hedging, slot takeover, catch-up.
    ///
    /// Call it when the clock reaches [`Replica::next_deadline`]. Calling it early is
    /// harmless (nothing that is not due happens); late only delays recovery.
    ///
    /// # Errors
    ///
    /// [`Error::NotDrained`] if the previous call's actions were not taken.
    pub fn handle_timeout(&mut self, now: Timestamp) -> Result<(), Error> {
        self.begin(now)?;
        if self.phase.fenced() {
            return Ok(());
        }
        self.fire_timers();
        self.pump();
        self.flush();
        Ok(())
    }

    /// When [`Replica::handle_timeout`] next needs to run; `None` if no timer is needed
    /// until the next call (and always after fencing). Re-read it after every call.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Timestamp> {
        if self.phase.fenced() { None } else { self.earliest_timer() }
    }

    /// Moves every pending action into `out` (appending), in the order to carry them out.
    ///
    /// Call it after every other method and before the next one: a call made while actions
    /// are pending fails with [`Error::NotDrained`], so none is ever lost.
    pub fn poll_actions(&mut self, out: &mut Vec<Action>) {
        out.append(&mut self.actions);
    }

    pub(super) fn begin(&mut self, now: Timestamp) -> Result<(), Error> {
        if !self.actions.is_empty() {
            return Err(Error::NotDrained);
        }
        self.now = self.now.max(now);
        Ok(())
    }
}
