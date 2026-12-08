# replica

## Overview
Core sans-IO QuePaxa `Replica` state machine: proposal batching/forwarding/hedging, slot proposing, recording, durability gating (ADR 0002), log replay/compaction, batch custody, linearizable reads, leader placement, observer following, and removed-replica retirement.

## Interface
- `[mod.rs:Replica]`, `[mod.rs:ProposerPhase]`: `pub struct` (`Send + Sync`) sans-IO replica state machine (with `pub(super) enum ProposerPhase` and `pub(super)` helpers `apply_tuned_w`, `restart_placement_hold`, `[api.rs:Replica::begin]`); under `quepaxa_model` exposes `inspect`, `observe_state`, `observe_state_from`, `register_view`, `fingerprint`.
- `[init.rs:Replica::bootstrap]`, `[init.rs:Replica::new]`, `[init.rs:Replica::recover_new_cluster]`: `pub fn` constructors for fresh cluster genesis, recovering from non-empty durable `Bytes` frames, or splitting from a cross-cluster `CoreState` snapshot.
- `[api.rs:Replica::id]`, `[api.rs:Replica::wire_cluster_id]`, `[api.rs:Replica::incarnation]`, `[api.rs:Replica::commit_index]`, `[api.rs:Replica::metrics]`, `[api.rs:Replica::in_flight_slots]`, `[api.rs:Replica::set_in_flight_slots]`, `[api.rs:Replica::is_member]`, `[api.rs:Replica::members]`, `[api.rs:Replica::is_idle]`, `[api.rs:Replica::note_peer_rtt]`, `[api.rs:Replica::propose]`, `[api.rs:Replica::read_barrier]`, `[api.rs:Replica::propose_reconfiguration]`, `[api.rs:Replica::propose_leader_order]`, `[api.rs:Replica::handle]`, `[api.rs:Replica::handle_timeout]`, `[api.rs:Replica::next_deadline]`, `[api.rs:Replica::poll_actions]`: `pub fn` external event loop, proposal, read, and reconfiguration API.
- `[snapshot.rs:Replica::emitted_index]`, `[snapshot.rs:Replica::core_state]`, `[snapshot.rs:Replica::compact]`, `[snapshot.rs:Replica::install_snapshot]`: `pub fn` snapshot export, log compaction, and snapshot adoption API.
- `[gate.rs:Gate]`: `pub(super)` persist-before-send durability gate.
- `[custody.rs:Custody]`, `[custody.rs:ForwardTarget]`, `[custody.rs:Disseminated]`, `[custody.rs:PinOutcome]`, `[custody.rs:FetchServe]`: `pub(super)` batch content store leases, rule-R/P parking, and fetch custody.
- `[entries.rs:Entries]`, `[entries.rs:LocalBatch]`, `[entries.rs:At]`, `[entries.rs:Own]`, `[entries.rs:Left]`: `pub(super)` pending/relayed/forwarded queues, local batches, and own-proposal accounting.
- `[log_state.rs:LogState]`, `[log_state.rs:RecoveredLog]`, `[log_state.rs:HeldProposals]`, `[log_state.rs:RequestTarget]`, `[log_state.rs:Recorded]`, `[log_state.rs:CatchUpSlots]`, `[log_state.rs:EmittedSlot]`, `[log_state.rs:InstalledSnapshot]`: `pub(super)` timing-free safety state (`FR1`–`FR4`).
- `[follow.rs:Follow]`: `pub(super)` non-member observer log-following state machine (`is_follow_peer`, `start_follow`, `note_follow_heard`, `fire_follow` on `Replica`).
- `[placement.rs:Placement]`, `[placement.rs:TickInput]`, `[placement.rs:RttProbeInput]`, `[placement.rs:TickOutput]`, `[placement.rs:Periods]`, `[placement.rs:PeerTables]`, `[placement.rs:PROBE_INTERVAL]`, `[placement.rs:FRESH_FOR]`, `[placement.rs:ACTIVE_FOR]`, `[placement.rs:fresh]`: `pub(super)` adaptive leader placement probe/policy driver and helpers.
- `[reads.rs:Reads]`: `pub(super)` linearizable read-round queue and quorum tracker (`high_water`, `on_read_query`, `on_read_reply`, `submit_read`, `check_reads`, `read_catch_up_from`, `resend_reads`, `drop_reads` on `Replica`).
- `[recovery.rs:Phase]`, `[recovery.rs:CatchUp]`, `[reservation.rs:Reservation]`, `[rules.rs]`: `pub(super)` startup recovery phase, bulk catch-up, timing-free top-priority slot reservation, and pure Rule P / Rule R decision logic (`probe_peers`, `check_probe_answers`, `catch_up_window`, `catch_up_lag`, `catch_up_due`, `fallback_catch_up_peer`, `next_catch_up_peer`, `request_catch_up` on `Replica`).
- `[retire.rs:Retirement]`, `[retire.rs:Phase]`, `[retire.rs:Removal]`, `[retire.rs:Next]`: `pub(super)` removed-replica retirement barrier state machine (`note_progress`, `check_retired` on `Replica`).
- `[watch.rs:Watch]`, `[watch.rs:StepAside]`: `pub(super)` target liveness, reply delay, disk stall, and forward ack state.
- `[log.rs:Replica::on_request]`, `[log.rs:Replica::on_catch_up]`, `[log.rs:Replica::on_decided]`, `[log.rs:Replica::learn]`, `[log.rs:Replica::emit_commits]`, `[log.rs:Replica::broadcast_decided]`, `[log.rs:Replica::advance_committed]`, `[log.rs:Replica::note_placement_applied]`, `[messages.rs:Replica::on_message]`, `[messages.rs:Replica::pump]`, `[messages.rs:Replica::encode]`, `[messages.rs:Replica::encode_broadcast]`, `[messages.rs:Replica::send]`, `[messages.rs:Replica::send_gated]`, `[messages.rs:Replica::broadcast]`, `[messages.rs:Replica::broadcast_gated]`, `[messages.rs:Replica::hold_broadcast]`, `[proposing.rs:Replica::on_reply]`, `[proposing.rs:Replica::send_requests]`, `[proposing.rs:Replica::on_forward]`, `[proposing.rs:Replica::drive]`, `[proposing.rs:Replica::leads_now]`, `[proposing.rs:Replica::forward_cap]`, `[proposing.rs:Replica::hand_on_unstarted]`, `[proposing.rs:Replica::lost_slot]`, `[proposing_timers.rs:Replica::earliest_timer]`, `[proposing_timers.rs:Replica::fire_timers]`, `[proposing_timers.rs:Replica::note_request_rtt]`, `[proposing_timers.rs:Replica::resend_wait]`, `[proposing_timers.rs:Replica::hedge_delay]`, `[proposing_timers.rs:Replica::driving_window]`, `[proposing_timers.rs:Replica::slot_pace_at]`: `pub(super)`/`pub(in crate::replica)` protocol loop handlers.
- Subdirectories:
  - `./custody/README.md`: Timed fetch scheduling, staged forward expiration, and `Replica` custody wiring.
  - `./entries/README.md`: Batch packing, entry hand-back transitions, and `E1`–`E6`/`L1`/`Q1`–`Q2` boundary checks.
  - `./log_state/README.md`: Ordered watermarks, durable replay, snapshot compaction/installation, and `L1`–`L5` checks.
  - `./placement/README.md`: Placement policy state machine, hysteresis, and RTT cost ranking.
  - `./watch/README.md`: Disk-stall detection, forward ack tracking, and `Replica` suspicion/hedging hooks.

## Invariants
- `[gate.rs:Gate]`: Enforces ADR 0002 persist-before-send: no network frame leaves before `Record::Incarnation` is durable, `send_after_durable`/`after_durable` wait for pending writes, and `persisted` requires strictly increasing `PersistId`s (`Error::UnknownPersistId`).
- `[api.rs:Replica::begin]`, `[api.rs:Replica::submit]`: Reject calls with `Error::NotDrained` whenever `actions` is non-empty, enforce `Error::Busy` against `max_outstanding_proposals`, `Error::PayloadTooLarge` against `max_batch_bytes`, and `Error::RequestIdExhausted` at `READ_ID_BASE`.
- `[log_state.rs:LogState]`, `[custody.rs:Custody]`, `[reservation.rs:Reservation]`, `[rules.rs]`: Safety state (`FR1`–`FR4`) reads no clocks or `Timestamp`s; Rule R (`[log.rs:Replica::on_request]`) and Rule P (`[proposing.rs:Replica::send_requests]`) pin and persist referenced `Data` ahead of `Recorder`/`Decided` frames, and `Reservation` guarantees a restarted incarnation never reuses `LEADER_PRIORITY` in a reserved slot.
- `[proposing.rs:Replica::free_slot]`: Leaders stop starting slots once `schedule.leader(slot) != me` and skip slots already occupied or outside `committed + driving_window`.
- `[snapshot.rs:Replica::install_snapshot]`, `[snapshot.rs:Replica::on_compacted]`: Never rewind `emitted`; evaluate compaction against `emitted` rather than `committed`.
- `[retire.rs:Retirement::check]`: Reports `Action::Retired` only after a majority of the new epoch's members advertise durable `commit_index >= from` and a subsequent `Kind::Barrier` commits with this replica still excluded.

## Side Effects
- `[mod.rs:Replica]`, `[api.rs:Replica::handle]`, `[api.rs:Replica::handle_timeout]`, `[api.rs:Replica::propose]`, `[snapshot.rs:Replica::compact]`, `[snapshot.rs:Replica::install_snapshot]`: Mutate in-memory replica subsystems (`log_state`, `entries`, `custody`, `proposers`, `watch`, `placement`, `reads`, `recovery`, `follow`, `retirement`, `tuner`, `gate`, `metrics`) and enqueue `Action` items (`Persist`, `Send`, `Commit`, `Committed`, `ReadReady`, `SnapshotNeeded`, `Reconfigured`, `Retired`, `Dropped`) into `actions`.

## Verification
- Run: `cargo test -p quepaxa`
