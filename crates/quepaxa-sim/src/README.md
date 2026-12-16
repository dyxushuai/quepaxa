# src

## Overview
Core source of the deterministic simulator and invariant oracle crate (`quepaxa-sim`), containing the single-group simulator (`Sim`), the multi-group simulator (`MultiSim`), the delay-bounded model checker (`model`), global/per-replica/custody/KV-linearizability oracles (`invariants`, `custody`, `kv`, `multi_invariants`), PRNG (`SplitMix64`), and bounded trace logging (`TraceLog`).

## Interface
- `[lib.rs]`: Re-exports `Sim`, `Report`, `SimConfig`, `WriteWeights`, and `SplitMix64`; includes `#[cfg(doctest)]` `ReadmeDoctests` from `../../../README.md`.
- `[sim_core.rs]`: Shared `Clock<E>`, `Faults`, and `chance` helpers used by `Sim` and `MultiSim`.
- `[config.rs]`: `WriteWeights`, `SimConfig` (`hostile`, `durability_stress`, `progress_bound_ms`), `Report`, `ModelConfig` (`new`), and `ModelReport`.
- `[rng.rs:SplitMix64]`: Deterministic PRNG (`new`, `next_u64`, `below`).
- `[invariants/]`: `Epochs` (`members`, `majority`, `majority_mask`), `History` (`decided`, `forget`, `observe_replica_cow`, `observe_replica`, `observe`), `Ledger` (`proposed`, `commit`, `acknowledged`, `is_committed`, `slots`, `entries`, `proposals`), `Progress` (`observe`, `holds`, `held`, `clear`), and `check_replica`.
- `[custody/]`: `Custody` (`new`, `on_append`, `on_replace`, `needs_check`, `check_decided`) and `check_disks`.
- `[disk.rs]`: Virtual byte-level WAL framing, `TornTail`, `tear`, and recovery helpers (`encode_byte_log`, `encode_with_torn_tail`, `recover_byte_log`, `assert_unstripped_tail_rejected`).
- `[multi.rs:MultiSim]`: Multi-group deterministic simulator (`new`, `create_cluster_group`, `shard`, `shard_mut`, `run`, `settle_until_idle`, `check_idle_window`, `all_shards_idle`) and `pub(crate)` harness items (`MultiEvent`, `GroupSnap`, `SimNode`, `SplitScript`).
- `[multi_invariants.rs]`: `MultiGroupOracle` (`new`, `ensure_group`, `write_invoked`, `write_completed`, `read_invoked`, `read_ready`, `read_dropped`, `node_restarted`, `abandon_group_node`, `snapshot_installed`, `record_commit`, `node_state`, `deterministic_state_through`, `seed_split_child`, `total_committed_slots`, `total_reads`, `check_all`) and `check_shard_invariants`.
- `[sim/]`: Single-group `Sim` implementation (`mod.rs`, `actions.rs`, `dispatch.rs`, `faults.rs`, `lifecycle.rs`, `workload.rs`).
- `[kv.rs]`, `[trace.rs]`: KV linearizability oracle (`KEYS`, `key_of`, `write_payload`, `State`, `Kv`) and FNV-1a ring logger (`TraceLog`).
- Subdirectory `./model`: [./model/README.md](./model/README.md) - Bounded systematic model checker (`model::check`).
- Subdirectory `./multi`: [./multi/README.md](./multi/README.md) - `MultiSimConfig`, `MultiSimReport`, and `MultiSim` event/lifecycle internals.

## Invariants
- `[sim/mod.rs:Sim::run]`, `[sim/mod.rs:SimState::converged]`: Fails if `same_time > 100_000` (livelock), if members/observers do not converge within `fault_phase_ms + heal_budget_ms` (`ledger.slots()`, `emitted_index == commit_index`, zero `outstanding` / `pending_reads`, `live_registers == 0` on observers, zero pending `Event::Restart` in `queue`, and `reorder_in_force_us.is_some()` when `cfg.reorder.is_some()`), or if `Kv::check` fails.
- `[sim/mod.rs:Sim::new]`, `[sim/actions.rs:SimState::check_internal]`, `[invariants/]`: Enforces `nodes_len <= 64` in `Sim::new`, `check_replica` (`E1/E2/E4/E5/E6`, `Q1`, `Q2`) on every touched replica, plus G1/G3/G4/G5 and G6b (`Custody::check_decided`) after every dispatched event; G6a (`Custody::on_append` / `Custody::on_replace`) is enforced on disk mutation in `Node::land`.
- `[sim/actions.rs:SimState::check_progress]`, `[sim/actions.rs:SimState::check_timer_storm]`: Enforces R4 progress bounds (`progress_bound_ms` when `drop <= 50`) for connected healthy majorities and aborts on zero-progress past-deadline timer storms.
- `[custody/mod.rs:Custody]`: G6a verifies every `Recorder` record's `ENTRY_REF` items have preceding durable `Data` records; G6b verifies every decided slot's references are durably held (or `< floor`) at a majority of `Epochs::members(slot)`.
- `[kv.rs:Kv::check]`: Verifies strict linearizability of every completed `read_barrier` using event ordinals and agreed log positions.
- `[multi.rs:MultiSim::run]`, `[multi_invariants.rs:check_shard_invariants]`: Enforces `is_idle() ==> next_deadline().is_none()`, `metrics().total_groups == group_count()`, `shard_for_group(id, num_shards) == shard_id`, strict commit agreement, and per-group KV linearizability.
- `[config.rs:inline_batch_bytes]`: Draws `{64, 256, u32::MAX}` deterministically from `(seed, node)` without perturbing the main RNG stream.

## Side Effects
- `[sim/mod.rs:Sim]`, `[trace.rs:TraceLog]`: Reads `QPX_TRACE`, `QPX_SIM_PROBES`, and `QPX_TAIL` environment variables; prints entry probes to `stderr` when `QPX_SIM_PROBES` is set.
- `[sim/]`, `[multi.rs:MultiSim]`: Maintains deterministic in-memory virtual disks (`durable`/`wal`), snapshots, priority-queue event heaps, partition cuts, KV state, and bounded FNV-1a trace logs.
- Subdirectory side effects: see [./model/README.md](./model/README.md) and [./multi/README.md](./multi/README.md).

## Verification
- Run: `cargo test -p quepaxa-sim`
