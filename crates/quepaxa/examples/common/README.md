# common

## Overview
Shared in-memory cluster driver (`Cluster`, `Node`) used by `crates/quepaxa/examples/*` to execute sans-IO `Replica` actions against an in-memory disk log, FIFO message queue, and virtual nanosecond clock.

## Interface
- `[mod.rs:Node]`: `pub struct` storing a replica (`Option<Replica>`), its durable `disk: Vec<Bytes>`, applied `Bytes` payloads, `next_slot`, latest `snapshot`, committed proposal ids, read barriers, `reconfigured` epochs, and `retired` epoch.
- `[mod.rs:Cluster]`: `pub struct` multi-node simulation harness with FIFO `net` queue and virtual `now` clock (`Cluster::new`, `from_configs`, `add`, `replica`, `propose`, `read_barrier`, `propose_reconfiguration`, `crash`, `restart`, `snapshot_and_compact`, `run_for`, `settle`).
- `[mod.rs:config]`: `pub fn` building a cluster `Config` for replica `id`, `members`, and restart counter `start`.
- `[mod.rs:show]`: `pub fn` converting applied `Bytes` slices into UTF-8 `String`s for example output.

## Invariants
- `[mod.rs:Cluster::execute]`: Appends `Action::Persist` records (or clears `disk` first when `replace == true`) before releasing `then` outbound frames and feeding `Input::Persisted(id)`, and skips `Action::Commit` slots below `node.next_slot` after restarts.
- `[mod.rs:Cluster::install_from]`: Adopts a peer's application snapshot only when `Replica::install_snapshot` returns `Ok(true)` so stale snapshots never rewind `node.applied`.
- `[mod.rs:Cluster::run_for]`: Drains all queued network deliveries before advancing `now` to the minimum `Replica::next_deadline`.
- `[mod.rs:config]`: Encodes `start` into `seed[1]` so restarts never reuse a seed.

## Side Effects
- `[mod.rs:Cluster]`: Mutates in-memory `nodes` (`replica`, `disk`, `applied`, `snapshot`), `net`, and virtual `now` across proposals, reads, reconfigurations, crashes, restarts, compactions, and `run_for` steps.

## Verification
- Run: `cargo test -p quepaxa --examples` (or `cargo run -p quepaxa --example <cluster|membership|restart>`)
