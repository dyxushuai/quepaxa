# No optional `quepaxa-tokio` adapter crate

Issue #162 asked whether to extract the Tokio event loop, group-commit writer, and peer
link scaffolding from `examples/kv-tokio` into an optional published `quepaxa-tokio` crate
that takes only storage and transport callbacks from services. We reach a **No-Go** decision
and keep `quepaxa` strictly sans-IO without shipping a runtime adapter crate.

## Reasons

- **Consistent with `STRATEGY.md` boundaries.** `STRATEGY.md` §Boundaries states that client
  APIs, storage engines, and transports belong to the services built on `quepaxa`, and that
  `examples/kv-tokio` stays a reference runtime and benchmark rather than a published
  dependency. Shipping `quepaxa-tokio` would pull runtime opinions, backpressure policies,
  wire framing (`PeerFrame`), and lifecycle callbacks into the consensus repository's public
  API surface.
- **Callback abstractions obscure critical host invariants.** As
  [ADR 0005](0005-kv-tokio-runtime-threads.md) demonstrates, threading choices (separate IO
  tasks, single-owner core thread, group-commit writer thread, and FIFO apply thread), bounded
  queue capacities, snapshot offloading, and [`OutboundClass`] stream separation (`Control`,
  `Consensus`, `Bulk`) are tightly coupled to a host's storage engine, disk latency regime, and
  tail-latency budget. Wrapping `Replica` behind async traits either locks services into
  `kv-tokio`'s exact four-part layout or leaks `Action` ordering and
  [ADR 0002](0002-structural-persist-before-send.md) durability rules through the abstraction.
- **Single minimal core and focused verification.** Keeping `quepaxa` strictly `no_std + alloc`
  with deterministic sans-IO execution ([ADR 0001](0001-sans-io-core.md)) keeps `cargo deny`,
  MSRV, embedded targets, deterministic simulation, and TLA+/Verus verification focused on the
  engine rather than runtime glue. Pre-1.0, wire, durable, and core APIs also break directly;
  a second public Rust crate would double breaking-API maintenance before the core stabilizes.

## What we do instead

- Keep `examples/kv-tokio` as the concrete, copy-adaptable reference runtime
  ([ADR 0005](0005-kv-tokio-runtime-threads.md)).
- Keep integration guidance inside `crates/quepaxa` itself (`crate::guide::driving` and
  `crate::guide::operations`) so service teams can implement their own Tokio or custom host
  loop cleanly without guessing at invariants.

## Conditions for revisiting

Revisit this decision only if all of the following hold:

1. `quepaxa` has reached 1.0 with a stable core `Replica` and `Action` API.
2. Multiple independent production services embedding `quepaxa` on Tokio converge on the
   same non-trivial scheduling and framing boilerplate (for example, `OutboundClass` stream
   routing, group-commit batching, and bounded core/apply pipelining) that cannot be cleanly
   reused by adapting `examples/kv-tokio`.
3. `STRATEGY.md` §Boundaries is explicitly revised first, and any future adapter remains a
   separate crate outside `quepaxa` core so [ADR 0001](0001-sans-io-core.md) is preserved.

[`OutboundClass`]: ../../crates/quepaxa/src/api.rs
