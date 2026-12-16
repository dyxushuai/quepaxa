//! Fast, low-latency [QuePaxa](https://bford.info/pub/os/quepaxa/quepaxa.pdf) consensus for
//! state machine replication. This sans-IO, `no_std` replicated log commits in one round
//! trip, pipelines slots for high throughput, and never stalls on election timeouts.
//!
//! A cluster of replicas agrees on one ordered log of opaque entries, tolerating the crash
//! (and recovery) of any minority. QuePaxa's distinguishing property is that **liveness
//! never depends on timeouts**. A leader gives a 1-RTT fast path with microsecond core
//! commit latency (`5.1 µs` unpipelined, `332 ns` pipelined). When the leader is slow,
//! partitioned, or gone, any replica drives any slot with randomized priorities so the log
//! keeps moving with no election stall.
//!
//! # Sans-IO
//!
//! A [`Replica`] never touches the network, a disk or a clock, and owns no threads. You feed
//! it events and carry out the [`Action`]s it returns: persist these records, send these
//! messages, apply this slot. That makes the same code run under Tokio, a custom event loop,
//! a deterministic simulator or a C program (see the `quepaxa-ffi` crate), and it is why the
//! crate is `no_std` (with `alloc`).
//!
//! # Quick start
//!
//! A single-member cluster commits on its own:
//!
//! ```
//! use bytes::Bytes;
//! use quepaxa::{Action, Config, Frame, Input, NodeId, Replica, Timestamp};
//!
//! let cfg = Config::new([7; 16], NodeId(0), vec![NodeId(0)], [42; 32]);
//! let mut replica = Replica::bootstrap(cfg, Timestamp(0))?;
//! let mut disk = Vec::new();
//! let mut actions = Vec::new();
//!
//! replica.poll_actions(&mut actions); // after every call, before the next one
//! replica.propose(Timestamp(0), Bytes::from_static(b"hello"))?;
//! replica.poll_actions(&mut actions);
//!
//! let mut committed = Vec::new();
//! while !actions.is_empty() {
//!     for action in std::mem::take(&mut actions) {
//!         match action {
//!             // Durable first (append + fsync), then `then` messages, then report.
//!             Action::Persist { id, records, then, .. } => {
//!                 disk.extend(records.into_iter().map(Frame::into_bytes));
//!                 assert!(then.is_empty());
//!                 replica.handle(Timestamp(0), Input::Persisted(id))?;
//!             }
//!             Action::Send(_out) => { /* deliver out.frame to out.to */ }
//!             Action::Commit { entries, .. } => committed.extend(entries.into_iter().map(|e| e.payload)),
//!             _ => {}
//!         }
//!     }
//!     replica.poll_actions(&mut actions);
//! }
//! assert_eq!(committed, [Bytes::from_static(b"hello")]);
//! # Ok::<(), quepaxa::Error>(())
//! ```
//!
//! # Where to go next
//!
//! The [`guide`] explains each part of an embedding in its own chapter:
//! [driving the replica](guide::driving), [durability and restart](guide::durability),
//! [snapshots](guide::snapshots), [linearizable reads](guide::reads),
//! [membership and leaders](guide::membership), [tuning](guide::tuning),
//! [operations](guide::operations) and [how the protocol works](guide::protocol). Runnable programs are in the crate's
//! `examples/` directory; `examples/kv-tokio` in the repository is a complete networked,
//! `fsync`ed key-value store with a load generator.
//!
//! # Guarantees
//!
//! - **Agreement and validity:** every replica applies the same entries in the same order,
//!   and only entries that were proposed; each entry at most once.
//! - **Crash recovery:** replies never leave before the state they report is durable, and a
//!   restarted replica never contradicts what it said before — given storage that keeps
//!   the promises in [`guide::durability`].
//! - **Linearizable reads** on any replica, without a log slot ([quorum reads](guide::reads)).
//! - **Liveness** whenever a majority of the members can communicate, without depending on
//!   timeouts or a stable leader.
//!
//! These are checked by unit and property tests, a deterministic simulator with crashes,
//! partitions and membership changes, model checking of the real replica, fuzzing, mutation
//! testing, seeded-bug canaries and an independent TLA+ model under `verification/tla/`.
//! The crate assumes crash faults: peers are not malicious, so authenticate
//! the network yourself if it is not trusted.
//!
//! # Features and platforms
//!
//! No default features; internal `--cfg quepaxa_model` test instrumentation is not a Cargo
//! feature and is not part of the public API. The
//! core builds for any target with `alloc`, including `wasm32-unknown-unknown` and
//! `thumbv7em-none-eabihf`; it is tested on Linux, macOS and Windows. Minimum Rust: 1.89.
//!
//! Wire v5, Durable v4, CoreState v7, and the public Rust API follow Semantic Versioning for
//! `1.0`: minor versions remain backwards-compatible, and the changelog lists every release.
#![no_std]
#![warn(clippy::missing_errors_doc, clippy::missing_panics_doc)]
// A replica must never take its host down: failures are `Error`s or fencing.
#![cfg_attr(not(any(test, kani)), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

extern crate alloc;

mod api;
mod batch;
#[cfg(test)]
mod bug_prop_tests;
mod codec;
mod content;
mod core_state;
mod crc;
mod dedup;
mod durable;
mod frame;
pub mod guide;
#[cfg(quepaxa_model)]
#[doc(hidden)]
pub mod inspect;
mod pipeline_tuner;
mod probe;
mod proposal;
mod proposer;
mod recorder;
mod replica;
mod rng;
mod schedule;
#[cfg(test)]
mod slot_sim_tests;
mod types;
mod wire;

pub use api::{
    Action, Config, ConfigError, DropReason, Error, Input, MemberView, MembershipError, Metrics, Outbound,
    OutboundClass, PersistMode, PlacementConfig, RttSource,
};
pub use batch::Entry;
pub use codec::{PacketHeader, peek_header};
pub use frame::Frame;
pub use replica::Replica;
pub use types::{NodeId, PersistId, ProposalId, Slot, Timestamp};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Replica>();
    assert_send_sync::<Config>();
    assert_send_sync::<PlacementConfig>();
    assert_send_sync::<RttSource>();
    assert_send_sync::<Input>();
    assert_send_sync::<Outbound>();
    assert_send_sync::<OutboundClass>();
    assert_send_sync::<Frame>();
    assert_send_sync::<PacketHeader>();
    assert_send_sync::<Action>();
    assert_send_sync::<PersistMode>();
    assert_send_sync::<DropReason>();
    assert_send_sync::<MemberView>();
    assert_send_sync::<Metrics>();
    assert_send_sync::<Error>();
    assert_send_sync::<ConfigError>();
    assert_send_sync::<MembershipError>();
    assert_send_sync::<Entry>();
    assert_send_sync::<NodeId>();
    assert_send_sync::<Slot>();
    assert_send_sync::<Timestamp>();
    assert_send_sync::<ProposalId>();
    assert_send_sync::<PersistId>();
    #[cfg(quepaxa_model)]
    {
        assert_send_sync::<inspect::FastHasher>();
        assert_send_sync::<inspect::ProposalView>();
        assert_send_sync::<inspect::RegisterView>();
        assert_send_sync::<inspect::Observation>();
        assert_send_sync::<inspect::Inspection>();
        assert_send_sync::<inspect::EntryProbes>();
        assert_send_sync::<inspect::DataIdView>();
    }
};
