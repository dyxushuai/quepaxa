//! Deterministic simulator and invariant oracles for `quepaxa`.
//!
//! Drives real [`quepaxa::Replica`]s through their public API over a seeded virtual network and
//! virtual disks: messages are delayed, reordered, dropped, duplicated and partitioned;
//! replicas crash (losing unsynced writes, possibly tearing the write in progress) and
//! restart with a fresh seed. After every action the log-level oracles run; after the
//! fault phase the cluster must converge and commit every live proposal.

mod config;
pub mod custody;
pub mod disk;
pub mod invariants;
mod kv;
pub mod model;
pub mod multi;
pub mod multi_invariants;
mod rng;
mod sim;
mod sim_core;
mod trace;

pub use config::{Report, SimConfig, WriteWeights};
pub use rng::SplitMix64;
pub use sim::Sim;

// Compiles and runs the README's code blocks as doctests. It lives here because this crate
// is never published: in the packaged `quepaxa` the README's path would not resolve.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeDoctests;
