# Contributing to QuePaxa

Follow these procedures when building, testing, and submitting changes to QuePaxa.
All code, documentation, and commit messages in this repository are in English.

## Environment setup

- Install Rust `1.89` or newer (edition `2024`, configured in [`Cargo.toml`](Cargo.toml)).
- Install `rustfmt`, `clippy`, `cargo-nextest`, `cargo-deny`, and target `thumbv7em-none-eabihf` for `#![no_std]` builds.
- Run heavy workloads (benchmarks, model checking, mutation testing, or full suites on shared machines) through [`scripts/heavy`](scripts/heavy) (`./scripts/heavy <command>`) so runs serialize under an exclusive `flock`.

## Run local checks (`scripts/check.sh`)

Run the fast-lane verification suite before opening a pull request:

```sh
./scripts/check.sh
```

Run individual lanes as needed:

- `./scripts/check.sh lint` runs `cargo fmt --all --check`, `cargo clippy --workspace --exclude quepaxa-sim --all-targets -- -D warnings`, `RUSTFLAGS="--cfg=quepaxa_model" cargo clippy -p quepaxa-sim --all-targets -- -D warnings`, standalone `quepaxa` and `quepaxa-multi` `clippy --tests`, `kv-tokio` `clippy` with `--features shuttle` (and `--features io-uring` on Linux), `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --exclude quepaxa-sim --no-deps`, and canary validation (`verification/canaries/*.patch` against `verification/canaries.tsv` and `git apply --check`).
- `./scripts/check.sh test` runs `cargo nextest run --workspace --exclude quepaxa-sim` (without `quepaxa_model`), runs `quepaxa-sim` with `RUSTFLAGS="--cfg=quepaxa_model"` and `--cargo-profile sim`, runs `kv-tokio` Shuttle tests (and `io-uring` on Linux), runs `cargo test --workspace --exclude quepaxa-sim --doc`, and executes `quepaxa` examples (`cluster`, `restart`, `membership`).
- `./scripts/check.sh no-std` builds `quepaxa` and `quepaxa-multi` for `--target thumbv7em-none-eabihf`.
- `./scripts/check.sh deny` runs `cargo deny check`.
- Packaging readiness: `cargo package --workspace --exclude kv-tokio --exclude quepaxa-sim --locked` and `cargo publish --dry-run --workspace --exclude kv-tokio --exclude quepaxa-sim`.

## Follow architecture and code budgets

Tests in [`crates/quepaxa/tests/architecture.rs`](crates/quepaxa/tests/architecture.rs) enforce these invariants:

- Keep every production `.rs` file under `crates/quepaxa/src`, `crates/quepaxa-multi/src`, `crates/quepaxa-ffi/src`, and `examples/kv-tokio/src` at or below 500 lines (`production_source_files_respect_500_loc_budget`). Split modules cleanly rather than growing files past 500 lines. Keep new test files at or below 500 lines (`test_files_respect_shrinking_loc_ratchet`).
- Keep `crates/quepaxa` dependent only on `bytes` and `crates/quepaxa-multi` dependent only on `bytes` and `quepaxa`, with `#![no_std]` and zero `std::` references in production code (`core_crate_stays_no_std_sans_io_single_dep`).
- Keep `FR1` to `FR4` safety modules timing-free (`safety_modules_never_read_clock_or_timing_params`) and module dependencies acyclic (lower-triangular). Never read `Timestamp`, `Instant`, `SystemTime`, `Duration`, or timing parameters inside safety modules.
- Avoid banned Raft terms (`lease_read`, `read_index`, `raft_term`, `journal`, `wal`) in public `quepaxa` and `quepaxa-multi` APIs (`public_api_avoids_confusing_raft_glossary_terms`); see [`GLOSSARY.md`](GLOSSARY.md).
- Verify all local Markdown links across root `*.md`, `docs/`, `crates/`, `examples/`, `scripts/`, and `verification/` (`markdown_local_links_resolve`). Use GitHub `blob/main/...` URLs in `README.md` so links work on `crates.io`.
- Satisfy workspace lints in [`Cargo.toml`](Cargo.toml): provide docs for public items (`missing_docs`), implement `Debug` (`missing_debug_implementations`), document `unsafe` blocks (`undocumented_unsafe_blocks`), and supply a `reason` on any `#[allow(...)]` (`allow_attributes_without_reason`).

## Run formal verification, canaries, and mutation tests

See [`verification/README.md`](verification/README.md) for detailed tooling setup:

- Run seeded-bug canaries with `./verification/canaries.sh` (or `./verification/canaries.sh <name>`). Update affected patches and `verification/canaries.tsv` whenever you modify covered logic.
- Run TLA+ model checking, TLAPS proofs, and Rust-to-TLA+ trace validation in [`verification/tla/README.md`](verification/tla/README.md) via `./verification/tla/run.sh`, `./verification/tla/prove.sh`, and `./verification/tla/traces.sh`.
- Run Verus deductive proofs on Linux `x86_64` via `./verification/verus/prove.sh --strict-drift` ([`verification/verus/README.md`](verification/verus/README.md)).
- Check `cargo-mutants` output against `verification/mutants-accepted.txt` using `./verification/mutants-check.sh <mutants.out/missed.txt>`.

## Format commits and pull requests

- Write commit messages in Conventional Commits format (`type(scope): summary`), imperative English, at or below 72 characters.
- Structure pull request descriptions with `Why`, `How`, and `Tests` sections listing exact commands and observed results.
- Preserve Wire v5, Durable v4, CoreState v7, QWAL v1, and C ABI 1.2 backwards compatibility ([`docs/formats.md`](docs/formats.md), [`docs/durability.md`](docs/durability.md), [`docs/operations.md`](docs/operations.md)). Additive, backwards-compatible changes bump minor versions.
