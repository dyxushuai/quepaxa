# verification

## Overview
Top-level formal verification, seeded-bug canary, and mutation-testing ratchet suite for QuePaxa. Directly houses the working-tree canary harness (`canaries.sh`, `canaries.tsv`, `canaries/*.patch`), staged mutation runner (`mutants-run.sh`), and mutation-coverage ratchet (`mutants-check.sh`), and aggregates the independent TLA+/TLAPS/everystate/TLC models (`./tla/README.md`) and Verus deductive proofs (`./verus/README.md`).

## Interface
- `[canaries.sh:rev]`, `[canaries.sh:ran]`: Snapshots the current working tree (including unstaged/untracked non-ignored files) via `git commit-tree`, verifies every `.patch` in `verification/canaries/` is listed in `verification/canaries.tsv`, applies each matching patch in a detached `git worktree`, runs its listed `<env>` + `<cmd>`, and asserts non-zero exit matching `<expect>` (supports optional `[name-filter]`).
- `[mutants-run.sh:run_stage]`: Runs `cargo-mutants` as a staged `--iterate` cascade (fast unit/integration tests under `[profile.mutants-fast]` first, then `quepaxa-sim` / `model_check` only on surviving mutants), caps local host concurrency by default, and supports `--in-place` in CI to reuse cached `target/` artifacts.
- `[mutants-check.sh:missed]`, `[mutants-check.sh:normalize]`: Ratchets `cargo-mutants` missed mutants (`mutants.out/missed.txt`) against `verification/mutants-accepted.txt` by stripping `:line:col:` spans (`normalize`) and failing if any `(file, operator, function)` occurrence count exceeds its accepted multiplicity.
- `./tla/README.md`: Independent TLA+ specifications (`QuePaxa.tla`, `Membership.tla`, `Reads.tla`, `Entries.tla`, `Content.tla`), TLAPS safety proofs, TLC configurations, seeded-bug checks, and Rust-to-TLA+ trace validation (`run.sh`, `prove.sh`, `traces.sh`).
- `./verus/README.md`: Verus deductive verification ports (`gate.rs`, `dedup.rs`, `schedule.rs`, `disk_health.rs`, `placement.rs`, `retirement.rs`, `entries.rs`, `recovery.rs`, `follow.rs`, `content.rs`) and regression-bug verifier (`prove.sh`).

## Invariants
- Canary completeness & freshness: `[canaries.sh:patch]` fails if any `.patch` file under `verification/canaries/` is missing from `verification/canaries.tsv` (`UNLISTED`), if a patch fails to apply (`STALE`), if the planted bug passes (`MISSED`), if it fails without matching `<expect>` (`WRONG`), or if `[name-filter]` matches zero entries (`ran -eq 0`).
- Mutation coverage ratchet: `[mutants-check.sh:new]` enforces multiplicity-exact matching after normalizing line/column positions so newly introduced missed mutants cannot slip past `verification/mutants-accepted.txt`.
- Child contracts: Preserves all invariants documented in `./tla/README.md` and `./verus/README.md`.

## Side Effects
- `[canaries.sh:work]`: Creates temporary `git` index copies (`mktemp`), anonymous tree/commit objects in git object storage (`git write-tree` / `git commit-tree`), detached `git worktree` checkouts under `mktemp -d` (removed on completion), and sets `CARGO_TARGET_DIR` (default `target/canaries`).
- `[mutants-check.sh:missed]`: Read-only comparison against `verification/mutants-accepted.txt` and the supplied `missed.txt` path.
- Child side effects: See `./tla/README.md` and `./verus/README.md` (tool downloads into `target/`, temporary TLC/Verus working directories, and `cargo test` invocations).

## Verification
- Run: `./verification/canaries.sh` (optional `[name-filter]`)
- Run: `./verification/mutants-run.sh --mode <core|multi|diff> [-- <cargo-mutants-args>...]`
- Run: `./verification/mutants-check.sh <mutants.out/missed.txt>`
- Run: `./verification/tla/run.sh`, `./verification/tla/prove.sh`, and `./verification/verus/prove.sh` (child verification suites)
