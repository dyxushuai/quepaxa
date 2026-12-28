# scripts

## Overview
Repository automation scripts for running the PR fast-lane verification suite, managing release branches and tags, and serializing heavy local verification runs under a machine-wide file lock.

## Interface
- `scripts/check.sh [fast|lint|test|no-std|deny]` `[check.sh:lint]`, `[check.sh:tests]`, `[check.sh:no_std]`, `[check.sh:deny]`:
  - `fast` (default): runs `lint`, `tests`, `no_std`, and `deny` sequentially.
  - `lint`: runs `cargo fmt --all --check`, `cargo clippy` on the workspace, standalone `quepaxa` and `quepaxa-multi`, and `kv-tokio` (`--features shuttle` and, on Linux, `--features io-uring`), builds docs with `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`, and checks every `verification/canaries/*.patch` against `verification/canaries.tsv` and `git apply --check`.
  - `test`: runs `cargo nextest run` for workspace crates (excluding `quepaxa-sim`), `quepaxa-sim` with `--cargo-profile sim`, and `kv-tokio` with `--features shuttle --bin kv-tokio`, plus `cargo test --workspace --doc` and `quepaxa` examples (`cluster`, `restart`, `membership`).
  - `no-std`: builds `quepaxa` and `quepaxa-multi` for `--target thumbv7em-none-eabihf`.
  - `deny`: runs `cargo deny check`.
- `scripts/check.sh release X.Y.Z` `[check.sh:release]`, `[check.sh:version_of]`: Verifies `origin/main` `Cargo.toml` version matches `X.Y.Z`, pushes `origin/main` to `refs/heads/release/X.Y.Z`, and dispatches `ci.yml` and `nightly.yml` workflows via `gh`.
- `scripts/check.sh tag X.Y.Z` `[check.sh:tag]`, `[check.sh:run_of]`: Checks that `ci.yml` and `nightly.yml` `workflow_dispatch` runs on `release/X.Y.Z` both report `success` on `origin/release/X.Y.Z`, then creates and pushes annotated tag `vX.Y.Z`.
- `scripts/heavy <command> [args...]` `[heavy:flock]`: Runs a heavy command under an exclusive `flock` lock.
- `scripts/build_llms_txt.py [--write|--check]` `[build_llms_txt.py:main]`: Builds `llms-full.txt`, `site/llms.txt`, and `site/llms-full.txt`, and validates `llms.txt`, Markdown local links, `CITATION.cff`, `codemeta.json`, `site/index.html` metadata and JSON-LD, `site/sitemap.xml`, `site/robots.txt`, `1280x640` PNG social previews, sync status, and ASCII dash hygiene.
- `scripts/verify_content.py` / `scripts/test_verify_content.py`: Enforces content-placement contracts (`PLACE-01`, `PLACE-02`, `META-01`, `INV-01`) and version sync (`VER-01`) across `Cargo.toml`, `CITATION.cff`, `codemeta.json`, `README.md`, and `site/index.html`, with regression fixtures.

## Invariants
- `[check.sh:set]` / `[heavy:set]`: Both scripts enforce `set -euo pipefail`.
- `[check.sh:cd]`: `check.sh` changes directory to the repository root (`$(dirname "$0")/..`) before executing any subcommand.
- `[check.sh:release]` / `[check.sh:tag]`: Require exactly 2 positional arguments (exiting with status `2` otherwise); `release` refuses to push unless `origin/main` root `Cargo.toml` declares `version = "X.Y.Z"`; `tag` refuses to tag unless both `ci.yml` and `nightly.yml` dispatched runs succeeded for the exact `origin/release/X.Y.Z` commit SHA.
- `[check.sh:lint]`: Every `verification/canaries/*.patch` basename must appear as an exact entry in column 1 of `verification/canaries.tsv` and pass `git apply --check`.
- `[heavy:flock]`: Uses `${QPX_HEAVY_LOCK:-${XDG_RUNTIME_DIR:-/tmp}/quepaxa-heavy.lock}` as the machine-wide lock file.

## Side Effects
- `[check.sh:lint]` / `[check.sh:tests]` / `[check.sh:no_std]` / `[check.sh:deny]`: Compiles workspace crates, runs tests/simulations/examples, and writes build artifacts under `target/`.
- `[check.sh:release]` / `[check.sh:tag]`: Fetches `origin`, pushes remote branch `release/X.Y.Z` or annotated tag `vX.Y.Z` to `origin`, and triggers GitHub Actions workflows via `gh workflow run`.
- `[heavy:flock]`: Acquires an exclusive advisory `flock` lock on the lock file (creating it if needed) and replaces the process via `exec "$@"`.

## Verification
- Run: `shellcheck scripts/check.sh scripts/heavy`
