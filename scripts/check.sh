#!/usr/bin/env bash
# The project's checks from one place: the fast lane CI runs on every PR (its jobs call
# this script), and the release check that runs only before a release.
#
#   scripts/check.sh [fast]          lint, test, no-std and deny: what a PR must pass
#   scripts/check.sh lint|test|no-std|deny
#   scripts/check.sh release X.Y.Z   push origin/main as release/X.Y.Z, dispatch CI and nightly
#   scripts/check.sh tag X.Y.Z       tag vX.Y.Z once both release-check runs passed on it
set -euo pipefail
cd "$(dirname "$0")/.."

lint() {
  cargo fmt --all --check
  cargo clippy --workspace --exclude quepaxa-sim --all-targets -- -D warnings
  RUSTFLAGS="${RUSTFLAGS:-} --cfg=quepaxa_model" cargo clippy -p quepaxa --tests -- -D warnings
  RUSTFLAGS="${RUSTFLAGS:-} --cfg=quepaxa_model" cargo clippy -p quepaxa-sim --all-targets -- -D warnings
  # Check quepaxa and quepaxa-multi standalone without model instrumentation.
  cargo clippy -p quepaxa --tests -- -D warnings
  cargo clippy -p quepaxa-multi --tests -- -D warnings
  # kv-tokio's shuttle build swaps std::sync for shuttle's.
  cargo clippy -p kv-tokio --all-targets --features shuttle -- -D warnings
  if [ "$(uname -s)" = "Linux" ]; then
    cargo clippy -p kv-tokio --all-targets --features io-uring -- -D warnings
  fi
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --exclude quepaxa-sim --no-deps
  # Keep canary patches applicable cleanly on every PR (`canaries.tsv` sync is in verification_invariants.rs).
  for patch in verification/canaries/*.patch; do
    git apply --check "$patch"
  done
  # Surface Verus drift on PRs without blocking fast-lane iteration; pass STRICT_VERUS_DRIFT=1 (or run verification/verus/prove.sh --strict-drift at release) to enforce.
  local verus_drift=0 verus_header=1
  while IFS=$'\t' read -r verus_file audited_commit upstream_paths _ || [ -n "${verus_file:-}" ]; do
    if [ "$verus_header" -eq 1 ]; then
      verus_header=0
      continue
    fi
    [[ -z "${verus_file:-}" || "$verus_file" == \#* ]] && continue
    local -a upstream=()
    IFS=',' read -r -a upstream <<< "$upstream_paths"
    if git cat-file -e "${audited_commit}^{commit}" 2>/dev/null; then
      local drift
      drift=$(git rev-list --count "${audited_commit}..HEAD" -- "${upstream[@]}")
      if [ "$drift" -gt 0 ]; then
        echo "verus drift warning: $verus_file ($drift commit(s) changed $upstream_paths since ${audited_commit:0:12}; re-audit via verification/verus/prove.sh)" >&2
        verus_drift=1
      fi
    fi
  done < verification/verus/sources.tsv
  if [ "${STRICT_VERUS_DRIFT:-0}" -eq 1 ] && [ "$verus_drift" -ne 0 ]; then
    return 1
  fi
}

tests() {
  cargo nextest run --workspace --exclude quepaxa-sim --no-fail-fast --no-tests=pass
  cargo test --workspace --exclude quepaxa-sim --doc
  # The documented examples assert their results.
  for e in cluster restart membership; do cargo run -q -p quepaxa --example "$e"; done
  # Simulations and model checking run optimized with debug assertions kept ([profile.sim]).
  RUSTFLAGS="${RUSTFLAGS:-} --cfg=quepaxa_model" cargo nextest run --cargo-profile sim -p quepaxa-sim --no-fail-fast
  cargo nextest run -p kv-tokio --features shuttle --bin kv-tokio --no-fail-fast
  if [ "$(uname -s)" = "Linux" ]; then
    cargo nextest run -p kv-tokio --features io-uring --bin kv-tokio --no-fail-fast -E 'test(io_uring)'
  fi
}

no_std() {
  cargo build -p quepaxa --target thumbv7em-none-eabihf
  cargo build -p quepaxa-multi --target thumbv7em-none-eabihf
}

deny() { cargo deny check; }

version_of() { git show "$1:Cargo.toml" | sed -n 's/^version = "\(.*\)"/\1/p' | head -1; }

release() {
  local v=$1 sha
  git fetch -q origin
  sha=$(git rev-parse origin/main)
  [ "$(version_of "$sha")" = "$v" ] || { echo "origin/main is not version $v" >&2; exit 1; }
  git push -q origin "$sha:refs/heads/release/$v"
  gh workflow run ci.yml --ref "release/$v"
  gh workflow run nightly.yml --ref "release/$v"
  echo "release/$v = $sha; when both runs pass: scripts/check.sh tag $v"
}

# The newest dispatched run of a workflow on release/X.Y.Z: "<conclusion> <headSha>".
run_of() {
  gh run list --workflow "$1" --branch "release/$2" --event workflow_dispatch -L 1 \
    --json conclusion,headSha --jq '.[0] | "\(.conclusion) \(.headSha)"'
}

tag() {
  local v=$1 sha w r
  git fetch -q origin
  sha=$(git rev-parse "origin/release/$v")
  for w in ci.yml nightly.yml; do
    r=$(run_of "$w" "$v")
    [ "$r" = "success $sha" ] || { echo "$w on release/$v: $r (want success $sha)" >&2; exit 1; }
  done
  git tag -a "v$v" -m "v$v" "$sha"
  git push -q origin "v$v"
  echo "tagged v$v at $sha; the release workflow builds and publishes it"
}

case ${1:-fast} in
  fast) lint; tests; no_std; deny ;;
  lint) lint ;;
  test) tests ;;
  no-std) no_std ;;
  deny) deny ;;
  release | tag) [ $# -eq 2 ] || { echo "usage: $0 $1 X.Y.Z" >&2; exit 2; }; "$1" "$2" ;;
  *) sed -n '2,8p' "$0" >&2; exit 2 ;;
esac
