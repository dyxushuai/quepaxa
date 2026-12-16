#!/usr/bin/env bash
# Staged cascade runner for cargo-mutants.
# Runs fast unit/integration tests first (under [profile.mutants-fast], opt-level=0 with
# optimized deps) to kill ~90%+ of mutants in seconds, then uses `cargo mutants --iterate`
# to run heavy `quepaxa-sim` / `model_check` suites ONLY on the surviving tail.
#
# Usage:
#   verification/mutants-run.sh --mode <core|multi|diff> [--in-place] [-o <dir>] [-- <cargo-mutants-args>...]
#
# Modes:
#   core  Mutates `quepaxa`:
#           Stage 1: quepaxa + quepaxa-multi + quepaxa-ffi (mutants-fast)
#           Stage 2: quepaxa-sim excluding model_check (mutants)
#           Stage 3: quepaxa-sim::model_check only (mutants)
#   multi Mutates `quepaxa-multi`:
#           Stage 1: quepaxa-multi only (mutants-fast)
#           Stage 2: 5 quepaxa-sim multi binaries only (mutants)
#   diff  Mutates `quepaxa` + `quepaxa-multi` (pass `--in-diff <file>` after `--`):
#           Same 3-stage cascade as `core`.
set -euo pipefail

mode=""
in_place=0
out_dir="."
extra_args=()

while [ $# -gt 0 ]; do
  case "$1" in
    --mode)
      mode="${2:-}"
      shift 2
      ;;
    --mode=*)
      mode="${1#*=}"
      shift
      ;;
    --in-place)
      in_place=1
      shift
      ;;
    -o|--output)
      out_dir="${2:-}"
      shift 2
      ;;
    --output=*)
      out_dir="${1#*=}"
      shift
      ;;
    --)
      shift
      extra_args=("$@")
      break
      ;;
    -h|--help)
      sed -n '2,18p' "$0"
      exit 0
      ;;
    *)
      echo "unknown option: $1 (pass extra cargo-mutants args after --)" >&2
      exit 2
      ;;
  esac
done

case "$mode" in
  core|multi|diff) ;;
  *) echo "missing or invalid --mode <core|multi|diff>: '$mode'" >&2; exit 2 ;;
esac

case " ${RUSTFLAGS:-} " in
  *" --cfg=quepaxa_model "*|*" --cfg quepaxa_model "*) ;;
  *) export RUSTFLAGS="${RUSTFLAGS:+${RUSTFLAGS} }--cfg=quepaxa_model" ;;
esac

# Outside CI, cap concurrency to half the host cores (min 2) with 1 mutant worker
# so a local run cannot saturate or freeze a workstation.
if [ "${CI:-}" != "true" ]; then
  has_jobs=0
  has_js=0
  for a in "${extra_args[@]}"; do
    case "$a" in
      -j|--jobs|--jobs=*) has_jobs=1 ;;
      --jobserver-tasks|--jobserver-tasks=*) has_js=1 ;;
    esac
  done
  cpus=$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)
  half=$(( (cpus + 1) / 2 ))
  [ "$half" -lt 2 ] && half=2
  if [ "$has_jobs" -eq 0 ]; then
    extra_args=(-j 1 "${extra_args[@]}")
  fi
  if [ "$has_js" -eq 0 ]; then
    extra_args=(--jobserver-tasks "$half" "${extra_args[@]}")
  fi
  export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-$half}"
fi

tmp_dir=$(mktemp -d)
cleanup() {
  rm -rf "$tmp_dir"
  if [ "$in_place" -eq 1 ]; then
    git checkout -- crates/ 2>/dev/null || true
  fi
}
trap cleanup EXIT

base_args=(--test-tool nextest --no-shuffle -o "$out_dir")
case "$mode" in
  core)  base_args+=(-p quepaxa) ;;
  multi) base_args+=(-p quepaxa-multi) ;;
  diff)  base_args+=(-p quepaxa -p quepaxa-multi) ;;
esac
if [ "$in_place" -eq 1 ]; then
  base_args+=(--in-place)
fi
if [ "${#extra_args[@]}" -gt 0 ]; then
  base_args+=("${extra_args[@]}")
fi

mut_dir="$out_dir/mutants.out"
prior_timeouts="$tmp_dir/prior_timeouts.txt"
: > "$prior_timeouts"

count_lines() {
  [ -f "$1" ] && wc -l < "$1" | tr -d ' ' || echo 0
}

has_survivors() {
  [ -s "$mut_dir/missed.txt" ] || [ -s "$mut_dir/timeout.txt" ]
}

if command -v cargo-mutants >/dev/null 2>&1; then
  mutants_cmd=(cargo-mutants mutants)
else
  mutants_cmd=(cargo mutants)
fi

run_stage() {
  local name=$1
  local profile=$2
  local min_timeout=$3
  shift 3
  echo "=== mutants-run [$mode] $name (profile=$profile, min-timeout=${min_timeout}s) ==="
  local status=0
  "${mutants_cmd[@]}" \
    "${base_args[@]}" \
    --profile "$profile" \
    --minimum-test-timeout "$min_timeout" \
    "$@" || status=$?
  case "$status" in
    0|2|3) ;;
    *)
      echo "::error::cargo-mutants ($mode/$name) failed (exit $status)" >&2
      exit 1
      ;;
  esac
  test -f "$mut_dir/outcomes.json"
  echo "=== [$mode] $name done: caught=$(count_lines "$mut_dir/caught.txt") prev_caught=$(count_lines "$mut_dir/previously_caught.txt") missed=$(count_lines "$mut_dir/missed.txt") timeout=$(count_lines "$mut_dir/timeout.txt") unviable=$(count_lines "$mut_dir/unviable.txt") ==="
}

record_timeouts() {
  if [ -s "$mut_dir/timeout.txt" ]; then
    cat "$mut_dir/timeout.txt" >> "$prior_timeouts"
  fi
}

# Stage 1: fast unit/integration tests (skips compiling quepaxa-sim).
case "$mode" in
  core|diff)
    run_stage "stage1-unit" "mutants-fast" 45 \
      --test-package quepaxa --test-package quepaxa-multi --test-package quepaxa-ffi
    ;;
  multi)
    run_stage "stage1-multi-unit" "mutants-fast" 45 \
      --test-package quepaxa-multi
    ;;
esac
record_timeouts

# Stage 2: fast simulation tests ONLY for Stage 1 survivors.
if has_survivors; then
  case "$mode" in
    core|diff)
      run_stage "stage2-sim-fast" "mutants" 90 \
        --iterate --test-package quepaxa-sim -- -E 'not binary(model_check)'
      ;;
    multi)
      run_stage "stage2-sim-multi" "mutants" 90 \
        --iterate --test-package quepaxa-sim \
        -C --test -C multi_group \
        -C --test -C multi_recovery \
        -C --test -C fault_hardening \
        -C --test -C multi_edge_cases \
        -C --test -C split_oracle_regression
      ;;
  esac
  record_timeouts
else
  echo "=== [$mode] all mutants eliminated in stage 1; skipping sim stages ==="
fi

# Stage 3: exhaustive model_check ONLY for Stage 2 survivors (core/diff only).
if [ "$mode" != "multi" ] && has_survivors; then
  run_stage "stage3-model-check" "mutants" 180 \
    --iterate --test-package quepaxa-sim \
    -C --test -C model_check
fi

# Soundness reconciliation: if a mutant timed out in an earlier stage and was
# NOT caught by a later stage (so it remains in missed.txt), move it back into
# timeout.txt so timeouts can never be masked across stages.
if [ -s "$prior_timeouts" ] && [ -s "$mut_dir/missed.txt" ]; then
  sort -u "$prior_timeouts" > "$tmp_dir/pt_sorted.txt"
  grep -Fxf "$tmp_dir/pt_sorted.txt" "$mut_dir/missed.txt" >> "$mut_dir/timeout.txt" || true
  if [ -s "$mut_dir/timeout.txt" ]; then
    sort -u "$mut_dir/timeout.txt" -o "$mut_dir/timeout.txt"
  fi
  grep -Fvxf "$tmp_dir/pt_sorted.txt" "$mut_dir/missed.txt" > "$tmp_dir/missed_filtered.txt" || true
  mv "$tmp_dir/missed_filtered.txt" "$mut_dir/missed.txt"
fi

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  caught_total=$(( $(count_lines "$mut_dir/caught.txt") + $(count_lines "$mut_dir/previously_caught.txt") ))
  {
    echo "### Mutants ($mode)"
    echo "- caught+unviable (all stages): $caught_total"
    echo "- missed: $(count_lines "$mut_dir/missed.txt")"
    echo "- timeout: $(count_lines "$mut_dir/timeout.txt")"
  } >> "$GITHUB_STEP_SUMMARY"
fi
