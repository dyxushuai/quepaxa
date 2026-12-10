#!/usr/bin/env bash
# Trace validation:
# - slot_sim (crates/quepaxa/src/slot_sim_tests.rs) -> QuePaxaTrace.tla / QuePaxa.tla
# - Replica membership simulations (crates/quepaxa/src/replica/tla_traces/membership.rs)
#   -> MembershipTrace.tla / Membership.tla (+ planted-deviation canaries)
# - Replica content simulations (crates/quepaxa/src/replica/tla_traces/content_scenarios.rs)
#   -> ContentTrace.tla / Content.tla (+ planted-deviation canaries)
# - Replica reads simulations (crates/quepaxa/src/replica/tla_traces/reads_scenarios.rs)
#   -> ReadsTrace.tla / Reads.tla (+ planted-deviation canaries)
# - Replica entries simulations (crates/quepaxa/src/replica/tla_traces/entries_scenarios.rs)
#   -> EntriesTrace.tla / Entries.tla (+ planted-deviation canaries)
#
# Prints REJECTED and fails if any valid trace is not a behaviour of its spec, or
# MISSED/ERROR if any planted-deviation canary is not rejected cleanly.
# Uses everystate by default (no Java needed; set TLA_ENGINE=tlc for Java/Docker TLC).
# Usage: verification/tla/traces.sh
# Counts: QPX_TLA_TRACES (default 30), QPX_TLA_MEMBERSHIP_TRACES (6), QPX_TLA_CONTENT_TRACES (6),
#   QPX_TLA_READS_TRACES (6), QPX_TLA_ENTRIES_TRACES (6). Parallelism: TLA_TRACE_JOBS (up to 8).
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
source "$here/lib.sh"

case "${TLA_ENGINE:-auto}" in
  auto | everystate) ensure_everystate || exit 1 ;;
  tlc) ensure_tlc || exit 1 ;;
  *) echo "unknown TLA_ENGINE: ${TLA_ENGINE}" >&2; exit 2 ;;
esac

trace_jobs=${TLA_TRACE_JOBS:-}
if [[ -z $trace_jobs ]]; then
  if command -v nproc >/dev/null; then
    trace_jobs=$(nproc)
  elif command -v sysctl >/dev/null; then
    trace_jobs=$(sysctl -n hw.ncpu 2>/dev/null || echo 4)
  else
    trace_jobs=4
  fi
  (( trace_jobs > 8 )) && trace_jobs=8
fi
(( trace_jobs < 1 )) && trace_jobs=1

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/traces"
(
  cd "$root"
  QPX_TLA_TRACE_DIR="$work/traces"
  export QPX_TLA_TRACE_DIR
  export QPX_TLA_TRACES="${QPX_TLA_TRACES:-30}"
  export QPX_TLA_MEMBERSHIP_TRACES="${QPX_TLA_MEMBERSHIP_TRACES:-6}"
  export QPX_TLA_CONTENT_TRACES="${QPX_TLA_CONTENT_TRACES:-6}"
  export QPX_TLA_READS_TRACES="${QPX_TLA_READS_TRACES:-6}"
  export QPX_TLA_ENTRIES_TRACES="${QPX_TLA_ENTRIES_TRACES:-6}"
  cargo test -q -p quepaxa --lib export_tla_traces -- --ignored &&
    cargo test -q -p quepaxa --lib export_tla_membership_traces -- --ignored &&
    cargo test -q -p quepaxa --lib export_tla_content_traces -- --ignored &&
    cargo test -q -p quepaxa --lib export_tla_reads_traces -- --ignored &&
    cargo test -q -p quepaxa --lib export_tla_entries_traces -- --ignored
) > "$work/export.log" 2>&1 || { echo "FAIL    exporting traces:"; tail -30 "$work/export.log"; exit 1; }

failed=0

run_family() {
  local label=$1 spec=$2 trace_spec=$3 glob_pat=$4 timeout_s=$5
  local canary_pat=${6:-}
  local extra_spec=${7:-}
  local fam_dir=$work/family
  local res_dir=$work/results
  rm -rf "${fam_dir:?}" "${res_dir:?}"
  mkdir "$fam_dir" "$res_dir"
  mkdir "$fam_dir/base"
  cp "$here/$spec.tla" "$here/$trace_spec.tla" "$here/$trace_spec.cfg" "$fam_dir/base/"
  if [[ -n $extra_spec ]]; then
    cp "$here/$extra_spec.tla" "$fam_dir/base/"
  fi

  local -a kind=() files=()
  local trace
  while IFS= read -r trace; do
    [[ -n $trace ]] || continue
    kind+=(trace)
    files+=("$trace")
  done < <(compgen -G "$work/traces/$glob_pat" | sort)

  if [[ -n $canary_pat ]]; then
    while IFS= read -r trace; do
      [[ -n $trace ]] || continue
      kind+=(canary)
      files+=("$trace")
    done < <(compgen -G "$work/traces/$canary_pat" | sort)
  fi

  local total=${#files[@]}
  local -a pids=()
  local idx
  for ((idx = 0; idx < total; idx++)); do
    (
      local run_dir=$fam_dir/run-$idx
      local tr=${files[idx]}
      local k=${kind[idx]}
      local out status entries matched
      mkdir "$run_dir"
      cp "$fam_dir"/base/* "$run_dir/"
      cp "$tr" "$run_dir/TraceData.tla"
      out=$(TLA_WORKERS=1 tlc "$run_dir" "$timeout_s" "$trace_spec" 2>&1)
      status=$?
      if [[ $k == trace ]]; then
        if [[ $status -eq 12 ]] && grep -q "Invariant Unfinished is violated" <<< "$out"; then
          printf 'ACCEPTED\n' > "$res_dir/$idx"
        else
          entries=$(grep -c "event |->" "$tr" || true)
          matched=$(grep -oE "[0-9,]+ distinct states found" <<< "$out" | tail -1 | grep -oE "^[0-9,]+" || true)
          {
            printf 'FAIL\n'
            echo "REJECTED $(basename "$tr" .tla): matched ${matched:-0} of $entries entries (TLC status $status)"
            grep -E "^Error|violated" <<< "$out" | head -5 || true
          } > "$res_dir/$idx"
        fi
      else
        if [[ $status -eq 12 ]] && grep -q "Invariant Unfinished is violated" <<< "$out"; then
          {
            printf 'FAIL\n'
            echo "MISSED  canary $(basename "$tr" .tla): unexpectedly accepted by $trace_spec"
          } > "$res_dir/$idx"
        elif [[ $status -eq 0 ]] || { [[ $status -eq 12 ]] && grep -qE "Invariant .* is violated" <<< "$out"; }; then
          printf 'REJECTED_CANARY\n' > "$res_dir/$idx"
        else
          {
            printf 'FAIL\n'
            echo "ERROR   canary $(basename "$tr" .tla): unexpected TLC status $status"
            tail -15 <<< "$out"
          } > "$res_dir/$idx"
        fi
      fi
    ) &
    pids+=($!)
    if (( ${#pids[@]} >= trace_jobs )); then
      local p
      for p in "${pids[@]}"; do wait "$p" || true; done
      pids=()
    fi
  done
  local p
  for p in "${pids[@]}"; do wait "$p" || true; done

  local accepted=0 rejected=0 fam_failed=0 tag
  for ((idx = 0; idx < total; idx++)); do
    tag=$(head -n 1 "$res_dir/$idx" 2>/dev/null || echo "FAIL")
    case "$tag" in
      ACCEPTED) accepted=$((accepted + 1)) ;;
      REJECTED_CANARY) rejected=$((rejected + 1)) ;;
      *)
        tail -n +2 "$res_dir/$idx" 2>/dev/null || echo "ERROR   worker $idx produced no output"
        fam_failed=1
        failed=1
        ;;
    esac
  done

  if [[ $total -eq 0 || $accepted -eq 0 ]]; then
    echo "FAIL    trace validation ($label): matched $accepted valid traces (total $total) for $glob_pat"
    fam_failed=1
    failed=1
  fi
  if [[ -n $canary_pat && $rejected -eq 0 ]]; then
    echo "FAIL    trace validation ($label): rejected $rejected canaries for $canary_pat"
    fam_failed=1
    failed=1
  fi

  if [[ $fam_failed -eq 0 ]]; then
    if [[ -n $canary_pat ]]; then
      echo "OK      trace validation: $accepted traces matched $spec.tla, $rejected planted deviations rejected ($label)"
    else
      echo "OK      trace validation: $accepted traces matched $spec.tla ($label)"
    fi
  fi
}

run_family "slot_sim" QuePaxa QuePaxaTrace "trace-*.tla" 600
run_family "Replica membership" Membership MembershipTrace "membership-*.tla" 600 "canary-membership-*.tla"
run_family "Replica content" Content ContentTrace "content-*.tla" 600 "canary-content-*.tla"
run_family "Replica reads" Reads ReadsTrace "reads-*.tla" 600 "canary-reads-*.tla" Membership
run_family "Replica entries" Entries EntriesTrace "entries-*.tla" 600 "canary-entries-*.tla"
exit $failed
