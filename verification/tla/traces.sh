#!/usr/bin/env bash
# Trace validation:
# - slot_sim (crates/quepaxa/src/slot_sim.rs) -> QuePaxaTrace.tla / QuePaxa.tla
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
# Needs Java 11+ (or Docker) and cargo. Usage: verification/tla/traces.sh
# Counts: QPX_TLA_TRACES (default 30), QPX_TLA_MEMBERSHIP_TRACES (6), QPX_TLA_CONTENT_TRACES (6),
#   QPX_TLA_READS_TRACES (6), QPX_TLA_ENTRIES_TRACES (6).
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
source "$here/lib.sh"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/traces" "$work/spec"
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
  rm -rf "${work:?}/spec"
  mkdir "$work/spec"
  cp "$here/$spec.tla" "$here/$trace_spec.tla" "$here/$trace_spec.cfg" "$work/spec/"
  if [[ -n $extra_spec ]]; then
    cp "$here/$extra_spec.tla" "$work/spec/"
  fi

  local accepted=0 rejected=0
  for trace in "$work"/traces/$glob_pat; do
    cp "$trace" "$work/spec/TraceData.tla"
    local entries out status matched
    entries=$(grep -c "event |->" "$trace")
    out=$(tlc "$work/spec" "$timeout_s" "$trace_spec" 2>&1)
    status=$?
    if [[ $status -eq 12 ]] && grep -q "Invariant Unfinished is violated" <<< "$out"; then
      accepted=$((accepted + 1))
    else
      matched=$(grep -oE "[0-9,]+ distinct states found" <<< "$out" | tail -1 | grep -oE "^[0-9,]+")
      echo "REJECTED $(basename "$trace" .tla): matched ${matched:-0} of $entries entries (TLC status $status)"
      grep -E "^Error|violated" <<< "$out" | head -5
      failed=1
    fi
  done

  if [[ -n $canary_pat ]]; then
    for trace in "$work"/traces/$canary_pat; do
      cp "$trace" "$work/spec/TraceData.tla"
      local out status
      out=$(tlc "$work/spec" "$timeout_s" "$trace_spec" 2>&1)
      status=$?
      if [[ $status -eq 12 ]] && grep -q "Invariant Unfinished is violated" <<< "$out"; then
        echo "MISSED  canary $(basename "$trace" .tla): unexpectedly accepted by $trace_spec"
        failed=1
      elif [[ $status -eq 0 ]] || { [[ $status -eq 12 ]] && grep -qE "Invariant .* is violated" <<< "$out"; }; then
        rejected=$((rejected + 1))
      else
        echo "ERROR   canary $(basename "$trace" .tla): unexpected TLC status $status"
        tail -15 <<< "$out"
        failed=1
      fi
    done
  fi

  if [[ $failed -eq 0 ]]; then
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
