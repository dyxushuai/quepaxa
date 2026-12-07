#!/usr/bin/env bash
# Fails if cargo-mutants missed a mutant that verification/mutants-accepted.txt does not
# list, or if any supplied --timeouts file has timed-out mutants, so mutation coverage can
# only ratchet up. Locations are ignored (they move with every edit); a mutant is its
# file, operator and function, and the list must name it as many times as it is missed
# (one entry per site).
#
# Usage: verification/mutants-check.sh [--report-stale] [--timeouts <timeout.txt>...] <missed.txt>...
set -euo pipefail
root=$(git rev-parse --show-toplevel)

usage() {
  echo "usage: $0 [--report-stale] [--timeouts <timeout.txt>...] <missed.txt>..." >&2
}

report_stale=0
timeout_files=()
missed_files=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --report-stale)
      report_stale=1
      shift
      ;;
    --timeouts)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      timeout_files+=("$2")
      shift 2
      ;;
    --timeouts=*)
      timeout_files+=("${1#--timeouts=}")
      shift
      ;;
    --)
      shift
      while [[ $# -gt 0 ]]; do
        missed_files+=("$1")
        shift
      done
      ;;
    -*)
      echo "unknown option: $1" >&2
      usage
      exit 2
      ;;
    *)
      missed_files+=("$1")
      shift
      ;;
  esac
done

if [[ ${#missed_files[@]} -eq 0 && ${#timeout_files[@]} -eq 0 ]]; then
  usage
  exit 2
fi

normalize() { sed -E 's/:[0-9]+:[0-9]+: /: /'; }

accepted_stream() {
  awk '!/^#/ && !/^[[:space:]]*$/ { print }' "$root/verification/mutants-accepted.txt" | normalize
}

missed_stream() {
  local f
  for f in "${missed_files[@]}"; do
    if [[ -f "$f" ]]; then
      awk '!/^[[:space:]]*$/ { print }' "$f"
    fi
  done | normalize
}

missed_status=0
{
  accepted_stream
  printf '__MUTANTS_SPLIT__\n'
  missed_stream
} | awk -v report_stale="$report_stale" '
  $0 == "__MUTANTS_SPLIT__" { in_missed = 1; next }
  !in_missed {
    if (!($0 in allowed)) {
      order[++n_order] = $0
    }
    allowed[$0]++
    next
  }
  {
    seen[$0]++
    if (seen[$0] > allowed[$0]) {
      new_missed[++n_new] = $0
    }
  }
  END {
    if (n_new > 0) {
      print "Missed mutants not in verification/mutants-accepted.txt (add a test, or accept with a reason):"
      for (i = 1; i <= n_new; i++) {
        print new_missed[i]
      }
    }
    if (report_stale == 1) {
      for (i = 1; i <= n_order; i++) {
        k = order[i]
        s = seen[k] + 0
        if (allowed[k] > s) {
          if (!printed_stale_header) {
            print "Stale entries in verification/mutants-accepted.txt (allowed > seen):"
            printed_stale_header = 1
          }
          printf "  allowed %d, seen %d: %s\n", allowed[k], s, k
        }
      }
    }
    if (n_new > 0) {
      exit 1
    }
  }
' || missed_status=$?

has_timeouts=0
for tf in "${timeout_files[@]}"; do
  if [[ -f "$tf" ]]; then
    non_empty=$(awk '!/^[[:space:]]*$/ { print }' "$tf")
    if [[ -n "$non_empty" ]]; then
      if [[ $has_timeouts -eq 0 ]]; then
        echo "Timed-out mutants (fix or speed up the slow test; timeouts are never ignored):"
        has_timeouts=1
      fi
      echo "$non_empty"
    fi
  fi
done

if [[ $missed_status -ne 0 || $has_timeouts -ne 0 ]]; then
  exit 1
fi

echo "no new missed mutants"
