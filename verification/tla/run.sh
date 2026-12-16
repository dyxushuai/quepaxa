#!/usr/bin/env bash
# Checks the independent TLA+ models with everystate (safety, simulation, seeded bugs,
# and traces without Java/Docker) and Java TLC (models with liveness PROPERTIES):
# - QuePaxa.tla, one slot: too large to exhaust, so random behaviours (simulation mode) run
#   for TLA_SECONDS and must find no violation; so must QuePaxaProof.tla, the proof's
#   inductive invariant on the same model (prove.sh checks the proof itself).
# - Membership.tla, changes across slots (order-only ones and leader rotations included),
#   durability and retirement: checked exhaustively.
# - Reads.tla, linearizable reads on top of it: exhaustive with fixed membership, simulated
#   across membership changes (too large to exhaust).
# - Entries.tla, where entries wait until they commit (#187): exhaustive, liveness included (TLC).
# - Content.tla, batch content behind references (#172): exhaustive, liveness included (TLC).
# Then every seeded bug must be found (within TLA_BUG_SECONDS), so the check cannot
# silently stop checking anything.
#
# Finally, trace validation (traces.sh) checks the Rust implementation against the specs.
#
# Needs cargo (plus Java 11+ or Docker only when checking `entries` or `content` liveness, or
# with TLA_ENGINE=tlc / TLA_CROSS_CHECK=1 / cross-check). Usage: verification/tla/run.sh [part...],
# where a part is quepaxa, membership, reads, entries, content, bugs, traces or cross-check
# (all except cross-check by default); nightly runs them as parallel jobs, since together they
# outlast one job's time limit. TLA_WORKERS sets worker count (auto by default); TLA_ENGINE selects
# auto|everystate|tlc; TLA_CROSS_CHECK=1 compares exhaustive membership/reads distinct states
# between everystate and Java TLC.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
seconds=${TLA_SECONDS:-120}
bug_seconds=${TLA_BUG_SECONDS:-120}
membership_seconds=${TLA_MEMBERSHIP_SECONDS:-1800}
cross_check=${TLA_CROSS_CHECK:-0}
source "$here/lib.sh"

parts=("$@")
[[ ${#parts[@]} -eq 0 ]] && parts=(quepaxa membership reads entries content bugs traces)
for part in "${parts[@]}"; do
  [[ $part =~ ^(quepaxa|membership|membership-core|membership-quorum|membership-order|reads|entries|content|bugs|traces|cross-check)$ ]] || { echo "unknown part: $part"; exit 2; }
done
runs() { [[ " ${parts[*]} " == *" $1 "* ]]; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0

simulate=(-simulate -depth 300)

# simulate <label> <spec> <config> <files...>: random behaviours for $seconds, no violation
# allowed.
simulate_ok() {
  local label=$1 spec=$2 cfg=$3 dir=$work/$3
  mkdir "$dir"
  cp "${@:4}" "$dir/"
  local out status
  out=$(tlc "$dir" "$seconds" "$spec" -config "$cfg.cfg" "${simulate[@]}" 2>&1)
  status=$?
  if [[ $status -ne 124 ]] || ! grep -q "Running Random Simulation" <<< "$out"; then
    echo "FAIL    $label: TLC ended with status $status instead of running out of time:"; tail -40 <<< "$out"
    failed=1
  elif grep -qE "violated|^Error" <<< "$out"; then
    echo "FAIL    $label:"; grep -E -A30 "violated|^Error" <<< "$out" | head -60
    failed=1
  else
    echo "OK      $label: no violation in ${seconds}s ($(grep -oE '[0-9,]+ states checked' <<< "$out" | tail -1 || echo 'progress is printed every minute'))"
  fi
}

if runs quepaxa; then
  simulate_ok QuePaxa.tla QuePaxa QuePaxa "$here/QuePaxa.tla" "$here/QuePaxa.cfg"
  # The proof's inductive invariant (prove.sh) on reachable states: a change to QuePaxa.tla
  # that breaks it shows up here in minutes.
  simulate_ok "QuePaxaProof.tla (IndInv)" QuePaxaProof QuePaxaProof \
    "$here/QuePaxa.tla" "$here/QuePaxaProof.tla" "$here/QuePaxaProof.cfg"
fi

extract_distinct_states() {
  grep -oE '[0-9,]+ distinct states found' <<< "$1" | tail -1 | grep -oE '[0-9,]+' | tr -d ',' || true
}

# run_exhaustive_engine <engine> <label> <spec> <cfg> <files...>: runs exhaustive safety
# check under the specified engine and sets `last_distinct_states`.
run_exhaustive_engine() {
  local eng=$1 label=$2 spec=$3 cfg=$4
  local dir="$work/${cfg}-${eng}" out status raw count
  rm -rf "${dir:?}"
  mkdir "$dir"
  cp "${@:5}" "$dir/"
  out=$(TLA_ENGINE="$eng" tlc "$dir" "$membership_seconds" "$spec" -config "$cfg.cfg" 2>&1)
  status=$?
  if [[ $status -ne 0 ]] || ! grep -q "0 states left on queue" <<< "$out"; then
    echo "FAIL    $label ($eng): TLC ended with status $status:"
    grep -E -A30 "violated|^Error" <<< "$out" | head -60; tail -5 <<< "$out"
    failed=1
    last_distinct_states=""
    return 1
  fi
  raw=$(grep -oE '[0-9,]+ distinct states found' <<< "$out" | tail -1)
  count=$(extract_distinct_states "$out")
  echo "OK      $label ($eng): exhaustive, ${raw:-0 distinct states found}"
  last_distinct_states=$count
  return 0
}

exhaustive_safety_check() {
  local label=$1 spec=$2 cfg=$3
  local primary=${TLA_ENGINE:-auto}
  [[ $primary == auto ]] && primary=everystate
  last_distinct_states=""
  run_exhaustive_engine "$primary" "$label" "$spec" "$cfg" "${@:4}" || return 1
  local primary_count=$last_distinct_states
  if [[ $cross_check -eq 1 ]]; then
    local other=tlc
    [[ $primary == tlc ]] && other=everystate
    run_exhaustive_engine "$other" "$label" "$spec" "$cfg" "${@:4}" || return 1
    local other_count=$last_distinct_states
    if [[ -z $primary_count || -z $other_count || $primary_count != "$other_count" ]]; then
      echo "FAIL    $label: distinct-state mismatch ($primary=$primary_count vs $other=$other_count)"
      failed=1
      return 1
    fi
    echo "OK      $label: distinct states cross-checked ($primary=$primary_count == $other=$other_count)"
  fi
  return 0
}

if runs membership || runs membership-core; then
  exhaustive_safety_check "Membership.tla (Membership.cfg)" Membership Membership \
    "$here/Membership.tla" "$here/Membership.cfg"
fi
if runs membership || runs membership-quorum; then
  exhaustive_safety_check "Membership.tla (MembershipQuorum.cfg)" Membership MembershipQuorum \
    "$here/Membership.tla" "$here/MembershipQuorum.cfg"
fi
if runs membership || runs membership-order; then
  exhaustive_safety_check "Membership.tla (MembershipOrder.cfg)" Membership MembershipOrder \
    "$here/Membership.tla" "$here/MembershipOrder.cfg"
fi

if runs reads; then
  for cfg in ReadsFixed ReadsObserver; do
    exhaustive_safety_check "Reads.tla ($cfg.cfg)" Reads "$cfg" \
      "$here/Membership.tla" "$here/Reads.tla" "$here/$cfg.cfg"
  done
  for cfg in Reads ReadsTwoChanges; do
    simulate_ok "Reads.tla ($cfg.cfg)" Reads "$cfg" "$here/Membership.tla" "$here/Reads.tla" "$here/$cfg.cfg"
  done
fi

if runs cross-check; then
  cross_check=1
  for cfg in Membership MembershipQuorum MembershipOrder; do
    exhaustive_safety_check "Membership.tla ($cfg.cfg)" Membership "$cfg" \
      "$here/Membership.tla" "$here/$cfg.cfg"
  done
  for cfg in ReadsFixed ReadsObserver; do
    exhaustive_safety_check "Reads.tla ($cfg.cfg)" Reads "$cfg" \
      "$here/Membership.tla" "$here/Reads.tla" "$here/$cfg.cfg"
  done
fi

# exhaustive <spec>: <spec>.cfg checked exhaustively, liveness included.
exhaustive() {
  local spec=$1 out status
  mkdir "$work/$spec"
  cp "$here/$spec.tla" "$here/$spec.cfg" "$work/$spec/"
  out=$(tlc "$work/$spec" "$membership_seconds" "$spec" -config "$spec.cfg" 2>&1)
  status=$?
  if [[ $status -ne 0 ]] || ! grep -q "0 states left on queue" <<< "$out"; then
    echo "FAIL    $spec.tla ($spec.cfg): TLC ended with status $status:"
    grep -E -A30 "violated|^Error" <<< "$out" | head -60; tail -5 <<< "$out"
    failed=1
  else
    echo "OK      $spec.tla ($spec.cfg): exhaustive, liveness included, $(grep -oE '[0-9,]+ distinct states found' <<< "$out" | tail -1)"
  fi
}
runs entries && exhaustive Entries
runs content && exhaustive Content

# spec, its configuration, name, invariant it must violate, seconds to find it ("-" for
# TLA_BUG_SECONDS), then a sed expression planting the bug. Configurations too large to
# exhaust are simulated.
covering='    LET st == Latest\(r\) IN \{MembersAt\(t, PrefixKnown\(r\)\) : t \\in k\.\.N-1\} \\cup \{st\.cur, st\.nxt\}'
bugs=(
  QuePaxa QuePaxa "decide-on-any-aggregate" Agreement - 's/IF best = s\.p$/IF best # Nil/'
  QuePaxa QuePaxa "skip-phase3-adoption" Agreement - 's/next\(IF best = Nil THEN s\.p ELSE best\)/next(s.p)/'
  Membership Membership "window-one-slot-too-wide" ViewAgree - 's/    \/\\ s < Prefix\(log\[r\]\) \+ LAG$/    \/\\ s < Prefix(log[r]) + LAG + 1/'
  Membership Membership "change-takes-effect-early" ViewAgree - 's/from \|-> t \+ LAG, gen/from |-> t + LAG - 1, gen/'
  Membership Membership "stale-change-installs" FreshInstalls - 's/ \/\\ val\[t\]\.b = st\.gen$//'
  Membership MembershipOrder "rotation-keeps-the-generation" FreshInstalls - 's/gen \|-> IF rot THEN st\.gen \+ 1 ELSE st\.gen,/gen |-> st.gen,/'
  Membership MembershipOrder "reorder-keeps-the-generation" FreshInstalls - 's/gen \|-> st\.gen \+ 1, quiet/gen |-> IF val[t].m = c THEN st.gen ELSE st.gen + 1, quiet/'
  Membership Membership "retire-on-own-progress" RecoverableFast - 's/       \/\\ 2 \* Cardinality\(caught\) > Cardinality\(st\.nxt\)/       \/\\ Prefix(log[r]) >= st.from/'
  Membership MembershipQuorum "retire-on-one-durable-copy" RecoverableFast - 's/       \/\\ 2 \* Cardinality\(caught\) > Cardinality\(st\.nxt\)/       \/\\ Cardinality(caught) > 0/'
  Membership Membership "retire-on-progress-in-memory" RecoverableFast - 's/caught == \{m \\in st\.nxt : Prefix\(dlog\[m\]\) >= st\.from\}/caught == {m \\in st.nxt : Prefix(log[m]) >= st.from}/'
  Reads ReadsFixed "read-mark-from-decided-slots-only" ReadSafe - 's/LET held == (vreg\[r\] \\cup )?reg\[r\] \\cup \{t/LET held == {t/'
  Reads ReadsFixed "read-mark-from-registers-only" ReadSafe - 's/LET held == ((vreg\[r\] \\cup )?reg\[r\]) \\cup \{t \\in d?log\[r\] : t >= floor\[r\]\}/LET held == \1/'
  Reads ReadsFixed "read-mark-without-floor" ReadSafe - 's/    IN Max\(\{floor\[r\]\} \\cup \{t \+ 1 : t \\in held\}\)$/    IN Max({0} \\cup {t + 1 : t \\in held})/'
  Reads ReadsFixed "read-on-a-minority" ReadSafe - 's/2 \* Cardinality\(A \\cap E\) > Cardinality\(E\)/Cardinality(A \\cap E) > 0/'
  Reads ReadsFixed "read-before-applying-k" ReadSafe - 's/       \/\\ Prefix\(log\[r\]\) >= K$/       \/\\ TRUE/'
  Reads ReadsFixed "read-counts-earlier-answers" ReadSafe - 's/before \|-> \{t \\in Slots : decided\[t\] # None\}, who \|-> \{\}, k \|-> 1,/before |-> {t \\in Slots : decided[t] # None}, who |-> rd[i].who, k |-> rd[i].k,/; s/^    \/\\ rd\[i\]\.st = "open"$/    \/\\ rd[i].st \\in {"idle", "open"}/'
  Reads ReadsTwoChanges "read-asks-the-newest-epoch-only" ReadSafe - "s/$covering/    LET st == Latest(r) IN {st.nxt}/"
  Entries Entries "lost-slot-drops-others-outside-a-handed-batch" HeldDownstream - 's/ELSE IF b\.handed THEN \{\} ELSE Keep\(b\)$/ELSE {}/'
  Entries Entries "hand-on-unstarted-forgets" HeldDownstream - 's/!\[old\] = @ \\cup UNION \{Keep\(b\) : b \\in unstarted\}\]/![old] = @]/'
  Entries Entries "suspect-forgets" NoSilentLoss - 's/EXCEPT !\[Origin\] = @ \\cup fwd\]/EXCEPT ![Origin] = @]/'
  Entries Entries "route-without-the-forwarded-record" NoSilentLoss - "s/fwd' = IF r = Origin THEN fwd \\\\cup pending\\[r\\] ELSE fwd/fwd' = fwd/"
  Content Content "record-without-the-content" DecidedContentDurable - 's/^    \/\\ v \\subseteq data\[r\]$/    \/\\ TRUE/'
  Content Content "evict-content-a-register-holds" DecidedContentDurable - 's/^    \\\/ \\E t \\in Slots : b \\in reg\[r\]\[t\]$/    \\\/ FALSE/'
)
runs bugs && for ((i = 0; i < ${#bugs[@]}; i += 6)); do
  spec=${bugs[i]} cfg=${bugs[i + 1]} name=${bugs[i + 2]} invariant=${bugs[i + 3]} limit=${bugs[i + 4]}
  [[ $limit == - ]] && limit=$bug_seconds
  mode=(-config "$cfg.cfg")
  [[ $spec == QuePaxa || $cfg == Reads || $cfg == ReadsTwoChanges ]] && mode+=("${simulate[@]}")
  mkdir "$work/$name"
  sed -E "${bugs[i + 5]}" "$here/$spec.tla" > "$work/$name/$spec.tla"
  # Every seeded bug checks a safety INVARIANT, so strip PROPERTIES to run via everystate.
  grep -vE '^[[:space:]]*PROPERTIES([[:space:]]|$)' "$here/$cfg.cfg" > "$work/$name/$cfg.cfg"
  [[ $spec == Reads ]] && cp "$here/Membership.tla" "$work/$name/"
  if cmp -s "$here/$spec.tla" "$work/$name/$spec.tla"; then
    echo "STALE   $name: the sed expression no longer matches $spec.tla"
    failed=1
  elif tlc "$work/$name" "$limit" "$spec" "${mode[@]}" > "$work/$name.log" 2>&1; [[ $? -eq 12 ]] && grep -q "Invariant $invariant is violated" "$work/$name.log"; then
    echo "CAUGHT  $name"
  else
    echo "MISSED  $name: no $invariant violation within ${limit}s"; tail -5 "$work/$name.log"
    failed=1
  fi
done
if runs traces; then "$here/traces.sh" || failed=1; fi
exit $failed
