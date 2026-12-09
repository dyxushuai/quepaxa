#!/usr/bin/env bash
# Compares a five-replica kv-tokio cluster (QuePaxa) with a five-member etcd cluster across
# five emulated regions on this host: every replica-to-replica link is delayed by the round
# trip between their regions (tc netem, per destination), each region's clients write to
# their local replica, and faults hit the leader's region. See README.md.
#
# Usage: wan.sh [--smoke] [scenario...]
#   scenarios: calm crash partition slow jitter (default: all), and the leader-policy
#     scenarios (QuePaxa only, never by default): convergence (leader starts far away),
#     heterogeneous (no WAN delay, the first leader's container on a CPU quota), shift
#     (writes move from the regions near us-east to those near ap-ne for good), burst (far
#     regions write five times as much for 10 s), speedup (heterogeneous with the quota
#     lifted at 150 s: does the lead come back to the member that got faster), ladder (no WAN
#     delay, every replica on its own CPU quota from LADDER_CPUS, the slowest leading first:
#     paper Fig. 10); load (QuePaxa only, never by default: no fault, the leader in the
#     best-placed region, one run per rate in LOAD_RATES: paper Fig. 6c-d); adversary (QuePaxa
#     only, never by default: like load, with a changing minority delayed up to ADVERSARY_MAX_MS
#     every ADVERSARY_EPOCH_S seconds: paper Fig. 8); hedge-crash (QuePaxa only, never by
#     default: best-placed leader crashed at HEDGE_FAULT_S across hedging delays in
#     HEDGE_DELAYS: paper Fig. 9); and observer (QuePaxa only, never by default: 3 voting
#     regions {us-west, eu-west, ap-ne} plus non-voting observer regions {us-east, sa-east},
#     comparing linearizable read latency at a local observer against reading over the WAN
#     from the nearest voting member: #157)
#   --smoke    short single runs, to check the harness works
# Environment: RATE (total writes/s, default 1000), REPEATS (runs per case, default 3),
#   REPLICA_CPUS ("0-1 2-3 4-5 6-7 8-9"), GEN_CPUS (10-15), SLOW_MS (one-way delay added to
#   the leader's links, default 100), JITTER_MS (default 50) and LOSS (percent, default 1)
#   for the jitter scenario; POLICY (kv-tokio flags of the leader policy under test,
#   default "--placement on --placement-periods 30000,120000") for the policy scenarios,
#   and for the others too with POLICY_EVERYWHERE=1; SLOW_CPUS (the heterogeneous and
#   speedup scenarios' quota, default 0.5); SLOW_REGION (the region whose container gets that
#   quota, default the first leader's); SYSTEMS (default "quepaxa etcd etcd-tuned"; also
#   supports "openraft" and "openraft-tuned"); INTERLEAVE=1 (interleave systems within each
#   scenario/repeat instead of running all repeats of one system first); PROBE_CPUS
#   (the disk probe's cpuset, default the generators'); DATA_TMPFS=1 (each replica's data
#   on its own tmpfs: no disk in the comparison, and no durability either); QUEPAXA_FLAGS
#   (extra kv-tokio flags for every QuePaxa replica, e.g. "--max-in-flight-slots 10");
#   INLINE_BATCH_BYTES (if set, passes --inline-batch-bytes BYTES to every QuePaxa replica);
#   SIZE (command size in bytes passed to kv-bench --size, default 17);
#   LOAD_RATES (total writes/s per load/adversary run, default "1000 10000 50000 100000") and
#   LOAD_SECS (default 60); ADVERSARY_EPOCH_S (default 5), ADVERSARY_MAX_MS (default 500),
#   ADVERSARY_VICTIMS (default (n-1)/2); HEDGE_DELAYS (ms or "adaptive", default
#   "50 100 150 200 300 400 500"), HEDGE_SECS (default 40), HEDGE_FAULT_S (default 15);
#   OBSERVER_WRITE_RATE (background total writes/s on the 3 voting regions, default 6),
#   OBSERVER_READ_RATE (linearizable reads/s per observer region, default 200),
#   OBSERVER_FOLLOW_MS (observer --follow-ms, default 50);
#   LADDER_CPUS (one CPU quota per region in order, default
#   "2 1 1.5 0.5 0.75"; a quota of 2 is none on the two-CPU cpusets) and CPU_PERIOD_US (the
#   quota's period, default 10000), LADDER_FIRST (the region leading first, default the
#   slowest); POLICY_SECS and SETTLED_FROM (the policy scenarios' run
#   length and the start of their reported window); SAMPLE_S (how often the policy scenarios
#   sample the leader, default 5); CONNS (gRPC connections per generator, default 4).
# Needs Docker and jq. Results go to RESULTS_DIR, by default target/bench-etcd/wan-<time>/.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../../.." && pwd)

smoke=0
scenarios=()
for a in "$@"; do
  case $a in
    --smoke) smoke=1 ;;
    calm | crash | partition | slow | jitter | convergence | heterogeneous | shift | burst | speedup | ladder | load | adversary | hedge-crash | observer)
      scenarios+=("$a") ;;
    *) echo "unknown argument $a" >&2; exit 2 ;;
  esac
done
[ ${#scenarios[@]} -gt 0 ] || scenarios=(calm crash partition slow jitter)

if [ $smoke = 1 ]; then
  secs=8 fault=3 heal=6 repeats=1
else
  secs=40 fault=10 heal=25 repeats=${REPEATS:-3}
fi
rate=${RATE:-1000} base_rate=${RATE:-1000}
cpus_available=$(nproc)
default_replica_cpus=""
default_gen_cpus=""
if [ "$cpus_available" -ge 16 ]; then
  default_replica_cpus="0-1 2-3 4-5 6-7 8-9"
  default_gen_cpus="10-15"
fi
read -r -a replica_cpus <<< "${REPLICA_CPUS:-$default_replica_cpus}"
gen_cpus=${GEN_CPUS:-$default_gen_cpus}
slow_ms=${SLOW_MS:-100}
policy=${POLICY:---placement on --placement-periods 30000,120000}
slow_cpus=${SLOW_CPUS:-0.5}
slow_region=${SLOW_REGION:-}
probe_cpus=${PROBE_CPUS:-$gen_cpus}
data_tmpfs=${DATA_TMPFS:-0}
# The policy scenarios: run length, when the load changes, and the last stretch whose
# latency is reported (after the policy has settled), in seconds.
policy_case() { case $1 in convergence | heterogeneous | shift | burst | speedup | ladder) return 0 ;; esac; return 1; }
# The scenarios with no WAN delay and members on a CPU quota.
quota_case() { case $1 in heterogeneous | speedup | ladder) return 0 ;; esac; return 1; }
if [ $smoke = 1 ]; then
  policy_secs=30 change_at=15 change_for=5 settled_from=20 load_secs=${LOAD_SECS:-8}
  hedge_secs=${HEDGE_SECS:-15} hedge_fault=${HEDGE_FAULT_S:-5}
else
  policy_secs=${POLICY_SECS:-300} change_at=150 change_for=10 settled_from=${SETTLED_FROM:-240}
  load_secs=${LOAD_SECS:-60}
  hedge_secs=${HEDGE_SECS:-40} hedge_fault=${HEDGE_FAULT_S:-15}
fi
read -r -a quepaxa_flags <<< "${QUEPAXA_FLAGS:-}"
if [ -n "${INLINE_BATCH_BYTES:-}" ]; then
  quepaxa_flags+=(--inline-batch-bytes "$INLINE_BATCH_BYTES")
fi
read -r -a openraft_flags <<< "${OPENRAFT_FLAGS:-}"
snapshot_every=${SNAPSHOT_EVERY:-}
size=${SIZE:-17}
read -r -a load_rates <<< "${LOAD_RATES:-1000 10000 50000 100000}"
read -r -a hedge_delays <<< "${HEDGE_DELAYS:-50 100 150 200 300 400 500}"
observer_write_rate=${OBSERVER_WRITE_RATE:-6}
observer_read_rate=${OBSERVER_READ_RATE:-200}
observer_follow_ms=${OBSERVER_FOLLOW_MS:-50}
adversary_epoch_s=${ADVERSARY_EPOCH_S:-5}
adversary_max_ms=${ADVERSARY_MAX_MS:-500}
read -r -a ladder_cpus <<< "${LADDER_CPUS:-2 1 1.5 0.5 0.75}"
cpu_period_us=${CPU_PERIOD_US:-10000}
sample_s=${SAMPLE_S:-5}
conns=${CONNS:-4}
jitter_ms=${JITTER_MS:-50}
loss=${LOSS:-1}
interleave=${INTERLEAVE:-0}
openraft_hb=${OPENRAFT_HEARTBEAT_MS:-400}
openraft_emin=${OPENRAFT_ELECTION_MIN_MS:-1000}
openraft_emax=${OPENRAFT_ELECTION_MAX_MS:-1500}
openraft_tuned_hb=${OPENRAFT_TUNED_HEARTBEAT_MS:-1000}
openraft_tuned_emin=${OPENRAFT_TUNED_ELECTION_MIN_MS:-2000}
openraft_tuned_emax=${OPENRAFT_TUNED_ELECTION_MAX_MS:-3000}

# Round trips in ms between rough public-cloud regions, the same matrix as
# crates/quepaxa-sim/examples/wan_leaders.rs.
regions=(us-east us-west eu-west ap-ne sa-east)
rtt=(
  "0 70 80 180 120"
  "70 0 140 110 170"
  "80 140 0 230 190"
  "180 110 230 0 300"
  "120 170 190 300 0"
)
n=${#regions[@]}
adversary_victims=${ADVERSARY_VICTIMS:-$(((n - 1) / 2))}
[ ${#ladder_cpus[@]} = "$n" ] || { echo "LADDER_CPUS: one quota per region ($n)" >&2; exit 2; }
# The ladder's slowest member (the smallest quota) leads first, or LADDER_FIRST's.
slowest=$(for i in $(seq 0 $((n - 1))); do echo "${ladder_cpus[$i]} $i"; done | sort -g -k1,1 | head -1 | cut -d' ' -f2)
if [ -n "${LADDER_FIRST:-}" ]; then
  for i in $(seq 0 $((n - 1))); do [ "${regions[$i]}" = "$LADDER_FIRST" ] && slowest=$i; done
  [ "${regions[$slowest]}" = "$LADDER_FIRST" ] || { echo "unknown LADDER_FIRST $LADDER_FIRST" >&2; exit 2; }
fi
if [ -n "$slow_region" ]; then
  grep -qx -- "$slow_region" <<< "$(printf '%s\n' "${regions[@]}")" ||
    { echo "unknown SLOW_REGION $slow_region" >&2; exit 2; }
fi
rtt_of() { local row; read -r -a row <<< "${rtt[$1]}"; echo "${row[$2]}"; }
# A majority is three of five: a leader waits for its second-nearest peer, the third
# smallest entry of its row (counting itself).
rank_of() { tr ' ' '\n' <<< "${rtt[$1]}" | sort -n | sed -n 3p; }
by_rank=$(for i in $(seq 0 $((n - 1))); do echo "$(rank_of "$i") $i"; done | sort -n -k1,1 -k2,2 | cut -d' ' -f2)
best=$(head -1 <<< "$by_rank")
far=$(tail -1 <<< "$by_rank")
max_rtt=$(tr ' ' '\n' <<< "${rtt[*]}" | sort -n | tail -1)
# Leaders in order: the pinned region first, then the rest by rank.
leader_order() { { echo "$1"; grep -vx "$1" <<< "$by_rank"; } | paste -sd,; }

net=qpx-wan
prefix=172.31.251
replica_ip() { echo "$prefix.$((10 + $1))"; }
gen_ip() { echo "$prefix.$((20 + $1))"; }
results=${RESULTS_DIR:-$root/target/bench-etcd/wan-$(date +%Y%m%d-%H%M%S)}
data=$root/target/bench-etcd/data
mkdir -p "$results" "$data"
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$here/lib.sh"

replicas=() gens=()
for i in $(seq 0 $((n - 1))); do replicas+=("qpx-r$i") gens+=("qpx-g$i"); done
cleanup() {
  docker rm -f "${replicas[@]}" "${gens[@]}" qpx-burst qpx-disk >/dev/null 2>&1 || true
  wipe_data 2>/dev/null || true
}
trap 'cleanup; docker network rm "$net" >/dev/null 2>&1 || true' EXIT

read -r -a systems <<< "${SYSTEMS:-quepaxa etcd etcd-tuned}"
need_openraft=0
for s in "${systems[@]}"; do [[ $s == openraft* ]] && need_openraft=1; done

build_images
[ "$need_openraft" = 1 ] && build_openraft_image
docker network inspect "$net" >/dev/null 2>&1 || docker network create --subnet "$prefix.0/24" "$net" >/dev/null
{
  describe_host
  echo "regions: ${regions[*]}; far: ${regions[$far]}, best: ${regions[$best]}"
  for i in $(seq 0 $((n - 1))); do echo "rtt ${regions[$i]}: ${rtt[$i]}"; done
  echo "rate: $rate/s in total, size ${size}B, run ${secs}s, fault at ${fault}s, heal at ${heal}s, repeats $repeats, smoke=$smoke, interleave=$interleave"
  echo "slow: +${slow_ms}ms; jitter: ${jitter_ms}ms, ${loss}% loss"
  echo "policy: $policy (everywhere: ${POLICY_EVERYWHERE:-0}); policy runs ${policy_secs}s, change at ${change_at}s for ${change_for}s, settled from ${settled_from}s; heterogeneous and speedup quota $slow_cpus CPUs on ${slow_region:-the first leader} (speedup: until the change)"
  echo "cpus: replicas ${replica_cpus[*]:-unpinned}, generators ${gen_cpus:-unpinned}, disk probe ${probe_cpus:-unpinned}"
  echo "quepaxa extra flags: ${quepaxa_flags[*]:-none}; openraft extra flags: ${openraft_flags[*]:-none}; snapshot_every: ${snapshot_every:-default}; load rates ${load_rates[*]} for ${load_secs}s each"
  echo "adversary: $adversary_victims of $n replicas delayed 1-${adversary_max_ms}ms every ${adversary_epoch_s}s for ${load_secs}s"
  echo "hedge-crash: delays ${hedge_delays[*]} ms, run ${hedge_secs}s, crash at ${hedge_fault}s, rate ${base_rate}/s"
  echo "observer: voters us-west,eu-west,ap-ne; observers us-east,sa-east; follow ${observer_follow_ms}ms, writes ${observer_write_rate}/s, reads ${observer_read_rate}/s per observer region"
  echo "ladder quotas: ${ladder_cpus[*]} CPUs (period ${cpu_period_us}us), first leader ${regions[$slowest]}; leader sampled every ${sample_s}s"
  # summarize-wan.sh reads this line.
  if [ "$data_tmpfs" = 1 ]; then echo "data: tmpfs"; else echo "data: host disk"; fi
  echo "timers: quepaxa retransmit 400ms, hedge_max 3000ms (ladder: the library defaults; hedge-crash: fixed hedge_min=hedge_max per delay); etcd 100/1000ms; etcd-tuned $max_rtt/$((10 * max_rtt))ms; openraft ${openraft_hb}/${openraft_emin}-${openraft_emax}ms; openraft-tuned ${openraft_tuned_hb}/${openraft_tuned_emin}-${openraft_tuned_emax}ms"
} > "$results/env.txt"
cat "$results/env.txt"

# data_mount <replica>: the docker flags that give it its data directory.
data_mount() {
  if [ "$data_tmpfs" = 1 ]; then echo "--tmpfs /data"; else echo "-v $data/r$1:/data"; fi
}

# slow_of <pinned>: the replica the quota scenarios slow down: SLOW_REGION's, or the pinned
# one.
slow_of() {
  local i
  for i in $(seq 0 $((n - 1))); do [ "${regions[$i]}" = "$slow_region" ] && { echo "$i"; return; }; done
  echo "$1"
}

# start_quepaxa <pinned> <scenario> [hedge_delay_ms] [extra_flags...]: the pinned region leads first;
# the policy flags apply to the policy scenarios (and to all with POLICY_EVERYWHERE=1); the
# quota scenarios put the first leader's container (or SLOW_REGION's) on a CPU quota;
# hedge-crash pins hedge_min = hedge_max to the swept delay (unless "adaptive"); observer
# runs 3 voting regions {1, 2, 3} with non-voting observers in {0, 4}.
start_quepaxa() {
  local pinned=$1 scenario=$2 delay=${3:-}
  shift 3 2>/dev/null || shift $#
  local members="" peers="" i flags=() node_extra=() quota mount slow timers=(--retransmit-ms 400 --hedge-max-ms 3000) snap=() extra=("$@") order
  [ -n "$snapshot_every" ] && snap=(--snapshot-every "$snapshot_every")
  # The ladder is a LAN: the library's default timers.
  [ "$scenario" = ladder ] && timers=()
  if [ "$scenario" = hedge-crash ] && [ -n "$delay" ] && [ "$delay" != adaptive ]; then
    timers=(--retransmit-ms 400 --hedge-min-ms "$delay" --hedge-max-ms "$delay")
  fi
  slow=$(slow_of "$pinned")
  if [ "$scenario" = observer ]; then
    for i in 1 2 3; do members+="${members:+,}$i=$(replica_ip "$i"):7000"; done
    for i in 0 4; do peers+="${peers:+,}$i=$(replica_ip "$i"):7000"; done
    order="1,2,3"
  else
    for i in $(seq 0 $((n - 1))); do members+="${members:+,}$i=$(replica_ip "$i"):7000"; done
    order="$(leader_order "$pinned")"
  fi
  if policy_case "$scenario" || [ "${POLICY_EVERYWHERE:-0}" = 1 ]; then read -r -a flags <<< "$policy"; fi
  for i in $(seq 0 $((n - 1))); do
    quota=() node_extra=()
    if [ "$scenario" = ladder ]; then
      quota=(--cpu-period "$cpu_period_us" --cpu-quota "$(awk -v c="${ladder_cpus[$i]}" -v p="$cpu_period_us" 'BEGIN { printf "%d", c * p }')")
    elif quota_case "$scenario" && [ "$i" = "$slow" ]; then
      quota=(--cpus "$slow_cpus")
    fi
    if [ "$scenario" = observer ]; then
      node_extra+=(--peers "$peers")
      if [ "$i" = 0 ] || [ "$i" = 4 ]; then
        node_extra+=(--follow-ms "$observer_follow_ms")
      fi
    fi
    local cpu_arg=()
    [ -n "${replica_cpus[$i]:-}" ] && cpu_arg=(--cpuset-cpus "${replica_cpus[$i]}")
    read -r -a mount <<< "$(data_mount "$i")"
    docker run -d --name "qpx-r$i" --network "$net" --ip "$(replica_ip "$i")" "${cpu_arg[@]}" \
      "${quota[@]}" "${mount[@]}" "$image" \
      kv-tokio --id "$i" --members "$members" "${node_extra[@]}" --client 0.0.0.0:7100 --etcd 0.0.0.0:2379 --data /data \
      --bootstrap --leader-order "$order" "${timers[@]}" "${snap[@]}" "${flags[@]}" \
      "${extra[@]}" "${quepaxa_flags[@]}" >/dev/null
  done
}

# start_etcd <heartbeat ms> <election ms>
start_etcd() {
  local cluster="" i mount cpu_arg=()
  for i in $(seq 0 $((n - 1))); do cluster+="${cluster:+,}r$i=http://$(replica_ip "$i"):2380"; done
  for i in $(seq 0 $((n - 1))); do
    cpu_arg=()
    [ -n "${replica_cpus[$i]:-}" ] && cpu_arg=(--cpuset-cpus "${replica_cpus[$i]}")
    read -r -a mount <<< "$(data_mount "$i")"
    docker run -d --name "qpx-r$i" --network "$net" --ip "$(replica_ip "$i")" "${cpu_arg[@]}" \
      "${mount[@]}" "$etcd_image" \
      etcd --name "r$i" --data-dir /data \
      --listen-peer-urls http://0.0.0.0:2380 --initial-advertise-peer-urls "http://$(replica_ip "$i"):2380" \
      --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls "http://$(replica_ip "$i"):2379" \
      --initial-cluster "$cluster" --initial-cluster-state new \
      --heartbeat-interval "$1" --election-timeout "$2" >/dev/null
  done
}

# start_openraft <heartbeat ms> <election min ms> <election max ms>
start_openraft() {
  local members="" i mount snap=() cpu_arg=()
  [ -n "$snapshot_every" ] && snap=(--snapshot-every "$snapshot_every")
  for i in $(seq 0 $((n - 1))); do members+="${members:+,}$i=$(replica_ip "$i"):7000"; done
  for i in $(seq 0 $((n - 1))); do
    cpu_arg=()
    [ -n "${replica_cpus[$i]:-}" ] && cpu_arg=(--cpuset-cpus "${replica_cpus[$i]}")
    read -r -a mount <<< "$(data_mount "$i")"
    docker run -d --name "qpx-r$i" --network "$net" --ip "$(replica_ip "$i")" "${cpu_arg[@]}" \
      "${mount[@]}" "$openraft_image" \
      openraft-kv --id "$i" --members "$members" --peer 0.0.0.0:7000 --etcd 0.0.0.0:2379 --data /data \
      --heartbeat-ms "$1" --election-min-ms "$2" --election-max-ms "$3" \
      "${snap[@]}" "${openraft_flags[@]}" >/dev/null
  done
}

running() { [ "$(docker inspect -f '{{.State.Running}}' "qpx-r$1" 2>/dev/null)" = true ]; }

# Openraft's leader node ID, as any running member with a known leader reports it.
openraft_leader() {
  local i lid
  for i in $(seq 0 $((n - 1))); do
    running "$i" || continue
    lid=$(docker exec "qpx-r$i" openraft-kv ctl --endpoint "$(replica_ip "$i"):7000" leader 2>/dev/null || true)
    [[ $lid =~ ^[0-9]+$ ]] && { echo "$lid"; return; }
  done
}

# The client endpoints of the replicas still running.
endpoints() {
  local i out=""
  for i in $(seq 0 $((n - 1))); do running "$i" && out+="${out:+,}$(replica_ip "$i"):2379"; done
  echo "$out"
}

# etcd's leader endpoint, as its running members report it.
etcd_leader() {
  local i
  for i in $(seq 0 $((n - 1))); do running "$i" && break; done
  docker exec "qpx-r$i" etcdctl --endpoints="$(endpoints)" endpoint status -w json 2>/dev/null |
    jq -r '.[] | select(.Status.header.member_id == .Status.leader) | .Endpoint' | head -1
}

# netem_cmd <add|change> <replica> <peer> [extra ms] [netem args]: the replica's link to that
# peer, delayed by half their round trip plus the extra. Every link has a rate, far above
# the load: with one, netem never sends a packet before the one queued ahead of it, so
# jitter does not reorder (and holds a packet behind a slower one ahead instead). Faults
# change a link in place; replacing its qdisc would drop the packets queued in it.
netem_cmd() {
  local c=$((10 + $3)) ms=$(($(rtt_of "$2" "$3") / 2 + ${4:-0}))
  echo "tc qdisc $1 dev eth0 parent 1:$c handle $c: netem delay ${ms}ms ${5:-} rate 10gbit limit 100000"
}

# Every replica's egress: one HTB class per peer with half the round trip, everything else
# (the local generator) through an undelayed default class.
shape_links() {
  local i j cmd
  for i in $(seq 0 $((n - 1))); do
    cmd="tc qdisc add dev eth0 root handle 1: htb default 99 && tc class add dev eth0 parent 1: classid 1:99 htb rate 10gbit quantum 60000"
    for j in $(seq 0 $((n - 1))); do
      [ "$i" = "$j" ] && continue
      cmd+=" && tc class add dev eth0 parent 1: classid 1:$((10 + j)) htb rate 10gbit quantum 60000"
      cmd+=" && $(netem_cmd add "$i" "$j")"
      cmd+=" && tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip dst $(replica_ip "$j")/32 flowid 1:$((10 + j))"
    done
    sidecar "qpx-r$i" "$cmd"
  done
}

# rtt_ms <pinger container or "gen:<i>"> <ip>: mean round trip over a few pings.
rtt_ms() {
  local out
  if [[ $1 == gen:* ]]; then
    out=$(docker run --rm --network "$net" --ip "$(gen_ip "${1#gen:}")" "$image" ping -c 5 -i 0.2 -q "$2")
  else
    out=$(sidecar "$1" "ping -c 5 -i 0.2 -q $2")
  fi
  sed -n 's|.*= [0-9.]*/\([0-9.]*\)/.*|\1|p' <<< "$out"
}

# Aborts unless every link from <replicas...> matches the matrix (10% or 5 ms).
check_links() {
  local i j want got
  for i in "$@"; do
    for j in $(seq 0 $((n - 1))); do
      [ "$i" = "$j" ] && continue
      want=$(rtt_of "$i" "$j")
      got=$(rtt_ms "qpx-r$i" "$(replica_ip "$j")")
      awk -v w="$want" -v g="$got" 'BEGIN { t = w / 10; if (t < 5) t = 5; d = g - w; if (d < 0) d = -d; exit !(g != "" && d <= t) }' ||
        { echo "link ${regions[$i]} -> ${regions[$j]}: ${got:-no reply} ms, want $want ms" >&2; exit 1; }
    done
  done
}

check_generators() {
  local i got
  for i in $(seq 0 $((n - 1))); do
    got=$(rtt_ms "gen:$i" "$(replica_ip "$i")")
    awk -v g="$got" 'BEGIN { exit !(g != "" && g < 1) }' ||
      { echo "generator ${regions[$i]} -> its replica: ${got:-no reply} ms, want under 1 ms" >&2; exit 1; }
  done
}

# The leader order in force a QuePaxa replica reports in its STATS line: ids, leader first.
leaders_of() {
  docker run --rm --network "$net" "$image" bash -c \
    "exec 3<>/dev/tcp/$(replica_ip "$1")/7100 && echo STATS >&3 && head -1 <&3" 2>/dev/null |
    grep -o 'LEADERS [0-9,]*' | cut -d' ' -f2
}

# The epoch in force any QuePaxa replica reports in its STATS line.
epoch_now() {
  local i e
  for i in $(seq 0 $((n - 1))); do
    e=$(docker run --rm --network "$net" "$image" bash -c \
      "exec 3<>/dev/tcp/$(replica_ip "$i")/7100 && echo STATS >&3 && head -1 <&3" 2>/dev/null |
      grep -o 'epoch: [0-9]*' | cut -d' ' -f2)
    [ -n "$e" ] && { echo "$e"; return; }
  done
  echo -
}

# The region leading now: the first replica of the order in force any QuePaxa replica
# reports, or what Openraft or etcd reports.
leader_now() {
  local i
  if [[ $1 == quepaxa* ]]; then
    local order
    for i in $(seq 0 $((n - 1))); do
      order=$(leaders_of "$i")
      [ -n "$order" ] && { echo "${regions[${order%%,*}]}"; return; }
    done
    echo none
  elif [[ $1 == openraft* ]]; then
    local lid
    lid=$(openraft_leader)
    [ -n "$lid" ] && { echo "${regions[$lid]}"; return; }
    echo none
  else
    local ip
    ip=$(etcd_leader | sed 's|http://||; s|:2379||')
    for i in $(seq 0 $((n - 1))); do [ "$(replica_ip "$i")" = "$ip" ] && { echo "${regions[$i]}"; return; }; done
    echo none
  fi
}

# Waits for the cluster to take writes, then puts the leader in region <pinned>.
ready() {
  local system=$1 pinned=$2 deadline=$((SECONDS + 120)) hex cur
  if [[ $system == openraft* ]]; then
    until docker exec "qpx-r$pinned" openraft-kv ctl --endpoint "$(replica_ip "$pinned"):7000" init >/dev/null 2>&1; do
      [ $SECONDS -lt $deadline ] || { echo "openraft init failed" >&2; exit 1; }
      sleep 1
    done
  fi
  until docker run --rm --network "$net" "$image" benchmark --endpoints="$(endpoints)" \
    put --total 10 >/dev/null 2>&1; do
    [ $SECONDS -lt $deadline ] || { echo "cluster did not come up" >&2; exit 1; }
    sleep 1
  done
  if [[ $system == openraft* ]]; then
    for _ in $(seq 10); do
      [ "$(leader_now "$system")" = "${regions[$pinned]}" ] && break
      cur=$(openraft_leader)
      [ -n "$cur" ] && docker exec "qpx-r$cur" openraft-kv ctl --endpoint "$(replica_ip "$cur"):7000" transfer "$pinned" >/dev/null 2>&1 || true
      sleep 2
    done
  elif [[ $system != quepaxa* ]]; then
    for _ in $(seq 10); do
      [ "$(leader_now "$system")" = "${regions[$pinned]}" ] && break
      hex=$(docker exec qpx-r0 etcdctl --endpoints="$(replica_ip "$pinned"):2379" endpoint status -w simple |
        cut -d, -f2 | xargs)
      docker exec qpx-r0 etcdctl --endpoints="$(etcd_leader)" move-leader "$hex" >/dev/null 2>&1 || true
      sleep 2
    done
  fi
  local now
  now=$(leader_now "$system")
  [ "$now" = "${regions[$pinned]}" ] || { echo "$system leads from $now, not ${regions[$pinned]}" >&2; exit 1; }
  echo "  leader: $now"
}

peers_of() {
  local j
  for j in $(seq 0 $((n - 1))); do [ "$j" = "$1" ] || echo "$j"; done
}

# Sum of the TCP reordering events seen by every replica.
reorders() {
  local i total=0 c
  for i in $(seq 0 $((n - 1))); do
    c=$(sidecar "qpx-r$i" "nstat -asz TcpExtTCPSACKReorder TcpExtTCPTSReorder TcpExtTCPRenoReorder" |
      awk '/Reorder/ { s += $2 } END { print s + 0 }')
    total=$((total + c))
  done
  echo "$total"
}

inject() {
  local l=$2 j cmd=""
  case $1 in
    crash) docker kill -s KILL "qpx-r$l" >/dev/null ;;
    partition)
      for j in $(peers_of "$l"); do
        cmd+="iptables -A INPUT -s $(replica_ip "$j") -j DROP; iptables -A OUTPUT -d $(replica_ip "$j") -j DROP; "
      done
      sidecar "qpx-r$l" "$cmd" ;;
    slow)
      for j in $(peers_of "$l"); do
        cmd+="$(netem_cmd change "$l" "$j" "$slow_ms"); "
      done
      sidecar "qpx-r$l" "$cmd" ;;
    jitter)
      for j in $(peers_of "$l"); do
        cmd+="$(netem_cmd change "$l" "$j" 0 "${jitter_ms}ms distribution normal loss ${loss}%"); "
      done
      sidecar "qpx-r$l" "$cmd" ;;
  esac
}

heal() {
  local l=$2 j cmd=""
  case $1 in
    partition) sidecar "qpx-r$l" "iptables -F" ;;
    slow | jitter)
      for j in $(peers_of "$l"); do cmd+="$(netem_cmd change "$l" "$j"); "; done
      sidecar "qpx-r$l" "$cmd" ;;
  esac
}

# set_replica_delay <replica> <extra ms>: updates every peer link out of <replica> in place.
set_replica_delay() {
  local l=$1 ms=$2 j cmd=""
  for j in $(peers_of "$l"); do cmd+="$(netem_cmd change "$l" "$j" "$ms"); "; done
  sidecar "qpx-r$l" "$cmd"
}

# Dynamic network adversary (paper §7.4, Fig. 8): every adversary_epoch_s seconds, picks a
# fresh minority of replicas and adds uniform 1..adversary_max_ms egress delay to their peer
# links in place, restoring replicas no longer targeted.
run_adversary() {
  local t0=$1 total=$2 run=$3 log=$4 epochs=$((($2 + adversary_epoch_s - 1) / adversary_epoch_s))
  local cur=() want=() pids=() i e line fields=() desc
  for i in $(seq 0 $((n - 1))); do cur+=(0); done
  : > "$log"
  while read -r line; do
    read -r -a fields <<< "$line"
    e=${fields[0]}
    sleep_until $((t0 + e * adversary_epoch_s * 1000))
    want=()
    for i in $(seq 0 $((n - 1))); do want+=(0); done
    desc="$((e * adversary_epoch_s))"
    for ((i = 1; i < ${#fields[@]}; i += 2)); do
      want[fields[i]]=${fields[$((i + 1))]}
      desc+=" ${regions[${fields[$i]}]}=${fields[$((i + 1))]}ms"
    done
    pids=()
    for i in $(seq 0 $((n - 1))); do
      if [ "${want[$i]}" != "${cur[$i]}" ]; then
        set_replica_delay "$i" "${want[$i]}" &
        pids+=($!)
        cur[i]=${want[$i]}
      fi
    done
    for i in "${pids[@]}"; do wait "$i"; done
    echo "$desc" >> "$log"
  done < <(awk -v n="$n" -v k="$adversary_victims" -v max="$adversary_max_ms" -v epochs="$epochs" -v seed="$run" '
    BEGIN {
      srand(seed * 1315423911 + 17)
      for (e = 0; e < epochs; e++) {
        for (i = 0; i < n; i++) a[i] = i
        for (i = 0; i < k; i++) {
          j = i + int(rand() * (n - i))
          t = a[i]; a[i] = a[j]; a[j] = t
        }
        printf "%d", e
        for (i = 0; i < k; i++) printf " %d %d", a[i], 1 + int(rand() * max)
        printf "\n"
      }
    }')
  sleep_until $((t0 + total * 1000))
  pids=()
  for i in $(seq 0 $((n - 1))); do
    if [ "${cur[$i]}" != 0 ]; then
      set_replica_delay "$i" 0 &
      pids+=($!)
    fi
  done
  for i in "${pids[@]}"; do wait "$i"; done
}

# region_load <scenario> <region>: kv-bench rate flags for that region's generator.
region_load() {
  local per=$((rate / n)) region=${regions[$2]}
  case $1 in
    shift)
      # Writes come from the regions near us-east, then from those near ap-ne, for good.
      case $region in
        us-east | eu-west | sa-east) echo "--rate $((rate / 3)) --rate-at $change_at:0" ;;
        *) echo "--rate 0 --rate-at $change_at:$((rate / 2))" ;;
      esac ;;
    burst)
      case $region in
        ap-ne | sa-east) echo "--rate $per --rate-at $change_at:$((5 * per)),$((change_at + change_for)):$per" ;;
        *) echo "--rate $per" ;;
      esac ;;
    *) echo "--rate $per" ;;
  esac
}

# From t0 ($1), every 5 s until the file named by $2 exists, appends to $3 "<seconds since
# t0> <leading region>".
sample_leaders() {
  local t0=$1 stop=$2 out=$3
  sleep_until "$t0"
  until [ -e "$stop" ]; do
    # The epoch tells a decided order change (it advances) from a rotation (it does not).
    echo "$((($(date +%s%3N) - t0) / 1000)) $(leader_now quepaxa) $(epoch_now)" >> "$out"
    sleep "$sample_s"
  done
}

# One run: a generator per region on its local replica, the fault on the leader's region.
run_case() {
  local system=$1 scenario=$2 pinned=$3 name=$4 run=$5 mode=${6:-} i pids=() before load sampler="" prober=""
  # The policy scenarios report the longest stall after their load changes instead.
  local run_secs=$secs fault_at=$fault lifter="" adversary_pid=""
  policy_case "$scenario" && run_secs=$policy_secs fault_at=$change_at
  { [ "$scenario" = load ] || [ "$scenario" = adversary ]; } && run_secs=$load_secs
  [ "$scenario" = hedge-crash ] && run_secs=$hedge_secs fault_at=$hedge_fault
  # Probes (containers of their own) run before and after the load, never during it; only
  # the policy scenarios sample the leader meanwhile, from the generators' CPUs, and the
  # disk probe (one 512-byte fsync a second, on PROBE_CPUS) runs throughout.
  [ "$scenario" = jitter ] && before=$(reorders)
  local t0=$(($(date +%s%3N) + 5000))
  if [ "$data_tmpfs" != 1 ]; then
    probe_disk "$t0" "$run_secs" "$name-disk.txt" &
    prober=$!
  fi
  local gen_cpu_arg=()
  [ -n "$gen_cpus" ] && gen_cpu_arg=(--cpuset-cpus "$gen_cpus")
  for i in $(seq 0 $((n - 1))); do
    if [ "$scenario" = observer ] && { [ "$i" = 0 ] || [ "$i" = 4 ]; }; then
      # Non-voting observer region: share the region container's WAN-shaped network namespace
      # so local reads hit 127.0.0.1:2379 (0 ms) while remote reads traverse the exact WAN
      # link to the nearest voting member (us-west, replica 1).
      local target="127.0.0.1:2379"
      [ "$mode" = remote ] && target="$(replica_ip 1):2379"
      docker run --rm --name "qpx-g$i" --network "container:qpx-r$i" "${gen_cpu_arg[@]}" \
        -v "$results:/out" "$image" \
        kv-bench --protocol etcd --targets "$target" --rate "$observer_read_rate" --gets 1.0 --size "$size" --secs "$run_secs" \
        --conns "$conns" --start-at "$t0" --fault-at "$fault_at" --timeline 250 --seed $((run * 10 + i + 1)) \
        --samples "/out/$name-r$i.csv" > "$results/$name-r$i.txt" &
      pids+=($!)
      continue
    fi
    if [ "$scenario" = observer ]; then
      load=(--rate $((observer_write_rate / 3)))
    else
      read -r -a load <<< "$(region_load "$scenario" "$i")"
    fi
    docker run --rm --name "qpx-g$i" --network "$net" --ip "$(gen_ip "$i")" "${gen_cpu_arg[@]}" \
      -v "$results:/out" "$image" \
      kv-bench --protocol etcd --targets "$(replica_ip "$i"):2379" "${load[@]}" --gets 0 --size "$size" --secs "$run_secs" \
      --conns "$conns" --start-at "$t0" --fault-at "$fault_at" --timeline 250 --seed $((run * 10 + i + 1)) \
      --samples "/out/$name-r$i.csv" > "$results/$name-r$i.txt" &
    pids+=($!)
  done
  if policy_case "$scenario"; then
    rm -f "$results/$name.stop"
    sample_leaders "$t0" "$results/$name.stop" "$results/$name-leaders.txt" &
    sampler=$!
    if [ "$scenario" = speedup ]; then
      # A quota of every host CPU is none on a replica's cpuset.
      { sleep_until $((t0 + change_at * 1000)); docker update --cpus "$(nproc)" "qpx-r$(slow_of "$pinned")" >/dev/null; } &
      lifter=$!
    fi
  elif [ "$scenario" = adversary ]; then
    run_adversary "$t0" "$run_secs" "$run" "$results/$name-adversary.txt" &
    adversary_pid=$!
  elif [ "$scenario" = hedge-crash ]; then
    sleep_until $((t0 + fault_at * 1000))
    inject crash "$pinned"
  elif [ "$scenario" != observer ]; then
    sleep_until $((t0 + fault * 1000))
    inject "$scenario" "$pinned"
    sleep_until $((t0 + heal * 1000))
    heal "$scenario" "$pinned"
  fi
  for i in "${pids[@]}"; do wait "$i"; done
  [ -z "$prober" ] || wait "$prober"
  [ -z "$lifter" ] || wait "$lifter"
  [ -z "$adversary_pid" ] || wait "$adversary_pid"
  if [ -n "$sampler" ]; then
    touch "$results/$name.stop"
    wait "$sampler"
  fi
  if [[ $system == quepaxa* ]]; then
    # Each live replica's counters (placement moves, steps aside, epoch, hedges, fetches, data_sent).
    for i in $(seq 0 $((n - 1))); do
      running "$i" || continue
      echo "${regions[$i]} $(docker run --rm --network "$net" "$image" bash -c \
        "exec 3<>/dev/tcp/$(replica_ip "$i")/7100 && echo STATS >&3 && head -1 <&3" 2>/dev/null)"
    done > "$results/$name-stats.txt"
  fi
  if [ -n "$sampler" ]; then
    # Decided order changes, as each replica logged them; a run without any logs none (grep's
    # status 1), which is no failure.
    for i in $(seq 0 $((n - 1))); do
      docker logs "qpx-r$i" 2>&1 | { grep 'epoch' || [ $? = 1 ]; } | sed "s/^/${regions[$i]} /"
    done > "$results/$name-epochs.txt"
  fi
  {
    echo "leader_after=$(leader_now "$system")"
    [ "$scenario" = jitter ] && echo "reorders=$(($(reorders) - before))"
    if policy_case "$scenario"; then
      awk -v from="$settled_from" '
        $2 != last { if (NR > 1) { changes++; at = $1 } last = $2 }
        END { printf "leader_changes=%d\nlast_change_s=%d\nmeasure_from_s=%d\n", changes, at, from }' \
        "$results/$name-leaders.txt"
    fi
    # When the lead first moved to the member that got faster, from another member, after
    # it did (- if never): a member that kept the lead across the lift never returned to it.
    if [ "$scenario" = speedup ]; then
      awk -v from="$change_at" -v slow="${regions[$(slow_of "$pinned")]}" '
        $1 >= from && $2 == slow && prev != "" && prev != slow && at == "" { at = $1 }
        { prev = $2 }
        END { print "back_to_fast_s=" (at == "" ? "-" : at) }' \
        "$results/$name-leaders.txt"
    fi
  } > "$results/$name-leader.txt"
  case $scenario in slow | jitter) check_links "$pinned" ;; esac
  awk '/^offered/ { for (i = 1; i <= NF; i++) if ($i ~ /^p99=/) p = p " " $i } END { print "    p99 by region:" p }' \
    "$results/$name"-r?.txt
}

stop() {
  docker rm -f "${replicas[@]}" >/dev/null 2>&1 || true
  wipe_data
}

quepaxa_only_case() {
  policy_case "$1" || [ "$1" = hedge-crash ] || [ "$1" = observer ]
}

skip_case() {
  local system=$1 scenario=$2
  quepaxa_only_case "$scenario" && [[ $system != quepaxa* ]] && return 0
  # Election timeout tuning does not change fault-free load curves.
  [ "$scenario" = load ] && { [ "$system" = etcd-tuned ] || [ "$system" = openraft-tuned ]; } && return 0
  return 1
}

run_trial() {
  local system=$1 scenario=$2 pinned=$3 label=$4 run=$5 delay=${6:-}
  echo "$system: $label, run $run"
  case $system in
    quepaxa) start_quepaxa "$pinned" "$scenario" "$delay" ;;
    quepaxa-auto) start_quepaxa "$pinned" "$scenario" "$delay" --tune-in-flight-slots on --max-in-flight-slots 16 ;;
    etcd) start_etcd 100 1000 ;;
    etcd-tuned) start_etcd "$max_rtt" $((10 * max_rtt)) ;;
    openraft) start_openraft "$openraft_hb" "$openraft_emin" "$openraft_emax" ;;
    openraft-tuned) start_openraft "$openraft_tuned_hb" "$openraft_tuned_emin" "$openraft_tuned_emax" ;;
    *) echo "unknown system $system" >&2; exit 2 ;;
  esac
  if ! quota_case "$scenario"; then
    shape_links
    check_links $(seq 0 $((n - 1)))
  fi
  check_generators
  ready "$system" "$pinned"
  run_case "$system" "$scenario" "$pinned" "$system-$label-$run" "$run" "$delay"
  stop
}

if [ "$interleave" = 1 ]; then
  for scenario in "${scenarios[@]}"; do
    placements=(far)
    [ "$scenario" = calm ] && placements+=(best)
    # The write shift starts where the first writers are best served.
    { [ "$scenario" = shift ] || [ "$scenario" = burst ] || [ "$scenario" = load ] || [ "$scenario" = adversary ] || [ "$scenario" = hedge-crash ] || [ "$scenario" = observer ]; } && placements=(best)
    # region_load reads $rate: load and adversary set it per run, the others keep RATE.
    rates=("$base_rate")
    { [ "$scenario" = load ] || [ "$scenario" = adversary ]; } && rates=("${load_rates[@]}")
    delays=("")
    [ "$scenario" = hedge-crash ] && delays=("${hedge_delays[@]}")
    [ "$scenario" = observer ] && delays=(local remote)
    for placement in "${placements[@]}"; do
      for rate in "${rates[@]}"; do
        for delay in "${delays[@]}"; do
          [ "$placement" = far ] && pinned=$far || pinned=$best
          [ "$scenario" = ladder ] && pinned=$slowest
          [ "$scenario" = observer ] && pinned=1
          label=$scenario
          [ "$placement" = best ] && label=$scenario-best
          [ "$scenario" = load ] && label=load-$rate
          [ "$scenario" = adversary ] && label=adversary-$rate
          [ "$scenario" = hedge-crash ] && label=hedge-crash-$delay
          [ "$scenario" = observer ] && label=observer-$delay
          for run in $(seq 1 "$repeats"); do
            for system in "${systems[@]}"; do
              skip_case "$system" "$scenario" && continue
              run_trial "$system" "$scenario" "$pinned" "$label" "$run" "$delay"
            done
          done
        done
      done
    done
  done
else
  for system in "${systems[@]}"; do
    for scenario in "${scenarios[@]}"; do
      skip_case "$system" "$scenario" && continue
      placements=(far)
      [ "$scenario" = calm ] && placements+=(best)
      # The write shift starts where the first writers are best served.
      { [ "$scenario" = shift ] || [ "$scenario" = burst ] || [ "$scenario" = load ] || [ "$scenario" = adversary ] || [ "$scenario" = hedge-crash ] || [ "$scenario" = observer ]; } && placements=(best)
      # region_load reads $rate: load and adversary set it per run, the others keep RATE.
      rates=("$base_rate")
      { [ "$scenario" = load ] || [ "$scenario" = adversary ]; } && rates=("${load_rates[@]}")
      delays=("")
      [ "$scenario" = hedge-crash ] && delays=("${hedge_delays[@]}")
      [ "$scenario" = observer ] && delays=(local remote)
      for placement in "${placements[@]}"; do
        for rate in "${rates[@]}"; do
          for delay in "${delays[@]}"; do
            [ "$placement" = far ] && pinned=$far || pinned=$best
            [ "$scenario" = ladder ] && pinned=$slowest
            [ "$scenario" = observer ] && pinned=1
            label=$scenario
            [ "$placement" = best ] && label=$scenario-best
            [ "$scenario" = load ] && label=load-$rate
            [ "$scenario" = adversary ] && label=adversary-$rate
            [ "$scenario" = hedge-crash ] && label=hedge-crash-$delay
            [ "$scenario" = observer ] && label=observer-$delay
            for run in $(seq 1 "$repeats"); do
              run_trial "$system" "$scenario" "$pinned" "$label" "$run" "$delay"
            done
          done
        done
      done
    done
  done
fi
"$here/summarize-wan.sh" "$results" > "$results/summary.md"
echo "results: $results"
cat "$results/summary.md"
