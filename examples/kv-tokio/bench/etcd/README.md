# QuePaxa vs etcd

Compares `kv-tokio` (QuePaxa), etcd v3.7.2, and `openraft-kv` (`NODES=3` by default, or `NODES=5`)
on one host. Both are driven through etcd's v3 KV gRPC API by the same clients, so
the difference is the replication underneath. Results are measurements of one host and
configuration: hypotheses to check on your own hardware, not production claims.

```sh
examples/kv-tokio/bench/etcd/run.sh            # everything (about 20 minutes)
examples/kv-tokio/bench/etcd/run.sh --smoke    # short runs, to check the harness
examples/kv-tokio/bench/etcd/run.sh crash partition
```

Needs Docker, `jq`, and cgroup v2 with the `io` controller for the slow-disk scenario. It
builds one image (`Dockerfile`: `kv-tokio`, `kv-bench`, etcd's `benchmark` built from
v3.7.2, and `iproute2`/`iptables`) and pulls etcd's official image by digest. Each run
writes to `target/bench-etcd/<time>/`: `env.txt` (host, versions, measured `fsync`
latency), one file per run, request samples (`*.csv`), and `summary.md`.

## What runs

| Scenario | Load | What happens to the leader |
|---|---|---|
| `steady` | etcd's `benchmark`: put (unlimited, and at `RATE`), range (linearizable, serializable), txn-put; 256 clients over `CONNS` connections, all members | nothing |
| `mixed` | open loop at `MIXED_RATE` (40000/s), 90% linearizable ranges and 10% puts, on all members | nothing |
| `load` | open loop PUTs across `LOAD_RATES` (`5000 15000 30000 50000 100000`) for `LOAD_SECS` (20 s) each, payload `SIZE` bytes, all members | nothing |
| `crash` | open loop at `RATE` (5000/s) on the followers | `SIGKILL` at 10 s |
| `partition` | same | its traffic to and from the followers is dropped from 10 s to 25 s |
| `slow-disk` | same | writes capped at `SLOW_IOPS` (50) IOPS from 10 s to 25 s (cgroup `io.max`) |
| `stuck-disk` | same, on every member (the leader's own clients are the point) | writes capped at 1 IOPS from 10 s to 25 s |
| `far-leader` | same | `FAR_MS` (50 ms) added to everything it sends from 10 s to 25 s |

`SYSTEMS` selects which servers run (`quepaxa`, `quepaxa-auto`, `openraft`, `openraft-tuned`,
`etcd`, `etcd-tuned`; default `"quepaxa etcd etcd-tuned"`). Set `REPEATS` and `INTERLEAVE=1`
to interleave systems within each scenario/repeat, `SNAPSHOT_EVERY` to align compaction
thresholds (`kv-tokio` and `openraft-kv`), `QUEPAXA_FLAGS` / `OPENRAFT_FLAGS` for extra
flags, `DATA_TMPFS=1` to place data dirs on tmpfs, and `SIZE` / `CONNS` / `LOAD_RATES` /
`LOAD_SECS` to sweep payload and rate curves. On LAN, Openraft runs with `openraft`
(50 ms heartbeat, 150-300 ms election) and `openraft-tuned` (20 ms heartbeat, 60-100 ms
election); etcd uses 100/1,000 ms and 10/100 ms. QuePaxa's leader is replica 0; etcd's and
Openraft's are whichever member holds leadership. Clusters have three members, or five with
`NODES=5` (two cores each, generator on `10-13`).

## Fairness

- One system runs at a time. Each node has its own container and three cores (two with
  five nodes; `NODE_CPUS`), the generator four others (`GEN_CPUS`).
- Data lives on the host disk under `target/`, never tmpfs, and both systems `fsync`.
- In the fault scenarios clients talk only to followers, so what is measured is how the
  cluster copes with its leader, not a client losing its server. Network faults run from a
  privileged sidecar in the leader's network namespace (etcd's image has no shell), the
  same for both systems.
- The open-loop generator (`kv-bench --protocol etcd`) times each request from when it
  was due, so a stall counts in full. It starts at a wall-clock time `run.sh` picks
  (`--start-at`), and faults are timed from the same instant, so a fault lands at
  `--fault-at` on the generator's timeline. etcd's own `benchmark` is closed loop: it is used for
  steady state only, where that does not hide anything and its numbers compare with etcd's
  published ones.

## Reading the fault table

`Longest gap` is the longest time after the fault with no request completing; `Degraded`
is how long, in 250 ms steps from the fault to the end of the load, fewer requests
completed than 80% of the pre-fault rate (a brief stall late in the run adds little, a
cluster that stays slow adds every step); `Errors` are requests the server answered with
an error, which etcd's client would retry. Latency percentiles cover successful requests
only: a request etcd fails after its 7 s internal timeout is an error, not a 7 s sample.

## Across regions (`wan.sh`)

```sh
examples/kv-tokio/bench/etcd/wan.sh            # everything (about 80 minutes)
examples/kv-tokio/bench/etcd/wan.sh --smoke    # one short run per case
examples/kv-tokio/bench/etcd/wan.sh crash jitter
```

Five replicas of each system, one per emulated region (us-east, us-west, eu-west, ap-ne,
sa-east), still on this host. Every replica-to-replica link is delayed by half the round
trip between its regions in each direction (`tc netem`, one HTB class per destination; the
matrix is `wan_leaders`'s in `crates/quepaxa-sim`). Before each run the harness pings every
link and aborts if one is off by more than 10% or 5 ms, and checks that each region's
generator reaches its local replica in under 1 ms.

| Case | What happens to the leader's region |
|---|---|
| `calm` | nothing; also run with the leader in the best-placed region (`calm-best`) |
| `crash` | its replica is killed at 10 s |
| `partition` | its traffic to and from the other replicas is dropped from 10 s to 25 s |
| `slow` | `SLOW_MS` (100 ms) added to everything it sends to the others, 10 s to 25 s |
| `jitter` | `JITTER_MS` (50 ms, normal) of jitter and `LOSS` (1%) on what it sends, 10 s to 25 s |

- **Leader.** A majority is three of five, so a leader waits for its second-nearest
  peer. The leader is pinned to the region where that peer is farthest (ap-ne, 180 ms)
  and, for `calm-best`, nearest (us-east, 80 ms): QuePaxa through `--leader-order` (the
  rest of the order by the same rank), etcd through `etcdctl move-leader`, confirmed before
  any load. The summary records which region led after the fault.
- **Timers.** QuePaxa runs with `--retransmit-ms 400 --hedge-max-ms 3000`, the WAN values
  in `quepaxa::Config`'s docs. etcd runs with its defaults (100 ms, 1000 ms) and tuned per
  its guide: heartbeat at the largest round trip (300 ms), election timeout ten times it.
  Openraft (`SYSTEMS="quepaxa quepaxa-auto openraft openraft-tuned" INTERLEAVE=1 wan.sh`, built from
  the standalone `examples/kv-tokio/bench/openraft/` crate) runs with `openraft` (400 ms
  heartbeat, 1000-1500 ms election timeout; Openraft 0.10 sets each heartbeat's hard RPC
  timeout to `heartbeat_interval`, so heartbeats must exceed the 300 ms max RTT, and sets
  follower `leader_lease = election_timeout_max`, so elections fire after
  `election_timeout_max + [min, max)` = 2.5-3.0 s) and `openraft-tuned` (1000 ms
  heartbeat, 2000-3000 ms election timeout; 5.0-6.0 s failover, matching `etcd-tuned`'s
  ~5 s failover). `quepaxa-auto` adds `--tune-in-flight-slots on --max-in-flight-slots 16`.
  Both `load` and `adversary` also support `quepaxa-auto` and `openraft`, and accept
  `SNAPSHOT_EVERY` / `OPENRAFT_FLAGS`. Both Openraft profiles enable Pre-Vote, pipelined
  `StreamAppend`, binary framing, 1 MiB replication batch caps, pooled forwarding channels,
  coalesced leader watches, dedicated heartbeat channels, and an append-only CRC32-framed
  `sync_data()` WAL.
- **Load.** `RATE` (1000 writes/s) split evenly over a generator per region, each with its
  own seed, writing only to its region's replica.
- **Runs.** Each case runs `REPEATS` (3) times on fresh containers; `summary.md` gives the
  median and the range over runs, over all regions (percentiles from the merged samples)
  and per region.
- **Jitter.** netem reorders jittered packets unless the link has a rate, so every link
  carries one far above the load. A rate keeps packets in order by holding each one
  behind the packet ahead, so under load the added delay skews toward the high end of
  the jitter rather than spreading ±50 ms: the case is mostly extra, uneven delay plus
  loss. The harness counts TCP reordering events on every replica during the run
  (`reorders=` in `*-leader.txt`); a handful come from the loss.
- **Disk regime.** Throughout every run a container appends 512 bytes with `fsync` to the
  replicas' data disk once a second (`*-disk.txt`: second, microseconds of one `dd`,
  process start included), on `PROBE_CPUS` (the generators' by default: the default
  cpusets use all 16 CPUs, and one `dd` a second is far below the generators' slack). The
  summary gives each case the probe's `fsync` p50 and max over the latency's window and a
  regime: `fast` or `slow` from a p50 of `DISK_SLOW_MS` (6 ms), `mixed` when its runs
  fall on both sides, and says whether all cases ran in one regime. A shared virtual disk
  can switch regimes mid-run and move every commit latency with it (see
  `docs/benchmarks.md`, "A slow member"): compare only rows of the same regime.
- **`DATA_TMPFS=1`** puts each replica's data directory on its own tmpfs, taking the disk
  out of a comparison (for leader policies, say). `fsync` costs nothing there, so latency
  no longer includes durability and is no measure of either system on a real disk; the
  probe does not run and the regime reads `tmpfs`.
- **Faults change links in place** (`tc qdisc change`): replacing a link's qdisc would
  drop the packets queued in it.

It is still one host: links are emulated, there is no bandwidth limit, and every replica
shares the same disk and CPU pool.

### Leader-policy scenarios

QuePaxa only, never run by default; they compare leader policies (`POLICY`, the kv-tokio
flags under test, default `--placement on --placement-periods 30000,120000`). Each runs 300 s
(30 s with `--smoke`); the summary reports latency only from 240 s on, after the policy has
settled, plus how often the leading region changed and when it last did (sampled every 5 s).

| Case | Setup |
|---|---|
| `convergence` | the leader starts in ap-ne; every region writes equally |
| `heterogeneous` | no WAN delay; the first leader's container (or `SLOW_REGION`'s) runs on a `SLOW_CPUS` (0.5) CPU quota |
| `shift` | the leader starts in us-east; us-east, eu-west and sa-east write until 150 s, then only ap-ne and us-west, for good |
| `burst` | the leader starts in us-east; ap-ne and sa-east write five times as much from 150 s to 160 s |
| `speedup` | as `heterogeneous`, and the quota is lifted at 150 s; `*-leader.txt` gives `back_to_fast_s`, when the lead first went back to that member (`-`: not within the run). Use `SLOW_CPUS=0.2`: at 0.5 a leader is not measurably slower |

`POLICY_EVERYWHERE=1` applies the policy flags to the fault cases too. To keep a slow
follower under a full-CPU leader, pin the leader and move the quota:
`SYSTEMS=quepaxa POLICY="--placement off" SLOW_REGION=us-west wan.sh heterogeneous`. The
data disk is shared by all five replicas, and on a shared virtual disk its `fsync` latency
can double mid-run, which moves every region's commit latency together (see
`docs/benchmarks.md`, "A slow member"); check the summary's disk regime, or run with
`DATA_TMPFS=1`.

## Interface
- `run.sh`: `[--smoke] [steady|mixed|load|crash|partition|slow-disk|stuck-disk|far-leader ...]` driven by `NODES`, `SYSTEMS`, `REPEATS`, `INTERLEAVE`, `RATE`, `SIZE`, `CONNS`, `LOAD_RATES`, `LOAD_SECS`, `SNAPSHOT_EVERY`, `QUEPAXA_FLAGS`, `OPENRAFT_FLAGS`, `DATA_TMPFS`, `NODE_CPUS`, `GEN_CPUS`, `PROBE_CPUS`, `SLOW_IOPS`, `FAR_MS`, `MIXED_RATE`, `RESULTS_DIR`, and `OPENRAFT_*` timer env vars `[run.sh]`.
- `wan.sh`: `[--smoke] [calm|crash|partition|slow|jitter|convergence|heterogeneous|shift|burst|speedup|ladder|load|adversary|hedge-crash|observer ...]` driven by `RATE`, `REPEATS`, `REPLICA_CPUS`, `GEN_CPUS`, `SLOW_MS`, `JITTER_MS`, `LOSS`, `POLICY`, `POLICY_EVERYWHERE`, `SLOW_CPUS`, `SLOW_REGION`, `SYSTEMS`, `INTERLEAVE`, `PROBE_CPUS`, `DATA_TMPFS`, `QUEPAXA_FLAGS`, `INLINE_BATCH_BYTES`, `OPENRAFT_FLAGS`, `OPENRAFT_HEARTBEAT_MS`, `OPENRAFT_ELECTION_MIN_MS`, `OPENRAFT_ELECTION_MAX_MS`, `OPENRAFT_TUNED_HEARTBEAT_MS`, `OPENRAFT_TUNED_ELECTION_MIN_MS`, `OPENRAFT_TUNED_ELECTION_MAX_MS`, `SNAPSHOT_EVERY`, `SIZE`, `LOAD_RATES`, `LOAD_SECS`, `ADVERSARY_*`, `HEDGE_*`, `OBSERVER_*`, `LADDER_*`, `CPU_PERIOD_US`, `POLICY_SECS`, `SETTLED_FROM`, `SAMPLE_S`, `CONNS`, and `RESULTS_DIR` `[wan.sh]`.
- `summarize.sh` / `summarize-wan.sh`: `<results dir>` Markdown table formatters classifying disk regimes via `DISK_SLOW_MS` (default `6`) `[summarize.sh]`, `[summarize-wan.sh:regime]`.
- `lib.sh`: Shared Docker/cgroup/disk-probe helpers (`build_images`, `build_openraft_image`, `describe_host`, `wipe_data`, `sidecar`, `cgroup_of`, `sleep_until`, `probe_disk`) and pinned images (`qpx-bench:local`, `qpx-openraft:local`, `etcd_image`) `[lib.sh:build_images]`, `[lib.sh:probe_disk]`.
- `Dockerfile`: Multi-stage image bundling `kv-tokio`, `kv-bench`, etcd v3.7.2 `benchmark` (`ETCD_COMMIT`), `iproute2`, `iptables`, and `iputils-ping` `[Dockerfile]`.

## Invariants
- `run.sh` requires `NODES` to be `3` or `5`, skips `etcd-tuned` and `openraft-tuned` on fault-free `steady`/`mixed`/`load` scenarios (`skip_case`), and waits up to 90 s in `ready` before injecting faults `[run.sh:skip_case]`, `[run.sh:ready]`.
- `wan.sh` aborts via `check_links` if any emulated WAN link deviates by more than `max(10%, 5ms)` and via `check_generators` if local generator RTT is `>= 1ms`; `netem_cmd` uses `tc qdisc change` with `rate 10gbit` to avoid dropping or reordering queued packets `[wan.sh:check_links]`, `[wan.sh:netem_cmd]`.
- `wan.sh` restricts policy scenarios, `hedge-crash`, and `observer` to `quepaxa*` (`quepaxa_only_case`) `[wan.sh:quepaxa_only_case]`.
- `lib.sh::cgroup_of` fails immediately if the container's cgroup v2 directory is missing so `slow-disk` and `stuck-disk` IOPS limits never silently no-op `[lib.sh:cgroup_of]`.
- `summarize-wan.sh` disambiguates system name prefixes (`quepaxa` vs `quepaxa-auto`, `etcd` vs `etcd-tuned`, `openraft` vs `openraft-tuned`) when aggregating per-case and per-region rows `[summarize-wan.sh]`.

## Side Effects
- Builds `qpx-bench:local` and `qpx-openraft:local` Docker images, pulls `gcr.io/etcd-development/etcd:v3.7.2`, and creates/removes Docker bridge networks `qpx-bench` (`172.31.250.0/24`) and `qpx-wan` (`172.31.251.0/24`) `[lib.sh:build_images]`, `[run.sh]`, `[wan.sh]`.
- Runs privileged sidecar containers in replica network/cgroup namespaces to apply `iptables`, `tc netem` HTB classes, and cgroup v2 `io.max` limits `[lib.sh:sidecar]`, `[run.sh:inject]`, `[wan.sh:shape_links]`.
- Writes/wipes replica data under `target/bench-etcd/data` (unless `DATA_TMPFS=1`), runs the `qpx-disk` `fsync` prober (`probe_disk`), and emits logs, CSVs, and `summary.md` under `RESULTS_DIR` `[lib.sh:wipe_data]`, `[lib.sh:probe_disk]`.

## Verification
- Run: `examples/kv-tokio/bench/etcd/run.sh --smoke steady` (requires Docker, `jq`, and cgroup v2 for `slow-disk`)

