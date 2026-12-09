# KV replication

`kv-tokio` replicates line-protocol `PUT` writes across a 3-node consensus group so linearizable `GET` reads and follower `STALE` reads observe committed values across replicas.

## Sub-features

- `kv-put` commits a key-value write and returns `OK`.
- `kv-get-remote` serves a linearizable `GET` from a non-leader replica returning `VALUE <val>`.
- `kv-stale` serves local committed state via `STALE` and reports `NONE` for missing keys.
- `kv-stats` exposes node commit and slot counters before and after replication.

## How to get to it (user POV)

- Connect over TCP to any replica's `--client` address (`CLIENT_0`, `CLIENT_1`, `CLIENT_2`).
- Issue newline-delimited `STATS`, `PUT <key> <value>`, `GET <key>`, or `STALE <key>` commands.

## Driving it with verify-cluster.sh

Preconditions:

- Single-group cluster launched via `eval "$(.agents/skills/verify/scripts/verify-cluster.sh launch)"`.
- `verify-cluster.sh doctor "$RUN_DIR"` succeeded for nodes `0`, `1`, and `2`.

- **Capture baseline stats.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --record kv-replication-01-stats-before.txt "STATS"`. Exit `0` and `STATS` line printed.
- **Replicate write on node 0.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --record kv-replication-02-put.txt "PUT verify-k1 hello-quepaxa"`. Reply is `OK`.
- **Linearizable read on node 1.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 1 --record kv-replication-03-get-n1.txt "GET verify-k1"`. Reply is `VALUE hello-quepaxa`.
- **Linearizable read on node 2.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 2 --record kv-replication-04-get-n2.txt "GET verify-k1"`. Reply is `VALUE hello-quepaxa`.
- **Stale read check and missing key check.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 2 --record kv-replication-05-stale-n2.txt "STALE verify-k1"` (`VALUE hello-quepaxa`) and `"GET verify-missing"` (`NONE`).
- **Proof after traffic.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --record kv-replication-06-stats-after.txt "STATS"`. Committed slot counter increased relative to baseline.

## Gotchas

- `PUT` tokens split on whitespace; values with spaces or `\n` require the etcd v3 gRPC front end (`--etcd`), not line mode.
- Reading only on node `0` proves local application only; always read back from at least one peer (`1` or `2`).
