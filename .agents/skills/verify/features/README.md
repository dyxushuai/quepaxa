# `kv-tokio` verification map

This directory is the maintained feature map for proving user-visible `kv-tokio` cluster behavior. Read this index first, launch an isolated cluster with `verify-cluster.sh`, verify readiness with `doctor`, and follow the matching feature recipe.

## Baseline preconditions

- Build and start an isolated 3-node cluster with `eval "$(.agents/skills/verify/scripts/verify-cluster.sh launch)"` (or pass `--mode multi --groups 2 --shards 2` for multi-group journeys).
- Confirm `$RUN_DIR` and `$EVIDENCE_DIR` are distinct directories under `/tmp`.
- Run `.agents/skills/verify/scripts/verify-cluster.sh doctor "$RUN_DIR"` and confirm all three nodes report `admin_ok=true`.
- Never drive a `kv-tokio` process that was not started by the active `$RUN_DIR/state.env`.

## Driving conventions

- Treat every line command as literal (`PUT`, `GET`, `STALE`, `STATS`, `LEADERS`, `RECONFIGURE`, `SPLIT`, `MERGE`, `@<gid> ...`).
- Send data-plane commands through `--client` (default `cmd` mode) and cluster-control commands through `--admin-listen` (`cmd ... --admin`, which performs `AUTH <token>`).
- Pass `--record <artifact-name>` on every proof step so stdout, command, and exit status persist to `$EVIDENCE_DIR`.
- Finish every session (passing or failing) with `cleanup "$RUN_DIR"`, while preserving `$EVIDENCE_DIR`.

## Proof and skip reporting

- Capture both the write/control action and an independent read or follower observation (`GET` or `STALE` from another node, or post-restart read).
- Record exact commands, stdout replies, and exit codes in `$EVIDENCE_DIR`.
- If a feature cannot be driven (e.g. insufficient built feature flags or single-mode mismatch), record the exact attempted command and unmet precondition instead of weakening the check.

## Feature entry contract

Each feature file opens with one paragraph describing the user-visible behavior and uses four H2 sections in order:

1. `Sub-features`: short IDs mapping one line to each user-visible behavior.
2. `How to get to it (user POV)`: client/admin/process entry points.
3. `Driving it with verify-cluster.sh`: `Preconditions:` plus labeled steps pairing exact commands with observable replies.
4. `Gotchas`: operational traps that invalidate a proof.

## Features

- [KV replication](./kv-replication.md) covers `PUT`, linearizable `GET`, `STALE`, and cross-replica reads.
- [Restart durability](./restart-durability.md) covers `SIGTERM` shutdown, restart without `--bootstrap`, and durable state recovery.
- [Admin auth and reconfiguration](./admin-auth-and-reconfig.md) covers client admin rejection, `AUTH <token>`, `LEADERS`, and `RECONFIGURE`.
- [Multi-group split and merge](./multi-group-split-merge.md) covers sharded `@<gid>` routing, online `SPLIT` key-range boundaries, and `MERGE`.
