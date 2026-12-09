---
name: verify
description: "Drive and verify the real `kv-tokio` cluster (TCP line protocol, `--admin-listen` auth boundary, crash-restart durability, and sharded multi-group Split/Merge) from an isolated disposable cluster. Use whenever verifying user-visible `kv-tokio` behavior or proving cluster changes end to end."
---

# Verify `kv-tokio`

Project-local verification driver for `examples/kv-tokio` (`kv-tokio`). Reads user journeys from [`features/README.md`](features/README.md) and exercises real compiled `kv-tokio` processes over loopback TCP without modifying workspace state.

## Launch

Always start a disposable 3-node cluster with its own random loopback ports (`20000..31999`), isolated `--data` directory under `/tmp/quepaxa-verify-<id>`, and separate proof artifact directory `/tmp/quepaxa-verify-evidence/<id>`:

```bash
eval "$(.agents/skills/verify/scripts/verify-cluster.sh launch)"
```

For multi-group sharded mode (`--shards 2 --groups 2`):

```bash
eval "$(.agents/skills/verify/scripts/verify-cluster.sh launch --mode multi --groups 2 --shards 2)"
```

Readiness is gated on all three nodes accepting TCP client connections and returning a non-empty `STATS` response (not merely opening listening sockets).

## Doctor

Run before driving any feature, or whenever a node looks stalled:

```bash
.agents/skills/verify/scripts/verify-cluster.sh doctor "$RUN_DIR"
```

Checks that `$RUN_DIR/state.env` exists, all three recorded `kv-tokio` PIDs are live, all three answer `STATS` on `--client`, unauthenticated admin commands (`LEADERS 0,1,2`) fail with `ERR admin commands disabled on client listener` on `--client`, and `AUTH <token>` + `STATS` succeeds on `--admin-listen`.

## Drive

Send client commands or authenticated `--admin` commands through `verify-cluster.sh cmd` using the exact recipes in [`features/README.md`](features/README.md):

- [`features/kv-replication.md`](features/kv-replication.md)
- [`features/restart-durability.md`](features/restart-durability.md)
- [`features/admin-auth-and-reconfig.md`](features/admin-auth-and-reconfig.md)
- [`features/multi-group-split-merge.md`](features/multi-group-split-merge.md)

Never use test-only shortcuts or internal setters. Send real client requests (`PUT`, `GET`, `STALE`, `STATS`, `@<gid> ...`) on `--client` and real topology commands (`RECONFIGURE`, `LEADERS`, `SPLIT`, `MERGE`) after `AUTH <token>` on `--admin-listen`.

## Evidence

Pass `--record <artifact-name>` to `verify-cluster.sh cmd` so the exact command, stdout, and exit code are saved under `$EVIDENCE_DIR/<artifact-name>`.

Proof standards:
- Capture the mutating action and a second read-only view from a different replica (`GET` / `STALE` / `STATS`).
- Record before/after state for restarts and topology changes (`SPLIT`, `MERGE`, `RECONFIGURE`).
- Inspect the saved artifact files after cleanup to confirm they remain intact.

## Cleanup

Always tear down the started cluster at the end of a run (or on error):

```bash
.agents/skills/verify/scripts/verify-cluster.sh cleanup "$RUN_DIR"
```

Cleanup checks each recorded `PID_0..PID_2` in `$RUN_DIR/state.env` via `ps -o args= -p <pid>`, terminates only those exact PIDs (`SIGTERM`, then `SIGKILL` after 5 s if still alive), removes `$RUN_DIR`, and preserves `$EVIDENCE_DIR`. Never run `pkill -f` or name-pattern kills.

## Helpers

- [`.agents/skills/verify/scripts/verify-cluster.sh`](scripts/verify-cluster.sh): Executable Bash/Python helper implementing `launch`, `doctor`, `cmd`, `restart`, and `cleanup`.
