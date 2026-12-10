# Restart durability

Stopping a replica cleanly with `SIGTERM` and restarting it without `--bootstrap` recovers its durable log and incarnation state so committed writes remain readable.

## Sub-features

- `restart-clean-exit` flushes pending WAL batches on `SIGTERM`.
- `restart-no-bootstrap` recovers durable log/snapshot state when started without `--bootstrap`.
- `restart-post-recovery-ops` accepts new `PUT` and `GET` traffic after recovery.

## How to get to it (user POV)

- Write data over `--client`, stop one `kv-tokio` node process (`SIGTERM`), relaunch that node against the same `--data` directory without `--bootstrap`, and query it again over `--client`.

## Driving it with verify-cluster.sh

Preconditions:

- Single-group cluster running and healthy under `verify-cluster.sh doctor "$RUN_DIR"`.

- **Write before shutdown.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --record restart-01-put.txt "PUT dur-key before-restart"`. Reply is `OK`.
- **Stop and restart node 1 without `--bootstrap`.** Run `.agents/skills/verify/scripts/verify-cluster.sh restart "$RUN_DIR" 1`. Exits `0` once node `1` answers `STATS`.
- **Read pre-restart value from recovered node 1.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 1 --record restart-02-get-recovered.txt "GET dur-key"`. Reply is `VALUE before-restart`.
- **Commit new write via restarted node 1.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 1 --record restart-03-post-put.txt "PUT dur-key-2 after-restart"` (`OK`) and read on node `2` via `cmd "$RUN_DIR" 2 --record restart-04-verify-n2.txt "GET dur-key-2"` (`VALUE after-restart`).

## Gotchas

- Passing `--bootstrap` on an already populated `--data` directory is intentionally rejected by anti-amnesia startup checks.
- Do not delete `$RUN_DIR/node-1` during restart; only `verify-cluster.sh cleanup` removes `$RUN_DIR`.
