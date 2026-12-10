# Admin auth and reconfiguration

Cluster-control commands are rejected on public `--client` listeners and succeed only on `--admin-listen` after authenticating with `AUTH <token>`.

## Sub-features

- `admin-client-blocked` refuses `LEADERS` and `RECONFIGURE` on `--client` even when valid syntax is sent.
- `admin-bad-auth` rejects invalid bearer tokens with `ERR unauthorized`.
- `admin-leaders` updates preferred leader order via authenticated admin connection.
- `admin-reconfigure` applies membership changes while preserving existing committed data.

## How to get to it (user POV)

- Attempt `LEADERS 1,2,0` on `--client` (must fail).
- Connect to `--admin-listen`, authenticate with `AUTH <admin-token>`, and send `LEADERS` or `RECONFIGURE`.

## Driving it with verify-cluster.sh

Preconditions:

- Single-group cluster running and healthy under `verify-cluster.sh doctor "$RUN_DIR"`.

- **Verify client boundary rejects admin command.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --record admin-01-client-denied.txt "LEADERS 1,2,0"`. Reply is `ERR admin commands disabled on client listener`.
- **Verify wrong token is rejected on admin port.** Use `AUTH wrong` over `$ADMIN_0` and confirm `ERR unauthorized`.
- **Execute `LEADERS 1,2,0` on authenticated admin port.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --admin --record admin-02-leaders.txt "LEADERS 1,2,0"`. Reply is `OK`.
- **Verify data plane remains writable.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 1 --record admin-03-post-put.txt "PUT admin-k ok"` (`OK`) and read back on node `2` (`VALUE ok`).

## Gotchas

- Never omit `--admin-listen` when testing production admin boundaries; without `--admin-listen`, `--admin-token` enables `AUTH` gating directly on `--client`.
- Changing membership via `RECONFIGURE <members>` to exclude a node causes that excluded replica to retire and exit by itself once its read barrier settles.
