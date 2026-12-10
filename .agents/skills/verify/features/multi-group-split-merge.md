# Multi-group split and merge

In `--mode multi`, `kv-tokio` pins multiple independent consensus groups across shard worker threads, supports `@<gid>` scoped routing, enforces `KeyRange` boundaries after online `SPLIT`, and drains source groups during replicated `MERGE`.

## Sub-features

- `multi-scoped-rw` isolates reads and writes per group via `@<gid> PUT` / `@<gid> GET`.
- `multi-split-range` splits group `parent` at `split_key` into `child` and rejects out-of-range writes/reads.
- `multi-merge-drain` freezes `source`, absorbs its keys into `target`, and retires `source`.

## How to get to it (user POV)

- Launch `kv-tokio` with `--mode multi --groups 2 --shards 2`.
- Send `@1 PUT k v` / `@2 PUT k v` on `--client` and `SPLIT` / `MERGE` on `--admin-listen` (`--admin`).

## Driving it with verify-cluster.sh

Preconditions:

- Multi-group cluster launched via `eval "$(.agents/skills/verify/scripts/verify-cluster.sh launch --mode multi --groups 2 --shards 2)"`.
- `verify-cluster.sh doctor "$RUN_DIR"` succeeded.

- **Isolate writes across groups 1 and 2.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --record multi-01-scoped.txt "@1 PUT alpha v1" "@2 PUT alpha v2"`. Both return `OK`; `@1 GET alpha` returns `VALUE v1` while `@2 GET alpha` returns `VALUE v2`.
- **Split group 1 into child group 10 at key `m`.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --admin --record multi-02-split.txt "SPLIT 1 10 m 0,1,2"`. Reply is `OK`.
- **Verify key-range isolation.** `@1 GET z-key` fails with `ERR ...` (outside parent range), while `@10 GET z-key` succeeds (`NONE` or written value).
- **Merge child group 10 back into group 1.** Run `.agents/skills/verify/scripts/verify-cluster.sh cmd "$RUN_DIR" 0 --admin --record multi-03-merge.txt "MERGE 10 1"`. Reply is `OK` and `@10 GET alpha` eventually fails with unknown/retired group error while `@1` owns the full keyspace again.

## Gotchas

- `SPLIT <parent> <child> <key> <members>` requires unique, non-empty `members` and an unused `<child>` group ID across all shards.
- Replicated `MERGE` uses `Request::MergeFreeze` before `Absorb` and tombstone retirement; writes to `source` submitted mid-merge are fenced rather than silently lost.
