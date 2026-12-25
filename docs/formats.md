# QuePaxa 1.0 binary formats

All multi-byte integer fields in **Wire v5**, **Durable v4**, **CoreState v7**, **C ABI 2.0**, and **QWAL v1** are little-endian.
This reference describes the exact layouts implemented in the workspace:

- Wire v5 and batch framing: [`crates/quepaxa/src/wire.rs`](../crates/quepaxa/src/wire.rs), [`crates/quepaxa/src/codec.rs`](../crates/quepaxa/src/codec.rs), [`crates/quepaxa/src/codec/io.rs`](../crates/quepaxa/src/codec/io.rs), [`crates/quepaxa/src/batch.rs`](../crates/quepaxa/src/batch.rs), [`crates/quepaxa/src/batch/wire.rs`](../crates/quepaxa/src/batch/wire.rs)
- Durable v4: [`crates/quepaxa/src/durable.rs`](../crates/quepaxa/src/durable.rs)
- CoreState v7: [`crates/quepaxa/src/core_state.rs`](../crates/quepaxa/src/core_state.rs), [`crates/quepaxa/src/schedule.rs`](../crates/quepaxa/src/schedule.rs), [`crates/quepaxa/src/dedup.rs`](../crates/quepaxa/src/dedup.rs)
- C ABI 2.0 header: [`crates/quepaxa-ffi/include/quepaxa.h`](../crates/quepaxa-ffi/include/quepaxa.h)
- Golden compatibility fixtures: [`crates/quepaxa/tests/format_freeze.rs`](../crates/quepaxa/tests/format_freeze.rs)
- Host WAL (`QWAL` v1 and `tombstones.bin`): [`examples/kv-tokio/src/wal/format.rs`](../examples/kv-tokio/src/wal/format.rs), [`examples/kv-tokio/src/wal/tombstones.rs`](../examples/kv-tokio/src/wal/tombstones.rs)
- Host multi-group snapshots (`QMSN` / `QRNG` v3) & genesis manifest (`QGEN` v1): [`examples/kv-tokio/src/multi_apply.rs`](../examples/kv-tokio/src/multi_apply.rs), [`examples/kv-tokio/src/multi_node/io_offload.rs`](../examples/kv-tokio/src/multi_node/io_offload.rs), [`examples/kv-tokio/src/multi_node/recovery.rs`](../examples/kv-tokio/src/multi_node/recovery.rs), [`examples/kv-tokio/src/storage.rs`](../examples/kv-tokio/src/storage.rs)

Host network framing (`QXTP` 8-byte preface and `PeerFrame` envelopes) is documented in [docs/transport.md](transport.md).

## Wire v5 (`QP`)

### Packet header (`HEADER_LEN = 50` bytes)

```text
Offset  Size  Field             Notes
0       2     magic             b"QP" (0x51, 0x50)
2       1     version           5 (WIRE_VERSION)
3       1     flags             bit 0: FLAG_BROADCAST (0x01)
                                bit 1: FLAG_HAS_EXT (0x02)
                                bits 2..3: OutboundClass (0=Consensus, 1=Control, 2=Bulk, 3->Consensus)
                                bits 4..7: CRITICAL_MASK (0xF0; must be 0, else DecodeError::BadTag)
4       4     crc32c            u32 Castagnoli CRC-32C over [0..4] ++ [8..]
8       16    cluster_id        16-byte wire_cluster_id (bytes [0..8] unchanged for routing; sorted
                                members, max_batch_bytes, max_message_bytes, and custom leader_order mixed into [8..16])
24      4     from              u32 sender NodeId
28      4     to                u32 destination NodeId (must be 0xFFFF_FFFF when FLAG_BROADCAST is set)
32      8     commit_index      u64 sender held commit index
40      8     from_incarnation  u64 sender restart incarnation
48      2     msg_count         u16 sub-message count in 1..=256 (MAX_BATCH_MESSAGES = 256)
```

`crc32c` covers `[0..4]` (precomputed prefix CRC for `flags < 16`) followed by `[8..]` across both `head[8..]` and `tail`. `quepaxa::peek_header` reads the fixed 50-byte header fields without verifying full-packet CRC; full `Packet::decode` verifies `crc32c` first (`DecodeError::BadChecksum` on mismatch) before decoding sub-messages or updating `peer_incarnations`.

When `flags & FLAG_HAS_EXT != 0`, a header extension immediately follows at offset 50:

```text
Offset  Size     Field       Notes
50      2        ext_len     u16 byte length
52      ext_len  ext_bytes   Skipped by v5 decoders; must fit in remaining packet bytes
```

Packets exceeding `WireCtx::max_message_bytes` fail with `DecodeError::TooLarge` before reading.

### Sub-message framing (`msg_count` entries)

Each sub-message begins with a 6-byte header followed by `sub_len` body bytes:

```text
Offset  Size     Field      Notes
0       1        sub_kind   1..=14 (see table below)
1       1        sub_flags  bit 7: SUB_FLAG_CRITICAL (0x80)
2       4        sub_len    u32 body length
6       sub_len  sub_body   Kind-specific body
```

- Unknown `sub_kind` values skip cleanly when `sub_flags & 0x80 == 0` and return `DecodeError::UnknownKind` when `sub_flags & 0x80 != 0`.
- Trailing bytes inside `sub_len` are ignored for forward-compatible minor additions. Trailing bytes after the `msg_count` sub-messages return `DecodeError::Trailing`.
- Single-message `RecordRequest` and `Data` frames larger than `COALESCE_MAX_FRAME_BYTES` (`1024`) emit a 2-segment `Frame { head, tail }` sharing payload `Bytes` without copying. Small single-message frames (`<= 1024` bytes, `tail.is_empty()`, no `FLAG_HAS_EXT`) coalesce per `(to, OutboundClass, from_incarnation)` at flush time up to `min(max_message_bytes, 65536)` bytes and `256` sub-messages; any open group for `to` with a different `OutboundClass` or `from_incarnation` flushes first so `Forward` (`Consensus`) never overtakes `Data` (`Bulk`).

### Common wire primitives

- `DataId` (20 bytes): `origin: u32`, `incarnation: u64`, `seq: u64`.
- `ValueKey` (20 bytes): `origin: u32`, `incarnation: u64`, `seq: u64`.
- `Head` (28 bytes): `priority: u64`, followed by `ValueKey` (20 bytes).
- `Proposal`: `Head` (28 bytes), `val_len: u32`, `value: [u8; val_len]` (bounded by `max_value_bytes`).
- `WireProposal`: `tag: u8` (`0 = NIL`, `1 = PRESENT`, `2 = ELIDED`):
  - `NIL` (`0`): 1 byte total.
  - `ELIDED` (`2`): `tag` (1 byte) + `Head` (28 bytes) = 29 bytes (value elided when `key == request.key`).
  - `PRESENT` (`1`): `tag` (1 byte) + `Head` (28 bytes) + `val_len: u32` + `value: [u8; val_len]`.

### Sub-message kinds

| `sub_kind` | Variant | Class | `sub_body` layout |
|---|---|---|---|
| `1` | `RecordRequest` | `Consensus` | `slot: u64`, `step: u32`, `proposal: Proposal` |
| `2` | `RecordReply` | `Consensus` | `slot: u64`, `req_incarnation: u64`, `req_step: u32`, `step: u32`, `first: WireProposal`, `prev_agg: WireProposal` |
| `3` | `Decided` | `Consensus` | `slot: u64`, `priority: u64`, `key: ValueKey` (36 bytes) |
| `4` | `CatchUp` | `Consensus` | `from: u64` (8 bytes) |
| `5` | `Entries` | `Bulk` | `first: u64`, `np: u32`, `proposals: [Proposal; np]`, `nc: u32`, `content: [(DataId, val_len: u32, bytes); nc]` |
| `6` | `Forward` | `Consensus` | `seq: u64`, `batch_len: u32`, `batch: [u8; batch_len]` |
| `7` | `Compacted` | `Consensus` | `through: u64` (8 bytes) |
| `8` | `ReadQuery` | `Consensus` | `incarnation: u64`, `round: u64` (16 bytes) |
| `9` | `ReadReply` | `Consensus` | `incarnation: u64`, `round: u64`, `high: u64` (24 bytes) |
| `10` | `ForwardAck` | `Control` | `n: u32`, `seqs: [u64; n]` |
| `11` | `RttProbe` | `Control` | `incarnation: u64`, `sent: u64`, `commit: u64`, `n: u32`, `table: [(node: u32, rtt: u64); n]` |
| `12` | `RttReply` | `Control` | `incarnation: u64`, `sent: u64` (16 bytes) |
| `13` | `Data` | `Bulk` | `id: DataId` (20 bytes), `len: u32`, `bytes: [u8; len]` |
| `14` | `Fetch` | `Consensus` | `slot: u64`, `n: u32`, `ids: [DataId; n]` |

### Encoded slot batch (`Proposal::value`, `Forward::batch`, `Data::bytes`)

```text
Offset  Size  Field            Notes
0       4     count_and_flags  low 29 bits: piece or item count
                               bit 31 (0x8000_0000): HEDGE_FLAG (proposed while hedging)
                               bit 30 (0x4000_0000): HAS_REFS_FLAG (contains ENTRY_REF)
                               bit 29 (0x2000_0000): HAS_CHANGES_FLAG (contains ENTRY_RECONFIGURE)
```

Followed by `count` items, each 25 bytes plus `payload_len`:

```text
Offset  Size         Field        Notes
0       4            origin       u32 NodeId
4       8            incarnation  u64
12      8            id           u64 ProposalId (or DataId.seq for ENTRY_REF; u64::MAX rejected)
20      1            kind         0=ENTRY_APP, 1=ENTRY_BARRIER, 2=ENTRY_RECONFIGURE, 3=ENTRY_REF
21      4            payload_len  u32 (must be 8 for ENTRY_REF)
25      payload_len  payload      App or Reconfigure bytes, empty for Barrier, or (len: u32, crc32c: u32) for ENTRY_REF (33 bytes total)
```

## Durable v4 (`QR`)

Each record in `Action::Persist::records` uses a 13-byte header (`HEADER_LEN = 13`):

```text
Offset    Size      Field       Notes
0         2         magic       b"QR" (0x51, 0x52)
2         1         version     4 (FORMAT_VERSION)
3         1         flags       bit 0: FLAG_HAS_EXT (0x01)
                                bits 4..7: CRITICAL_MASK (0xF0; must be 0)
4         4         crc32c      u32 Castagnoli CRC-32C over [0..4] ++ [8..]
                                (for flags == 0, [0..4] has precomputed CRC 0x61C2_C127)
8         1         kind        1, 3, 4, 5, 6, 7, 8 (kind 2 is rejected)
9         4         body_len    u32 byte length of body
13        body_len  body        Kind-specific body
13+body   opt       ext         Present when FLAG_HAS_EXT is set: ext_len: u16 + [u8; ext_len]
```

`crc32c` covers `magic`, `version`, `flags`, `kind`, `body_len`, `body`, and any `ext`, skipping only the 4-byte `crc32c` field at `[4..8]`.

### Durable record kinds

| `kind` | Variant | `body` layout | 2-segment `Frame` head |
|---|---|---|---|
| `1` | `Incarnation` | `incarnation: u64` (8 bytes) | single segment |
| `3` | `Reservation` | `through: u64` (8 bytes) | single segment |
| `4` | `Decided` | `slot: u64`, `priority: u64`, `key: ValueKey` (20 bytes), `val_len: u32`, `value: [u8; val_len]` | 53-byte head + `value` tail |
| `5` | `Compacted` | `through: u64`, `was_member: u8` (`0`/`1`), `state_len: u32`, `core_state: [u8; state_len]` | 26-byte head + `core_state` tail |
| `6` | `Recorder` | `slot: u64`, `step: u32`, `first: OptProposal`, `agg: SharedProposal`, `prev_agg: SharedProposal` | single segment |
| `7` | `Data` | `id: DataId` (20 bytes), `len: u32`, `bytes: [u8; len]` | 37-byte head + `bytes` tail |
| `8` | `Genesis` | `replica_id: u32`, `cluster_id: [u8; 16]`, `max_batch_bytes: u32`, `max_message_bytes: u32`, `leaders_len: u32`, `leaders: [u32; leaders_len]` | single segment |

In `KIND_RECORDER`:
- `OptProposal` uses `tag: u8` (`0 = NIL`, `1 = PRESENT` followed by `Proposal`).
- `SharedProposal` uses `tag: u8` (`0 = NIL`, `1 = PRESENT` followed by `Proposal`, `3 = SAME_AS_FIRST`, `4 = SAME_AS_AGG`); referencing an absent field fails with `DecodeError::BadTag`.

## CoreState v7

Snapshot metadata returned by `Replica::core_state` and consumed by `Replica::install_snapshot` and `Record::Compacted`:

```text
Offset  Size      Field        Notes
0       1         version      7
1       1         flags        bit 0: FLAG_HAS_EXT (0x01)
                               bits 4..7: CRITICAL_MASK (0xF0; must be 0)
2       16        cluster_id   Must match Config::cluster_id (raw 16-byte cluster id; except offline decode_for_recovery)
18      8         next         u64 first slot not covered by the snapshot (through + 1)
26      4         leaders_len  u32 count in 1..=1024 (must match configured members)
30      4*n       leaders      [u32; leaders_len] configured Config::leader_order NodeIds (unique permutation)
...     var       schedule     Encoded Schedule (see below)
...     var       dedup        Encoded Dedup (see below)
...     opt       ext          Present when FLAG_HAS_EXT is set: ext_len: u16 + [u8; ext_len]
len-4   4         crc32c       u32 Castagnoli CRC-32C over [0..len - 4]
```

Decoders verify the trailing 4-byte `crc32c` over `[0..len - 4]` before parsing any fields (`DecodeError::BadChecksum` on mismatch).

### `Schedule` encoding

```text
epoch: u64 | epoch_from: u64 | generation: u64 | streak: u32 | quiet_until: u64 | history_len: u32
history_len * (from: u64 | order_len: u32 | order: [u32; order_len])
```

Validation rejects `epoch == 0 && epoch_from > 0`, `generation < epoch`, `streak >= 8` (`ROTATE_AFTER`), `history_len == 0 || history_len > LAG + 1` (`1..=65`), `order_len == 0 || order_len > 1024`, unsorted `history`, or `!schedule.fits(next)`.

### `Dedup` encoding

```text
origins_len: u32
origins_len * (
    origin: u32 | incs_len: u32 (<= 4 = INCARNATIONS_KEPT) |
    incs_len * (incarnation: u64 | below: u64 | above_len: u32 | above: [u64; above_len])
)
```

Validation requires every `id` in `above` to satisfy `id > below && id != u64::MAX`.

## QWAL v1 (host multi-group WAL in `examples/kv-tokio`)

Segment files are named `wal-<seq:016>.seg`.
Each physical commit occupies `K >= 1` contiguous 512-byte (`SECTOR_SIZE`) sectors. Every written 512-byte sector starts with an 8-byte non-zero sector prefix (`SECTOR_HEADER_LEN = 8`), leaving 504 logical payload bytes (`SECTOR_PAYLOAD_LEN = 504`) per sector:

```text
Offset  Size  Field         Notes
0       4     sector_magic  b"QWS1" (0x51, 0x57, 0x53, 0x31; non-zero on every written sector)
4       4     sector_idx    u32 zero-based sector index (0 .. K - 1) within this physical commit
8       504   body_chunk    Slice of the physical commit logical stream
```

Because every written sector begins with `b"QWS1"`, an unwritten pre-allocated all-zero sector (`[0u8; 512]`) is strictly distinguishable from arbitrary all-zero user payloads. A coalesced group commit (`write_coalesced_no_gc` across `N > 1` shards) is always framed as ONE physical commit (`FLAG_COALESCED`), so an out-of-order sector tear before `fdatasync` can never leave a later valid commit after an unwritten sector.

### Commit header (`BATCH_HEADER_LEN = 40` bytes, start of logical stream)

```text
Offset  Size  Field           Notes
0       4     magic           b"QWAL" (0x51, 0x57, 0x41, 0x4C)
4       2     version         1 (WAL_VERSION)
6       2     flags           bit 0: FLAG_RELOCATION (0x01; GC relocation)
                              bit 1: FLAG_INTERNAL (0x02; internal metadata or removal marker)
                              bit 2: FLAG_RELOC_PARTIAL (0x04; uncommitted chunk of a multi-batch GC relocation)
                              bit 3: FLAG_COALESCED (0x08; coalesced physical commit carrying multiple shard sub-batches)
8       4     shard_id        u32 ShardId (u32::MAX when FLAG_COALESCED or FLAG_INTERNAL/FLAG_RELOCATION)
12      8     batch_id        u64 per-incarnation monotonic shard batch id (0 when FLAG_COALESCED)
20      4     group_count     u32 number of group blocks (or shard sub-batches when FLAG_COALESCED)
24      4     payload_len     u32 byte length of logical payload before trailer and sector padding
28      4     reserved        0
32      4     header_crc32c   u32 CRC-32C over header bytes [0..32]
36      4     payload_crc32c  u32 CRC-32C over logical payload ([40 .. 40 + payload_len])
```

### Group subheaders, coalesced sub-batches, and record frames (`payload`)

When `FLAG_COALESCED` is clear, `payload` holds `group_count` contiguous group blocks. When `FLAG_COALESCED` is set, `payload` holds `group_count` contiguous shard sub-batches, each starting with a 20-byte sub-batch header (`SUB_BATCH_HEADER_LEN = 20`):

```text
Offset  Size  Field        Notes
0       4     shard_id     u32 ShardId
4       8     batch_id     u64 per-incarnation monotonic shard batch id
12      2     sub_flags    u16 sub-batch flags (must not set FLAG_COALESCED)
14      2     reserved     0
16      4     group_count  u32 number of following group blocks for this shard
```

Each group block starts with a 24-byte subheader (`GROUP_SUBHEADER_LEN = 24`):

```text
Offset  Size  Field         Notes
0       8     group_id      u64 GroupId
8       8     persist_id    u64 replica PersistId (0 for tombstones or relocation)
16      1     replace       0 or 1 (non-zero replaces prior durable records for group_id)
17      1     removed       0 or 1 (non-zero records permanent group removal tombstone)
18      2     reserved      0
20      4     record_count  u32 number of Durable v4 frames in this group block
```

Each group subheader is followed by `record_count` length-prefixed frames (`[len: u32][frame_bytes: len bytes]`). After all blocks, the logical stream ends with a 4-byte non-zero trailer `b"LAWQ"` and `[0u8; padding_len]` rounding `40 + payload_len + 4` up to a multiple of `SECTOR_PAYLOAD_LEN` (504 bytes).

### Recovery, torn-tail, and `tombstones.bin` (`QTMB` v1) rules

On startup, `recover_dir` scans `wal-<seq:016>.seg` files in ascending `seq` order and loads `tombstones.bin`; `WalWriter` then unconditionally `sync_all()`s the active tail segment (and wipes any torn tail) before returning recovered pins or permitting segment rotation/GC:
- **Active tail vs. sealed segments.** Only the final segment (`is_tail == true`) may end in an incomplete or sector-reordered torn tail (`!has_valid_commit_after`, with either a truncated file, an unwritten all-zero 512-byte sector inside the physical commit, or `zero_run < trailer_physical_end`). Any bit-flip in a fully written commit — even with arbitrary all-zero payloads — has zero all-zero sectors and `zero_run >= trailer_physical_end`, so it always fails closed with `io::ErrorKind::InvalidData`. Any invalid commit in a sealed non-tail segment or followed by a valid commit also fails with `io::ErrorKind::InvalidData`.
- **`replace` and `removed`.** `replace = 1` discards earlier recovered records for that `group_id`; `removed = 1` clears the group's records and inserts a permanent tombstone.
- **Multi-batch GC relocations (`FLAG_RELOC_PARTIAL`).** When WAL GC splits a large group's relocated records across multiple batches, intermediate chunks set `FLAG_RELOC_PARTIAL | FLAG_RELOCATION` and are staged in `pending_reloc` during recovery; only the final committing batch (carrying `FLAG_RELOCATION` without `FLAG_RELOC_PARTIAL`) applies the staged records, so an interrupted relocation never partially overwrites live state.
- **`tombstones.bin` (`QTMB` v1).** Layout: `magic = b"QTMB"` (4B), `version = 1` (`u16`), `reserved = 0` (`u16`), `count` (`u32`), `group_ids` (`[u64; count]`), trailing `crc32c` (`u32`). Updated atomically via `tombstones.tmp` + `sync_all` + `rename` + `sync_dir` so segment GC never resurrects retired groups.

## `QMSN` multi-group snapshots (`examples/kv-tokio`)

Multi-group snapshots and split seeds wrap the per-group `GroupMeta` (`QRNG` v3) alongside the standard KV [`Snapshot`](../examples/kv-tokio/src/storage.rs) payload (`encode_group_snapshot_from_kv` / `decode_group_snapshot`):

```text
Offset      Size      Field       Notes
0           4         magic       b"QMSN" (0x51, 0x4D, 0x53, 0x4E)
4           4         meta_len    u32 byte length of the following QRNG v3 GroupMeta block
8           meta_len  meta        CRC-32C-protected QRNG v3 GroupMeta (see below)
8+meta_len  var       snapshot    [through: u64][core_len: u32][core: CoreState v7][revision: u64][count: u32][entries...][crc32: u32]
```

If `b"QMSN"` is absent, `decode_group_snapshot` falls back to decoding a bare `Snapshot` with `GroupMeta::default()`. Pre-compaction split seeds (`seed_kv.bin`) use `through = 0` and `core_len = 0` (non-empty `core` payloads are rejected), storing custom group `members` exclusively in the `QRNG` v3 `GroupMeta` header.

### `QRNG` v3 `GroupMeta` layout

```text
Offset  Size        Field             Notes
0       4           magic             b"QRNG" (0x51, 0x52, 0x4E, 0x47)
4       2           version           3 (RANGE_VERSION)
6       1           has_end           0 = unbounded upper end (None), non-zero = bounded end key
7       1           flags             bit 0 = FROZEN, bit 1 = MEMBERS, bit 2 = ABORTED_MERGES, bit 3 = STAGED_ABSORBS, bit 4 = SPLIT_SEEDS (other bits rejected)
8       4           start_len         u32 byte length of range.start
12      start_len   start             [u8; start_len] inclusive range lower bound
...     4           end_len           u32 byte length of range.end (0 when has_end == 0)
...     end_len     end               [u8; end_len] exclusive range upper bound
...     4           split_count       u32 count of completed_splits entries
...     var         completed_splits  [(child_id: u64, slot: u64, has_end: u8, start, end, member_count: u32, members: [u32]); split_count]
...     4           absorb_count      u32 count of absorbed_sources entries
...     16*a        absorbed_sources  [(source_group_id: u64, absorb_slot: u64); absorb_count]
...     16          frozen_for_merge  (target_group_id: u64, attempt_slot: u64) (present iff flags & 0x01 != 0)
...     4+4*m       members           [member_count: u32, [u32 NodeId; member_count]] (present iff flags & 0x02 != 0)
...     4+16*k      aborted_merges    [count: u32, [(source_id: u64, attempt_slot: u64); count]] (present iff flags & 0x04 != 0)
...     var         staged_absorbs    [count: u32, [(source: u64, attempt: u64, next_part: u32, range, entries); count]] (present iff flags & 0x08 != 0)
...     var         split_seeds       [count: u32, [(child_id: u64, seed_len: u32, seed_snapshot: [u8; seed_len]); count]] (present iff flags & 0x10 != 0; seed_snapshot uses `encode_snapshot(0, &[], &seed_kv)`)
len-4   4           crc32c            u32 Castagnoli CRC-32C over [0..len - 4]
```

### `QGEN` v1 genesis manifest (`genesis_manifest.bin`)

Written atomically on `--bootstrap` with `flags = 0` (`GENESIS_FLAG_IN_PROGRESS`) before creating initial groups so partial bootstrap crashes recover all `1..=initial_groups` cleanly, then atomically rewritten with `flags = 1` (`GENESIS_FLAG_COMPLETE`) once every initial group has persisted at least one WAL batch (unknown flag values are rejected with `InvalidData`):
`[magic = b"QGEN": 4B][version = 1: u16][flags: u16 (0=in_progress, 1=complete)][initial_groups: u64][crc32c: u32]` (20 bytes total).

## Single-group `records.log` (`QREC` trailer in `examples/kv-tokio`)

Single-group durable storage ([`examples/kv-tokio/src/storage.rs`](../examples/kv-tokio/src/storage.rs)) stores append-only length-prefixed frames ending in a 4-byte non-zero trailer `b"QREC"`:

```text
Offset   Size  Field         Notes
0        4     len           u32 little-endian record length
4        4     len_crc32     CRC-32 over len bytes [0..4]
8        4     record_crc32  CRC-32 over record bytes [12..12 + len]
12       len   record        Durable v4 frame bytes
12+len   4     trailer       b"QREC" (0x51, 0x52, 0x45, 0x43)
```

On load, `read_frames` distinguishes genuine corruption from a crash-induced torn tail: a frame failing `record_crc32` or missing `b"QREC"` is truncated as a torn tail only when its trailer bytes are all zero (`[0u8; 4]`) and either the file's non-zero extent stops before the end of the frame or an overlapping 512-byte zero sector has no valid `b"QREC"`-terminated frame after it. Any other mismatch fails startup with `io::ErrorKind::InvalidData`.
