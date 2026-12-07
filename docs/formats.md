# QuePaxa 1.0 binary formats

All multi-byte integer fields in **Wire v4**, **Durable v4**, **CoreState v6**, and **QWAL v1** are little-endian.
This reference describes the exact layouts implemented in the workspace:

- Wire v4 and batch framing: [`crates/quepaxa/src/codec.rs`](../crates/quepaxa/src/codec.rs), [`crates/quepaxa/src/codec/io.rs`](../crates/quepaxa/src/codec/io.rs), [`crates/quepaxa/src/batch.rs`](../crates/quepaxa/src/batch.rs), [`crates/quepaxa/src/batch/wire.rs`](../crates/quepaxa/src/batch/wire.rs)
- Durable v4: [`crates/quepaxa/src/durable.rs`](../crates/quepaxa/src/durable.rs)
- CoreState v6: [`crates/quepaxa/src/core_state.rs`](../crates/quepaxa/src/core_state.rs), [`crates/quepaxa/src/schedule.rs`](../crates/quepaxa/src/schedule.rs), [`crates/quepaxa/src/dedup.rs`](../crates/quepaxa/src/dedup.rs)
- Golden compatibility fixtures: [`crates/quepaxa/tests/compat_v1.rs`](../crates/quepaxa/tests/compat_v1.rs)
- Host WAL (`QWAL` v1): [`examples/kv-tokio/src/wal/format.rs`](../examples/kv-tokio/src/wal/format.rs)

Host network framing (`QXTP` 8-byte preface and `PeerFrame` envelopes) is documented in [docs/transport.md](transport.md).

## Wire v4 (`QP`)

### Packet header (`HEADER_LEN = 38` bytes)

```text
Offset  Size  Field         Notes
0       2     magic         b"QP" (0x51, 0x50)
2       1     version       4 (WIRE_VERSION)
3       1     flags         bit 0: FLAG_BROADCAST (0x01)
                            bit 1: FLAG_HAS_EXT (0x02)
                            bits 2..3: OutboundClass (0=Consensus, 1=Control, 2=Bulk, 3->Consensus)
                            bits 4..7: CRITICAL_MASK (0xF0; must be 0, else DecodeError::BadTag)
4       16    cluster_id    16-byte cluster id with any custom leader_order folded in
20      4     from          u32 sender NodeId
24      4     to            u32 destination NodeId (must be 0xFFFF_FFFF when FLAG_BROADCAST is set)
28      8     commit_index  u64 sender held commit index
36      2     msg_count     u16 sub-message count in 1..=256 (MAX_BATCH_MESSAGES = 256)
```

When `flags & FLAG_HAS_EXT != 0`, a header extension immediately follows at offset 38:

```text
Offset  Size     Field       Notes
38      2        ext_len     u16 byte length
40      ext_len  ext_bytes   Skipped by v4 decoders; must fit in remaining packet bytes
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
- Single-message `RecordRequest` and `Data` frames larger than `COALESCE_MAX_FRAME_BYTES` (`1024`) emit a 2-segment `Frame { head, tail }` sharing payload `Bytes` without copying. Small single-message frames (`<= 1024` bytes, `tail.is_empty()`, no `FLAG_HAS_EXT`) coalesce per `(to, OutboundClass)` at flush time up to `min(max_message_bytes, 65536)` bytes and `256` sub-messages.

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
| `2` | `RecordReply` | `Consensus` | `slot: u64`, `req_step: u32`, `step: u32`, `first: WireProposal`, `prev_agg: WireProposal` |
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
8         1         kind        1, 3, 4, 5, 6, 7 (kind 2 is rejected)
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
| `5` | `Compacted` | `through: u64`, `state_len: u32`, `core_state: [u8; state_len]` | 25-byte head + `core_state` tail |
| `6` | `Recorder` | `slot: u64`, `step: u32`, `first: OptProposal`, `agg: SharedProposal`, `prev_agg: SharedProposal` | single segment |
| `7` | `Data` | `id: DataId` (20 bytes), `len: u32`, `bytes: [u8; len]` | 37-byte head + `bytes` tail |

In `KIND_RECORDER`:
- `OptProposal` uses `tag: u8` (`0 = NIL`, `1 = PRESENT` followed by `Proposal`).
- `SharedProposal` uses `tag: u8` (`0 = NIL`, `1 = PRESENT` followed by `Proposal`, `3 = SAME_AS_FIRST`, `4 = SAME_AS_AGG`); referencing an absent field fails with `DecodeError::BadTag`.

## CoreState v6

Snapshot metadata returned by `Replica::core_state` and consumed by `Replica::install_snapshot` and `Record::Compacted`:

```text
Offset  Size      Field        Notes
0       1         version      6
1       1         flags        bit 0: FLAG_HAS_EXT (0x01)
                               bits 4..7: CRITICAL_MASK (0xF0; must be 0)
2       16        cluster_id   Must match wire_cluster_id (except offline decode_for_recovery)
18      8         next         u64 first slot not covered by the snapshot (through + 1)
26      4         leaders_len  u32 count in 1..=1024 (must match configured members)
30      4*n       leaders      [u32; leaders_len] configured Config::leader_order NodeIds (unique permutation)
...     var       schedule     Encoded Schedule (see below)
...     var       dedup        Encoded Dedup (see below)
...     opt       ext          Present when FLAG_HAS_EXT is set: ext_len: u16 + [u8; ext_len]
```

### `Schedule` encoding

```text
epoch: u64 | epoch_from: u64 | generation: u64 | streak: u32 | quiet_until: u64 | history_len: u32
history_len * (from: u64 | order_len: u32 | order: [u32; order_len])
```

Validation requires `generation >= epoch`, `streak < 8` (`ROTATE_AFTER`), `1 <= order_len <= 1024`, non-empty sorted `history`, and `schedule.fits(next)`.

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
Each batch starts on a 512-byte (`SECTOR_SIZE`) boundary and is zero-padded to a multiple of 512 bytes.

### Batch header (`BATCH_HEADER_LEN = 40` bytes)

```text
Offset  Size  Field           Notes
0       4     magic           b"QWAL" (0x51, 0x57, 0x41, 0x4C)
4       2     version         1 (WAL_VERSION)
6       2     flags           bit 0: FLAG_RELOCATION (0x01; GC relocation)
                              bit 1: FLAG_INTERNAL (0x02; internal metadata or removal marker)
8       4     shard_id        u32 ShardId
12      8     batch_id        u64 monotonic shard batch id
20      4     group_count     u32 number of group blocks in payload
24      4     payload_len     u32 byte length of payload before sector zero-padding
28      4     reserved        0
32      4     header_crc32c   u32 CRC-32C over bytes [0..32]
36      4     payload_crc32c  u32 CRC-32C over payload ([40 .. 40 + payload_len])
```

### Group subheaders and record frames (`payload`)

`payload` holds `group_count` contiguous group blocks, each starting with a 24-byte subheader (`GROUP_SUBHEADER_LEN = 24`):

```text
Offset  Size  Field         Notes
0       8     group_id      u64 GroupId
8       8     persist_id    u64 replica PersistId (0 for tombstones or relocation)
16      1     replace       0 or 1 (non-zero replaces prior durable records for group_id)
17      1     removed       0 or 1 (non-zero records permanent group removal tombstone)
18      2     reserved      0
20      4     record_count  u32 number of Durable v4 frames in this group block
```

Each group subheader is followed by `record_count` length-prefixed frames (`[len: u32][frame_bytes: len bytes]`) and `[0u8; padding_len]` rounding `40 + payload_len` up to the next 512-byte sector boundary.

### Recovery and torn-tail rules

On startup, `recover_dir` and `scan_segment_bytes` scan segments in ascending `seq` order:
- A batch with invalid magic, version, `header_crc32c`, or `payload_crc32c` is treated as a torn tail only when no non-zero bytes appear past its end in the segment (`zero_run < pos + BATCH_HEADER_LEN` or `zero_run < pos + 40 + payload_len`); otherwise recovery fails with `io::ErrorKind::InvalidData`.
- `replace = 1` discards earlier recovered records for that `group_id`; `removed = 1` clears the group's records and inserts a tombstone.
