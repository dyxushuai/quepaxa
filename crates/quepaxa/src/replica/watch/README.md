# watch

## Overview
Local disk-stall detection (`Disk`), forward acknowledgement/coalescing tracking (`Forwards`), and `Replica` suspicion, hedging, and step-aside hooks for `crates/quepaxa/src/replica/watch.rs`.

## Interface
- `[disk.rs:Health]`: `pub(super)` enum (`Idle`, `Writing`, `Stuck { since }`, `SharedStall { since }`) reporting local disk health against hedge delay `d`.
- `[disk.rs:Disk]`: `pub(super)` tracker for in-flight disk writes and smoothed persist latency (`issued`, `completed`, `decided_elsewhere`, `health`, `resumed`, `alone_at`).
- `[forwards.rs:Forwards]`: `pub(super)` owner of forward sequence numbers, per-entry `ForwardAckState`, time-ordered unacked index, and target-side `PeerAck` coalescing (`sent`, `acked`, `ack_delay`, `unacked_count`, `is_acked`, `oldest_unacked`, `forget`, `clear_entries`, `clear`, `due`, `due_resends`, `collect_resend_items`, `drop_unacked`, `mark_resent`, `ack_forward`, `flush_due_acks`, `next_ack_due`, `encode_resend`, `check_invariants`).
- `[replica.rs:Replica::target]`, `[replica.rs:Replica::aside_at]`, `[replica.rs:Replica::stepped_aside]`, `[replica.rs:Replica::check_aside]`, `[replica.rs:Replica::proposes_directly]`, `[replica.rs:Replica::leader_talking]`, `[replica.rs:Replica::suspect_target]`, `[replica.rs:Replica::heard_from]`, `[replica.rs:Replica::forward_coalesce]`, `[replica.rs:Replica::forward_flush_at]`, `[replica.rs:Replica::ack_every]`, `[replica.rs:Replica::ack_forward]`, `[replica.rs:Replica::took_forward]`, `[replica.rs:Replica::flush_due_forward_acks]`, `[replica.rs:Replica::forward_wait]`, `[replica.rs:Replica::send_forward]`, `[replica.rs:Replica::resend_forwards]`, `[replica.rs:Replica::silence_wait]`, `[replica.rs:Replica::late]`, `[replica.rs:Replica::lateness]`, `[replica.rs:Replica::earliest_silent_at]`, `[replica.rs:Replica::earliest_forwarded_late_at]`, `[replica.rs:Replica::earliest_forwarded_hedge_at]`, `[replica.rs:Replica::takeover_at]`, `[replica.rs:Replica::silent_at]`, `[replica.rs:Replica::hedge_at]`: `pub(in crate::replica)` `Replica` routing, ack, hedging, and takeover methods (`silent_at` and `hedge_at` under `#[cfg(any(test, debug_assertions))]`).

## Invariants
- `[disk.rs:Disk::completed]`: Excludes `slow_alone` completions (`Health::Stuck`, or `sample >= d` while `decided_elsewhere > at` outside `SharedStall`) from `UsualLatency::Smoothed` so disk degradation cannot disable stall detection; sets `resumed` when clearing `Health::SharedStall`.
- `[disk.rs:Disk::health]`, `[disk.rs:Disk::alone_at]`: `Disk::health` judges stalls against `max(d, 4 * usual)` from `max(oldest, wrote)` and distinguishes `Stuck` from `SharedStall` by whether `decided_elsewhere > oldest.after(4 * usual)`; `Disk::alone_at` waits `max(wait, 4 * usual)` from `oldest` directly whenever `decided_elsewhere > oldest`.
- `[forwards.rs:Forwards::acked]`: Only processes acks matching `u.to == from`, raises `ack_delay` immediately on slower samples, and decays by 1/8 only on unresent (`u.resends == 0`) forwards.
- `[forwards.rs:Forwards::ack_forward]`: Drops coalesced ack queues and returns `None` while `aside.is_aside()`.
- `[forwards.rs:Forwards::check_invariants]`: Enforces `E4` (`unacked_by_time` equals `Unacked` entries in `Forwards::entries`, and `Forwards::entries` matches `Entries::forwarded`).
- `[replica.rs:Replica::earliest_forwarded_hedge_at]`: Matches brute-force `hedge_at` scan in O(log P) (checked under `debug_assertions` when `forwarded_len() <= 64`).

## Side Effects
- `[disk.rs:Disk]`, `[forwards.rs:Forwards]`: Mutate in-flight write queues, smoothed latencies, forward ack tracking, and per-peer coalescing state.
- `[replica.rs:Replica::check_aside]`, `[replica.rs:Replica::suspect_target]`: Mutate `Replica.watch`, `Replica.entries`, and `Replica.metrics`.
- `[replica.rs:Replica::ack_forward]`, `[replica.rs:Replica::took_forward]`, `[replica.rs:Replica::flush_due_forward_acks]`, `[replica.rs:Replica::send_forward]`, `[replica.rs:Replica::resend_forwards]`: Enqueue `Body::ForwardAck` and `Body::Forward` network messages and update `Replica.metrics`.

## Verification
- Run: `cargo test -p quepaxa`
