# Verification

How `quepaxa`'s correctness is checked, and how to keep that checking strong as the code
changes. The protocol is the paper's (QuePaxa, SOSP'23); the invariants below are its
lemmas, checked on the real code — there is no second model to drift from it.

## Layers

| Layer | Where | Checks | Runs |
|---|---|---|---|
| Unit and property tests | `crates/quepaxa/src/**` (`#[cfg(test)]`), `crates/quepaxa/tests/` | Alg. 3/4 worked examples, recorder invariants R1–R6, ordering, codec round-trips and golden bytes, API contracts, adversarial member messages | every PR |
| Single-slot simulation | `crates/quepaxa/src/slot_sim.rs` | G1–G5 on proposer/recorder state after every event under loss, duplication, reordering, partitions | every PR |
| Replica simulation | `crates/quepaxa-sim` (`tests/replica_sim.rs`) | agreement, validity, at-most-once, ordered commits, KV linearizability, convergence after heal (`emitted_index == commit_index` on every live replica), and **G1/G3/G4/G5 on every replica's recorder state plus G6a/G6b content custody on every replica's simulated disk after every event**; mixed `inline_batch_bytes` (`64`, `256`, `u32::MAX`) per replica per seed and large-command workloads; crash-restart losing unsynced or torn writes; snapshots; membership changes (a third of them only reorder the leaders, the others grow, shrink or keep the cluster: from one member to every replica, with faults and the progress bound sized to the members in force and G4's majority to each slot's own members) and retirement; leader placement moving the leader while membership changes, crashes, loss and partitions go on; **no timer storm** (a timer that fires and leaves its deadline due with nothing changed); **progress under faults**: while a majority is alive, connected and on working disks, its writes commit within a bound (`SimConfig::progress_bound_ms`, 4 s), checked by a hostile configuration with a 6 s fault phase (the plain hostile runs fault for 3 s, shorter than the bound) | every PR (40 seeds; membership 120, placement 60), nightly (100k seeds, 16 shards) |
| Placement across regions | `crates/quepaxa-sim/tests/placement.rs` | five regions with real round trips: the leader moves from ap-ne to us-east exactly once and stays; it follows writes that shift for good; a leader with a slow disk, demoted by rotation, is placed back at most once | every PR (release, 1 seed), nightly (10 seeds) |
| WAN recovery | `crates/quepaxa-sim` (`tests/leader_loss.rs`) | five regions with WAN round trips: losing the leader (farthest from a majority, or nearest) stalls the others under 1.5 s with p99 under 2.5 s, and a healthy far leader is not hedged around (under 1% of writes) | every PR (1 seed each), nightly (100 seeds) |
| Disk faults | `crates/quepaxa-sim` (`tests/disk_faults.rs`) | three replicas on a LAN whose disks stop or slow down for a while: a stalled follower disk is not waited for, a stalled leader disk delays writes less than the stall (the leader steps aside), and no replica steps aside when every disk is stuck, writes resume right after a shared disk's stall (followers do not hedge through it), and a sudden shared slowdown sets off no hedge storm | every PR (1 seed each), nightly (100 seeds) |
| Disk health proof | `verification/verus/disk_health.rs` (Verus): port of `crates/quepaxa/src/replica/disk.rs`, with the hold in `late_at` and the step-aside latch of `check_aside` (`watch.rs`) | for every sequence of writes issued, writes completed and decisions elsewhere, at any moment: the disk is stuck exactly when a write is in flight, has been for δ (at least four usual write times), and no write completed meanwhile; in a shared stall exactly when, besides, no decision arrived after the oldest write in flight was due; an entry is held without a wake-up time only during a shared stall at that moment (never on a forecast), time alone never ends one, and the completion that does records it so every entry has a wake-up time again; that wake-up time is δ after the forward or, once the target has decided a slot itself since, 4δ after its last decision for an acknowledged forward and after the forward otherwise, and never more than 4 · `hedge_max` after the forward; stepping aside and back alternate, and it steps aside only while the disk is stuck alone and its oldest write waited long enough. Eight seeded bugs must fail it (stuck counted from the oldest write's issue, a shared stall despite a decision, a hold on a forecast, a resumption not recorded, stepping aside twice, a busy target's lateness counted from the forward, progress counted for an unacknowledged forward, no hard bound) | nightly |
| Retirement proof | `verification/verus/retirement.rs` (Verus): port of `crates/quepaxa/src/replica/retire.rs` (`Retirement`, `removal`, `check_retired`) | for every sequence of progress reports, checks, barriers taken (fresh ids), own commits and fencing, with epochs that never go back: the phase for the latest epoch (`Idle` < `Draining` < `Confirmed` < `Retired`) never goes back except by fencing; retirements are reported once each, for ever larger epochs, and once retired from the latest epoch nothing is submitted or reported until a later one; a barrier is asked for only while removed, with none in flight; a replica retires from an epoch only when it is the latest, excludes it, and a barrier taken while removed from it has committed. Five seeded bugs must fail it (the retirement forgotten, a second barrier in flight, retired although added back, an older barrier retiring from a later epoch, confirmed by another commit) | nightly |
| Entries proof | `verification/verus/entries.rs` (Verus): port of `crates/quepaxa/src/replica/entries.rs`, `entries/back.rs` and `entries/batches.rs` (`Entries`, every transition) | for every sequence of transitions, with fresh own ids and at most 2^32 entries held at a call: **E1** every own entry is in the place its `At` names (handed on at the time it records), and unless marked `copied` that place holds exactly one copy and no other place but a batch in a slot holds one; **E2** own records leave only through `resolved`, `installed_snapshot` (exactly those the snapshot committed) and `fence`, which return them, and none is awaited once committed; **E3** every entry held stays held, is committed, or is handed out by `route`; **E4** `unslotted`, `foreign` and `changes` match the queues and batches, and a batch out of a slot with nothing left to commit is due to be pruned; **E5** after `route` nothing is pending unless the replica proposes directly; `proposable` is true exactly when a batch waits for a slot or `cut` has entries to take; a lost slot hands back only entries not in dedup, and, for a batch handed on when stepping aside, no other member's entry (#187 D2); losing the lead keeps every batch in a slot and only those; stepping aside leaves nothing relayed, no batch waiting for a slot, and every batch marked handed on. Nine seeded bugs must fail it (`start` forgetting `unslotted`, `route` skipping the forwarded insert, `suspect` dropping its last entry, losing the lead taking slotted batches, stepping aside leaving `relayed`, a lost slot skipping the dedup check, `received` forgetting `foreign`, a lost slot ignoring that its batch was handed on, stepping aside not marking a batch handed on) | nightly |
| Recovery proof | `verification/verus/recovery.rs` (Verus): port of `crates/quepaxa/src/replica/recovery.rs` (`Phase`, `CatchUp`, `Reservation`), with `read_catch_up_from` and the lines of `start`, `send_requests`, `apply`, `fire_timers` and `checkpoint` that use them, the gate taken at its proved contract | for every sequence of starts, requests, writes becoming durable, releases, checkpoints and crashes: a restarted replica never proposes at the top priority in a slot at or below a reservation it made durable before the crash, nor where a top-priority request of an earlier incarnation left it, and the largest reservation on disk never goes down; a recovered reservation through `u64::MAX` is rejected, not saturated; the phase goes `Recovering`, `Live`, `Fenced` and never back, leaving `Recovering` only once a majority of the members (counting this replica) answered or nobody is there to ask; a due catch-up retry asks a peer exactly while the replica is behind one or, outside the membership, below its read mark (the most advanced peer, or the answerer with the highest mark), and only the page from the peer asked ends a request. Thirteen seeded bugs must fail it (leading below the reservation, a restart ignoring it, a recovered reservation saturated, a top-priority request not held, the reservation taken as durable at once, a checkpoint dropping it, recovered on any answer, a fence undone by a probe, a probe forgetting its answers, catching up stopping one slot below the mark or asking a lower mark, the timer ignoring the read mark, a page from another peer moving the request) | nightly |
| Model checking | `crates/quepaxa-sim/src/model.rs` (`tests/model_check.rs`) | every schedule within *k* deviations from a fair default (reorder, loss, duplication, early timer, partition) plus crash-restarts losing any suffix of the write in progress, with client retries: the same invariants (including G6a/G6b content custody) in every state, no timer storm, every client write and read served (`emitted_index == commit_index` on every live replica) once nothing is left to run, liveness after the partition heals. Scenarios with message delays reach the liveness mechanisms on the real replica: followers suspecting a leader gone silent and handing writes to its deputy (with a read meanwhile), a leader whose disk is slower than every timeout stepping aside, a slow leader hedged around, batch-reference dissemination with a lost `Data` to one recorder followed by origin crash (fetch rotation) and a requester crash while a recorder holds a parked request, a spare replacing a member under a crash or a partition, the cluster grown by a spare (3 to 4) or shrunk (3 to 2) during a write under a crash or a partition (every epoch applied is exactly the members a change asked for), an order-only change during a write, and two rival changes from the same configuration (only the first decided applies), with every replica applying the same epochs | every PR (exhaustive), nightly (+1 deviation, exhaustive) |
| Independent models | `verification/tla/` (TLA+, TLC) | `QuePaxa.tla`: one slot of the paper's algorithms written apart from the Rust code, Agreement and Validity over random behaviours with loss and reordering. `Membership.tla`: changes across slots, crash-recovery and retirement, **exhaustively** for 4 replicas and 3 slots, in two configurations (a change removing two of three members; a change to three members; 7.6M states each), and for order changes in a third (three replicas: a change to the same members, which only reorders them, a change dropping one, and leader rotations counted from slots not led by their leader, all advancing the generation): every replica that may drive a slot computes its true members (the window rule), and no decided slot is lost when removed replicas retire, even with a minority of every member set from the slot on down as well (both proved below). `Reads.tla`: linearizable reads on top of it (recorder registers in memory and on disk, register removal, compaction, quorum read rounds): a ready read reflects every slot decided before it was requested, exhaustively with fixed membership (6.6M states) and simulated across membership changes. Changes carry the generation they were computed from, and every installed change was computed after every order change (installed change or rotation) before its slot (`FreshInstalls`). `Entries.tla`: where entries wait until they commit (#187), across replicas: one origin's entries in pending, relayed, its forwarded record, local batches in slots and a lossy network, handed on by role (leader, deputy, stepped aside), hedged (`late`), taken back on suspicion, handed back when a slot is lost (#185, and none of other members' from a batch handed on, #224), on stepping aside and on the one leader handover, with the copies the code makes (D2's own half, D3) allowed; **exhaustively** for three replicas and one entry with two lost or contended slots, one lost forward, a step aside and a handover (2.0M states, liveness included): applied at most once (`AtMostOnce`), never held nowhere (`NoSilentLoss`), what the origin handed on held past its forwarded record unless a forward was lost (`HeldDownstream`: the origin's hedge would mask any other replica dropping it), and committed under weak fairness (`AtLeastOnce`). `Content.tla`: batch content behind references (#172, `docs/design/batch-ids.md`; a model of the design ahead of the code): origins disseminate `Data` that any member may miss, proposers propose only content they hold (rule P), recorders record only while they hold it and write its `Data` records ahead of the `Recorder` one (rule R), learning, compaction, eviction of unpinned content (pins until compaction, DEV-4), fetch from live members with `Compacted` for a slot below their floor (DEV-3), crashes that keep only the disk, and a minority stopped for good; **exhaustively** for three replicas, two batches and two slots with two crashes and one replica stopped (5.2M states, liveness included): every decided slot's content is durable, or below the floor, at a majority (`DecidedContentDurable`, G6b), and eventually held or compacted at every replica still running under weak fairness of learning and fetching (`ContentSpreads`). Twenty-three seeded bugs (two protocol, eight membership, seven read, four entries, two content) must be found, among them a rotation and a reorder that keep the generation, a lost slot dropping other members' entries from a batch not handed on, a record without its content and an eviction of content a register holds | nightly (~45 min) |
| Trace validation | `verification/tla/QuePaxaTrace.tla`, `MembershipTrace.tla`, `ContentTrace.tla`, `ReadsTrace.tla`, `EntriesTrace.tla`, `traces.sh`; logs from `crates/quepaxa/src/slot_sim.rs` and `crates/quepaxa/src/replica/tla_traces/` | **QuePaxa**: the real `Register` and `SlotProposer` under a hostile network (3 or 5 recorders, 2 or 3 proposers, 30 traces), with a planted deviation (phase 0 adopting the first reply) rejected. **Membership**: real `Replica` executions across cluster grow/shrink/reorder, leader rotations, durable log persistence, crash-recovery, and retirement (`membership-*.tla`, 6 traces; checking `ViewAgree`, `FreshInstalls`, and `RecoverableFast`), with 3 planted-deviation canaries (non-member deciding, early retirement without new-epoch majority durable progress, window wider than `LAG`) rejected. **Content**: real `Replica` executions covering batch-reference `Data` dissemination, follower-forwarded rule P proposals, rule R `Data`-before-`Recorder` durable writes, `Decide`, `Learn`, unpinned eviction, `Fetch` / `Compacted` recovery, compaction checkpoints, and crash/stop faults (`content-*.tla`, 6 traces; checking `DecidedContentDurable`), with 5 planted-deviation canaries (record without content, `Data` persisted after `Recorder`, evicting pinned content, rule P violated on propose, checkpoint dropping live content) rejected. **Reads**: real `Replica` executions with voting members and permanent non-voting observers reading across writes, membership changes, leader rotations, durable register persistence/removal, compaction, crash-recovery, and retirement (`reads-*.tla`, 6 traces; checking `ReadSafe`, `MarkOrder`, and `ObserverNoRegisters`), with 4 planted-deviation canaries (ready before `K`, ready without a majority, observer recording registers, dropping an undurable register) rejected. **Entries**: real `Replica` executions covering entry submission, forwarding, drops, v0.10 forward resends, `Late` hedges, target suspicion/recovery (`Suspect`/`Hear`), disk-stall `StepAside`/`Back`, contended slots, losing-slot handbacks (`D2`), and leader handover (`D3`) (`entries-*.tla`, 6 traces; checking `AtMostOnce`, `NoSilentLoss`, and `HeldDownstream`), with 4 planted-deviation canaries (silent loss, double apply, dropped forward omitted from `lost`, stepped-aside losing batch re-queuing foreign entry) rejected | nightly; its canary every PR |
| **Safety proofs** | `verification/tla/QuePaxaProof.tla` (inductive invariant), `QuePaxaSafety.tla`, `QuePaxaRecordStep.tla`, `QuePaxaInductive.tla`; `MembershipProof.tla`, `MembershipRecover.tla`, `ReadsLemmas.tla`, `ReadsProof.tla`, `ContentProof.tla` (TLAPS) | `QuePaxa.tla` never decides two values (G1), for **any** number of recorders and proposers, every step bound (so any number of rounds) and any message loss, duplication and reordering: the invariant holds initially and after every step, and implies Agreement (1,927 obligations, all machine-checked). TLC also checks the invariant on reachable states and evaluates the proof's assumptions on the model's constants. `Membership.tla`'s window rule (`ViewAgree`), `FreshInstalls` and retirement (`Recoverable`), for any number of replicas, slots, members and changes and any `LAG` ≥ 1. `Reads.tla`'s `ReadSafe` and `ObserverNoRegisters` (plus `ViewAgree`, `FreshInstalls`, and `Recoverable` via refinement), for any number of replicas (voters and observers), slots, `LAG` ≥ 1, membership changes, leader rotations, crashes, compaction, and retirements (873 obligations). `Content.tla`'s `DecidedContentDurable`, for any number of replicas, batches, values, slots, crashes and stopped replicas (262 obligations) | proofs nightly (~4 min), invariant with the TLA+ models |
| Bounded proof | `#[cfg(kani)]` harnesses in `crates/quepaxa/src/recorder.rs` (Kani) | recorder invariants R1–R6 for one `record` from **every** register state, step and value, payload bytes included (the property test samples steps 4–11 and cannot see payloads, which equality ignores), plus `would_change(s, v) == record(s, v)` for rule R's guard; a seeded bug (`verification/kani-canary.patch`) must fail it | nightly |
| Code-level proof | `verification/verus/` (Verus): ports of `crates/quepaxa/src/replica/gate.rs`, `crates/quepaxa/src/dedup.rs`, `crates/quepaxa/src/schedule.rs` and `crates/quepaxa/src/placement_policy.rs` | **gate**: persist-before-send for every sequence of calls the replica makes, fencing included: no send or effect leaves before the writes it depends on are durable, every `Persist`'s `then` waits only on that persist, and the `Persist`s carry exactly the records written (appended, or replaced by a checkpoint). **dedup**: for any reachable state, an entry is *covered* when its id is in its incarnation's window, or its incarnation is older than every one kept once four are; `first_time` is true exactly when the entry was not covered, covers it, and nothing covered is ever uncovered, so each entry is applied at most once; `contains` answers whether it is covered. **schedule** (the window rule in code): feeding decided slot *s* (`observe`, then its `reconfigure`s) never changes the order of a slot in [*s*, *s* + `LAG`), and every slot has a non-empty order; the generation never decreases and advances with every new order, so a change carrying an older one installs nothing. **placement** (leader placement's state machine), for every sequence of order changes, restarts, probe rounds and moves: a member returned to put first is never excluded, and one explored or exploited not demoted within four holds; a measurement counts only if its samples span the sustained period and are not stale, the same rule for the leader and its candidates, and the leader's samples all come from its current tenure; exploring returns only a tied member not measured, exploiting only once every tied member is, outside a hold, and a member's measurement changes only while it leads, so it is not tried again until stale; a move stays pending, with nothing proposed, until it resolves, then placement is idle; a restart starts the tenure at the given time. Twenty-six seeded bugs must fail them (gate: a reply before its own writes are durable, work parked behind the oldest persist, one persist too many released, a persist without its records, a checkpoint appended; dedup: an evicted incarnation re-applied, an id below the window re-applied, the window skipping an id, `contains` forgetting evictions; schedule: a rotation or a membership change taking effect one slot early, pruning an order the window still uses, a stale change applied, a rotation or a change not counted, a change installed in a slot that counted a rotation; placement: an excluded member placed first, a demoted member explored, the leader measured by its span alone, a measured member explored, exploiting or moving within a hold, samples kept from a past tenure, a move never resolved or dropped by an untrack, a restart keeping the old tenure) | nightly |
| Fuzzing | bolero targets in `crates/quepaxa/src` | decoding of messages (`Data`, `Fetch` and `Entries` content included), batches (`ENTRY_REF` items), durable records (`KIND_DATA`), core state | corpus replay every PR, 20 min/target nightly |
| Unsafe code | `crates/quepaxa-ffi` | Miri; ASan/UBSan on the C smoke test; the C ABI's threading rules under Miri's race detector: a handle moved to another thread, handles used on two threads at once, `qpx_last_error` per thread | every PR |
| Runtime threads | `examples/kv-tokio/src/node/shuttle_tests.rs` (shuttle, `--features shuttle`) | the reference runtime's event loop and writer thread (`Written`, the jobs queue, the event-queue wake-up): every interleaving of the handoff alone: a flush waiting for the disk is woken (condvar), the event loop is woken by the writer whether or not its event queue is full, persists are reported once and in order (two persists, nightly), and a failed append stops the writer and releases a flush waiting after it; concurrent snapshot saves keep the newest; sampled schedules of a whole node commit every write in order, or fence it after a storage failure | every PR (DFS with one persist, two for the failed append; PCT 2,000 schedules), nightly (DFS with two persists) |
| Runtime network | `examples/kv-tokio/src/turmoil_tests.rs` (turmoil) | peer links and client pipelines over a simulated network and clock: a held link is redialed within the stall limit plus the backoff, frames flow within a second of a partition healing, a 16 MiB frame on a slow but draining link is not cut off, and a client that stops reading is bounded to `MAX_PIPELINE` plus two requests and answered in order | every PR |
| Mutation testing | `.cargo/mutants.toml`, `verification/mutants-check.sh` | test strength over the whole workspace; fails on any missed mutant not in `verification/mutants-accepted.txt` | weekly |
| **Seeded-bug canaries** | `verification/` | each known class of bug is still caught by the check meant to catch it | every PR |

The invariants (`crates/quepaxa-sim/src/invariants.rs`, from `Replica::inspect` under the
test-only `model` feature):

- **G1 agreement** — a slot is only ever decided to one value.
- **G3 value lock** — after a round-*r* decision of *v*, every value stored at step ≥ 4(*r*+1) is *v*.
- **G4 fast-path lock** — a majority holding the leader's top-priority proposal first at step 4 fixes the decision.
- **G5 unique H** — at most one value ever carries the leader priority per slot.
- **G6 content custody** (`crates/quepaxa-sim/src/custody.rs`, over durable disk records only) — **(a)** replaying a replica's disk in order, every `Recorder` record's references appear in `Data` records earlier on that disk with matching length and CRC-32C; **(b)** every decided slot has its referenced content in durable `Data` records, or is below the durable floor, at a majority of the slot's members.

Evidence accumulates across steps; a crash forgets only what the crashed replica's
volatile state showed (its replies wait for durability, so that state never had an effect).

## When it runs

Two lanes, so day-to-day changes merge fast and the expensive checks run where they count:

- **Every PR and push** (CI, fast lane): `scripts/check.sh`, the same commands CI's fast
  jobs run: fmt, clippy, docs, unit and property tests, the model checker, placement,
  shuttle, `no_std` and `cargo deny`, plus a 3-seed scenario smoke (`scenarios-smoke`) across
  `placement`, `disk_faults`, and `leader_loss`. Rows above marked "every PR" outside this
  list run in the release check instead.
- **Before a release** (the release check): `scripts/check.sh release X.Y.Z` pushes
  `origin/main` as `release/X.Y.Z` and dispatches both workflows on it: CI's heavy lane
  (MSRV, the C ABI, Miri, tier-1 platforms, wasm, Android, iOS, semver, the canaries) and
  the nightly workflow (with `simulation` capped at `max-parallel: 8` so PR checks keep
  runner slots, and 8-shard `mutants-diff` testing mutations in the diff since the last
  release tag; pass `full_mutants=true` to run all 24 full-crate shards by hand).
  `scripts/check.sh tag X.Y.Z` tags that commit only when both runs passed on it. Full
  24-shard `mutants` (`max-parallel: 12`) runs on the weekly `schedule` (`0 3 * * 0`).

## Running it locally

```sh
scripts/check.sh                                                # the fast lane, as CI runs it
cargo nextest run --release -p quepaxa-sim --test model_check   # model checking (release)
QPX_SIM_SEEDS=100000 cargo nextest run --release -p quepaxa-sim --test replica_sim   # all cores; QPX_SIM_SHARD=i/n for a slice
QPX_MODEL_EXTRA_DEVIATIONS=1 cargo nextest run --release -p quepaxa-sim --test model_check
QPX_SIM_SEEDS=100 cargo nextest run --release -p quepaxa-sim --test leader_loss --test disk_faults
verification/canaries.sh [name]                                 # seeded bugs
TLA_SECONDS=120 verification/tla/run.sh                          # TLA+ models, their seeded bugs, trace validation (Java or Docker)
verification/tla/prove.sh                                        # TLAPS safety proof (fetches tlapm 1.6; Docker off Linux x86_64)
verification/tla/traces.sh                                       # trace validation (QuePaxa, Membership, Content, Reads, Entries + planted deviations)
cargo kani -p quepaxa                                            # bounded proofs (cargo install --locked kani-verifier; cargo kani setup)
verification/verus/prove.sh                                      # Verus proofs of the durability gate, dedup, the leader schedule, placement, retirement, the entries and recovery, and their seeded bugs (fetches Verus; Linux x86_64)
cargo mutants -p quepaxa -f crates/quepaxa/src/dedup.rs          # mutants of one file (whole workspace tested)
cargo +nightly bolero test -p quepaxa 'codec::tests::decode_never_panics_on_arbitrary_input' --target x86_64-unknown-linux-gnu -T 60s
```

Wrap the heavy ones in `scripts/heavy` (one lock per machine) when sessions share it.
A simulator failure prints its seed; a model-checking failure prints the schedule (set
`QPX_MODEL_REPLAY=1` to replay it step by step).

## Keeping it strong

Verification decays silently: an oracle gets weaker, a scenario stops reaching the code
that matters, and every test stays green. The canaries make that loud.

- `verification/canaries/*.patch` each plant one known bug; `verification/canaries.tsv`
  names the check that must catch it and the expected failure. `verification/canaries.sh`
  fails if a canary is **missed** (verification got weaker) or **stale** (the patch no
  longer applies because the code moved — refresh it against the new code).
- When you fix a correctness bug, add a canary that re-introduces it.
- When you add protocol logic, add or extend an invariant, then a canary proving the
  invariant catches a broken version.
- Mutation testing ratchets: a missed mutant fails the release check unless
  `verification/mutants-accepted.txt` lists it with the reason it cannot or need not be
  killed (equivalent, liveness or performance only). Prefer a test; shrink the list when
  you can.
- A TLAPS module that states a theorem or lemma must be listed in `verification/tla/prove.sh`,
  which refuses to run otherwise, so a new proof cannot go unchecked.
- When you change an oracle, run the canaries: a stronger oracle may catch a canary with a
  different message; update the expected pattern, never drop the canary.

Current canaries: skipped phase-3 adoption, deciding on any matching aggregate, local or
remote replies before persisting, sends before the incarnation is durable, commit-time
dedup disabled, checkpoints dropping recorder state, reads ready without a majority, read
marks from registers only, reads asking the newest member set only, a
restarted leader reusing its top priority, a membership change taking effect early or
applied twice, proposers using the configured members instead of the slot's, a quorum
sized for the configured members (caught once a change grows or shrinks the cluster), a
change that keeps the cluster size (caught by the model checker's growth), a follower
that keeps handing entries to a leader it suspects, silence counted from before the
forward, a hedge deadline the late filter skips and an acknowledgement left due while
stepped aside (both timer storms), a suspecting follower dropping the entries it hands
on, late entries never hedged, a peer frame given up as a whole instead of by its
progress, a peer link never redialed on a stall, the writer not notifying a waiting flush
or never sending its wake-up to the event loop, the C ABI's last error shared across
threads, and placement's: a stale member ranked first, the hold ignored, an excluded member
tracked, a demoted member explored, an idle tenure or a past tenure's samples counted as
measured, a measured member tried again, a move never resolved, and a restart keeping the
tenure from before it; and for batch content, an eviction of content a slot still references,
a replay accepting a register whose `Data` record is not on disk before it, recording without
content (`record-without-content`, caught by model check G6a), writing `Data` after `Recorder`
(`data-after-register`, caught by `crash_heavy` G6a), checkpoints dropping referenced `Data`
(`checkpoint-drops-data`, caught by `crash_heavy`), fetching only once without retry/rotation
(`fetch-once`, caught by the model-checking scenario), and retirement progress reporting
`committed` instead of `held` (`retire-on-committed`, caught by `content_tests`; the
membership simulator does not force a removal while a new member lacks content and an old
member crashes). The membership change applied twice is caught by the schedule's unit test only:
the model checker's membership scenarios do not reach a change decided twice within
their per-PR budget.

## What the safety proof covers

`QuePaxaSafety.tla`, `QuePaxaRecordStep.tla` and `QuePaxaInductive.tla` prove, with TLAPS, that every behaviour of
`QuePaxa.tla` (one slot: recorders, proposers, the leader's fast path, priorities drawn at
random, catch-up, a network that loses, duplicates and reorders) satisfies Agreement. It holds
for every step bound `MaxStep`: a violation of Agreement would show in a finite prefix,
which some bound covers, so it holds for any number of rounds. The only assumptions are
finitely many recorders, proposers numbered from 1, and drawn priorities below the
leader's (`Assumptions` in `QuePaxaProof.tla`; `run.sh` evaluates them with TLC on the
model's constants, so they are satisfiable). The argument:

- `QuePaxaProof.tla` adds two history variables, what each recorder recorded at each step
  and its `first`/`prev` on entering a step. TLAPS checks that every step of the extended
  spec is a step of `QuePaxa.tla` (`HSpecRefinesSpec`); the converse holds by construction,
  since each step of `QuePaxa.tla` determines the history's update and nothing constrains
  it, so every behaviour of `QuePaxa.tla` is covered.
- `IndInv` holds only local facts: registers and replies agree with the history; requests,
  replies and decisions are what proposers sent and saw; only the leader's value carries
  the top priority (G5); and every proposal at a step is backed by a quorum of the step
  before. `InitInv` and `NextInv` prove it inductive, one case per action and branch.
- `IndAgreement` derives Agreement from it: quorums intersect, a phase-2 decision bounds
  its round and locks every later step to its value (G3), a fast-path decision locks the
  leader's (G4), and induction over steps carries the lock forward.

It does not cover, and the other layers do: the Rust code itself (trace validation checks
it against this model, and the simulator and model checker check G1–G5 on it directly);
crash-recovery and durability inside a slot, multiple slots and leader rotation; and
liveness.

`MembershipProof.tla` and `MembershipRecover.tla` prove `Membership.tla`'s two rules, for
any number of replicas, slots, members and changes and any `LAG` ≥ 1 (the only other
assumptions: finitely many replicas, non-empty member sets made of them):

- **ViewAgree** (the window rule): logs hold only decided slots, views that agree on a
  prefix fold to the same schedule, and a slot within `LAG` before *s* never changes who
  the members of *s* are, change or not.
- **FreshInstalls**: a change installs (its epoch starts `LAG` slots later) only when it
  was computed after every order change before its slot, installed changes and leader
  rotations alike (an order-only change is a change to the same members), so a change
  built on an outdated order never undoes a newer one. It holds of the fold for every log,
  with or without rotations: the generation counts exactly those order changes.
- **Recoverable** (retirement): every decided slot is in custody, either of its own
  members' registers while none of them retired, or of a later epoch whose majority,
  none retired, durably holds it. The latest such hand-over (the frontier) is pinned at a
  fully decided point of the log, so later decisions never undo it; a retiring replica's
  epoch becomes the frontier if it is later, and otherwise its slots are already with
  the frontier's epoch. A tolerable set of replicas down, a minority of every member set
  from the slot on, leaves a holder. TLC checks `RecoverableFast`, the same invariant
  arranged to evaluate quickly (`FastAgree` proves them equal).

In the model, retiring is a replica shutting down for good after it reports `Retired`.
The proof needs the operator rule the membership guide states, now explicit in the
model: a replica a change adds back keeps running until it applied that change (it may
learn of the change only after reporting `Retired`, so no implementation can rule this
out). It also assumes, beyond the guide, that a change never names a replica that shut
down: the guide lets an operator restart a replica a change adds back, which the proof
does not cover.
The fault bound is a minority of *every* member set from the slot on, not of the current
members alone: during a change, losing an old member and a new one can lose an old slot
(TLC finds it with five replicas), which the membership guide now says.

`ReadsLemmas.tla` and `ReadsProof.tla` prove `Reads.tla`'s `ReadSafe` and
`ObserverNoRegisters` for any number of replicas (voters and permanent non-voting
observers), slots, reads, `LAG` ≥ 1, membership changes (`Changes`), leader rotations
(`Rotate`), crashes, register compaction, and retired replicas:

- Every step of `RNext` refines `[Next]_vars` of `Membership.tla`, so `MembershipProof.tla`'s
  `ViewAgree` and `FreshInstalls` and `MembershipRecover.tla`'s `RInv` (`DecidedBelow` and
  `Recoverable`) hold throughout (`ReadsMembership`).
- A slot `s` is decided on durable registers of a majority of `MembersAt(s, Truth)`
  (matching the proposer's `Known(r)` by `ViewAgree`), and remains durably covered (`DCov`:
  `s < floor[q] \/ s \in reg[q] \/ s \in dlog[q]`) across register drops, compaction, and
  retirement (`Covered(s)`), while non-voting observers stay out of every `MembersAt(s, Truth)`
  and never hold registers (`ObserverSafe`).
- An open read's `before` set is `LAG`-closed (from `DecidedBelow`) and each slot `t` in it
  is covered by a majority of `MembersAt(t, Truth)` whose answers so far exceed `t`. When
  `Ready` fires at applied prefix `p >= k`, any unapplied `s >= p` in `before` would have a
  smallest element forcing `s < p + LAG`, so `WindowEff` and `PrefixAgree` put
  `MembersAt(s, Truth)` inside `Covering(r, p)`, intersecting `s`'s covering majority to give
  `s < k <= p`, a contradiction (`ReadsSafe`).

`ContentProof.tla` proves `Content.tla`'s `DecidedContentDurable` (G6b) for any number of
replicas, batches, values and slots: rule R makes every register's content durable at its
recorder (G6a), a slot decides on a majority of registers holding its value, and each of
them keeps the content (its register stays until the decision is durable there, which pins
the content until compaction; a compacted slot is below the floor), since eviction drops
only unpinned content and a crash keeps the disk. It covers the model, not consensus inside
a slot (a register takes one value per slot there, standing for the lock G3 and G4 give a
deciding quorum) and not liveness (`ContentSpreads` is TLC's).

## From the models to the code

A proof covers the model; what it says about the code rests on each action meaning what
its Rust counterpart does. When you change one side, check the other against this table.

| Model action | Code | Differences the model makes |
|---|---|---|
| `QuePaxa.tla` `Record` | `Register::record` (`recorder.rs`), reached through `on_request` (`replica/log.rs`) | the reply leaves at once; the code holds it until the register is durable (`Gate::send_after_durable`) |
| `QuePaxa.tla` `OnReply`, `Advance` | `SlotProposer::on_reply`, `advance` (`proposer.rs`) | priorities are any values in `Prios`, below the leader's `H`; the step bound `MaxStep` stops proposers (the proof holds for every bound) |
| `QuePaxa.tla` `Deliver` | the runtime's network | none checked: trace validation replays `slot_sim`'s deliveries against it |
| `Membership.tla` `CanDrive` | `alloc_slot` (`replica/proposing.rs`): slots below `committed + max_in_flight_slots`, with `max_in_flight_slots ≤ LAG` (`Config::validate`) | `Prefix(log[r])` is the applied prefix, the code's `committed` |
| `Membership.tla` `MembersAt`, `Folded` | `Schedule::members`, `Schedule::reconfigure` (`schedule.rs`): a change decided at `s` takes effect at `s + LAG` | one change at a time is modelled, and leader rotations as generation-advancing events (with `Rotate`: one slot not led by its leader counts one, where the code counts `ROTATE_AFTER` in a row); the order itself is not |
| `entries.rs` (Verus) | `Entries` (`replica/entries.rs`, `entries/back.rs`, `entries/batches.rs`): where each entry waits, moved by the replica's one call per trigger | the replica's role decisions (who proposes, `deciding`, `aside`) are inputs; the D2/D3/D4 copies of own entries (#187) are allowed as `copied`, not excluded; a lost slot of a batch handed on proves to hand back no other member's entry |
| `Entries.tla` `Submit`, `Forward`, `Deliver`, `DeputyHandBack`, `Drive` | `Entries::submit`; `forward_pending` (`Entries::route`, `Replica::target`); `on_forward` (`Entries::received`: pending as the leader or stepped aside, else relayed); `drive` (`prune`, `waiting`, `cut`, `start`, one slot for a hedging follower) | batches are sets of entries with no size limit; a refused forward is a lost one; slot numbers are reused once decided; the leader order changes for every replica at once, so `on_forward`'s `lagging` case is not reached |
| `Entries.tla` `DecideBatch`, `DecideOther` | `learn` (`replica/log.rs`): the applied batch, own entries `resolved`; `lost_slot` / `lost_slot_kept` for every other batch in the slot | decided, applied and learned everywhere at once; `deciding` is free when the winner is the replica's target; a replica stepped aside never decides its own slot |
| `Entries.tla` `StepAside`, `Back`, `Handover` | `check_aside` (`Entries::step_aside`), the disk catching up; `hand_on_unstarted` (`Entries::lost_lead`) | the disk and its timing are not modelled: stepping aside is allowed whenever the replica others hand to has a next member |
| `Entries.tla` `Late`, `Suspect`, `Hear` | `fire_timers` (`Entries::late`), `suspect_target` (`Entries::suspect`), `heard_from` | timers fire at any time; only the origin suspects (only it has forwarded entries) |
| `recovery.rs` (Verus) | `Phase`, `CatchUp`, `Reservation` (`replica/recovery.rs`), `read_catch_up_from` (`replica/reads.rs`), and their uses in `start`, `send_requests`, `apply`, `fire_timers` and `checkpoint` | the gate is its contract (`gate.rs` proves it): records durable in order, a crash keeping any prefix; a request at a later step is assumed to leave after the reservation is durable (the replies to the first step waited for it); who leads a slot, the members, `outside` and the read round's answers are inputs |
| `Content.tla` `Create`, `Fetch`, `Compacted` | `disseminate_chunk` (`replica/content.rs`) from `forward_pending` (`replica/proposing.rs`); `fetch_refs` / `retry_fetches` / `on_fetch` / `on_data` (`replica/content_fetch.rs`), rotating `[first, origin, ...members]` every `retransmit_interval`; `Compacted { through }` into `SnapshotNeeded` with `on_compacted` guarded by `emitted` (`replica/snapshot.rs`) | a lost `Data` is a member left out at creation; fetch rotation and timers are fairness per member; a fetch is one atomic exchange; forwards missing `Data` are staged briefly so a dead origin's lost `Data` never traps a local batch |
| `Content.tla` `Propose`, `Record`, `Decide` | rule P in `send_requests` (`replica/proposing.rs`) via `pin_refs_for_proposer` (`replica/content.rs`); rule R in `on_request` (`replica/log.rs`, `Register::would_change`, `park_request`), writing `Record::Data` ahead of `Record::Recorder` in the same persist | a register takes one value per slot and a slot decides once (consensus inside the slot is `QuePaxa.tla`'s); requests are the proposers' current working values |
| `Content.tla` `Learn`, `Evict`, `Compact`, `Crash` | `Pinned` and `Evict`: `content::Store` (`Held::pinned`, per-origin cap in `trim`, `raise_floor`; pins until compaction, DEV-4); `Learn`: `learn` (`replica/log.rs`) pins & writes held `Data` ahead of `Decided`, `on_entries` (`replica/content_fetch.rs`) stages multi-slot content before pinning, `Effect::DecidedDurable` drops the register; `Compact`: `raise_floor` and `checkpoint` (`replica/snapshot.rs`) rewriting referenced `Data` ahead of registers and decisions and calling `mark_checkpointed`; `Crash`: `Replica::new` (`replica/init.rs`) restores `Data`, rejects a `Recorder` record without prior `Data` (`CorruptRecord`), and re-pins `Decided` records whose `Data` came later | learning writes the `Decided` record and drops the register at once; membership is fixed (every replica a member of every slot); the eviction cap and torn writes are not modelled |
| (none) | who proposes and when: forwarding, hedging, suspecting a silent leader and handing entries to its deputy (`replica/proposing.rs`, `replica/proposing_timers.rs`, `replica/watch.rs`) | `Entries.tla` models where entries go, not when: timers and the choice of proposer are not modeled in the protocol models: any replica may propose in any slot (`QuePaxa.tla` has any number of proposers), so they decide liveness and latency only; the model checker explores them with message delays (suspicion, deputies, hedging, stepping aside), and the simulator's progress bound, the WAN recovery and disk fault tests and their canaries check them |
| `Membership.tla` `Decide` | a proposer deciding its slot (`replica/proposing.rs`) with the slot's members | what happens inside the slot is `QuePaxa.tla`'s |
| `Membership.tla` `Learn` | `learn` (`replica/log.rs`) from `Decided` and catch-up, advancing the durable *held* prefix (`advance_held`, carried in `Envelope::commit_index` for `note_progress`), or driving the slot again from the members' registers (relying on G6a) | — |
| `Membership.tla` `Persist`, `Crash` | `Input::Persisted` (`Gate::persisted`); `Replica::new` (`replica/init.rs`) from the durable records | a crash keeps a durable prefix of the log; torn writes are the simulator's |
| `Membership.tla` `Retire` | `check_retired`, `confirm_retired` (`replica/retire.rs`), then the operator shutting the replica down | `Retire` is the shutdown, not `Action::Retired`; it assumes the operator rules stated above |
| `Reads.tla` `Record`, `PersistRegisters`, `DropRegister`, `Compact` | `on_request` (`replica/log.rs`); the register write through the gate; register removal at `Effect::DecidedDurable` (`replica/mod.rs`); `raise_floor` (`replica/snapshot.rs`) | registers are per slot and step in code; a set of recorded slots suffices for the mark; a rule-R parked request is not a register (`high_water` ignores it) |
| `Reads.tla` `Mark`, `Answer` | `high_water`, `on_read_query`, `on_read_reply` (`replica/reads.rs`) | an answer is atomic; the code's reply may arrive late, and only the round it names counts |
| `Reads.tla` `Request`, `Ready`, `Covering` | `read_barrier` (`replica/mod.rs`); `check_reads`, `read_member_sets` (`replica/reads.rs`) over `Schedule::member_sets_from` | rounds are implicit: a read counts answers given after it was requested; the code batches reads into rounds sent after them. `Prefix` is the decided prefix, all applied (`committed == emitted`) |

## Where Kani does not reach

Kani (CBMC) proves the recorder register in under a minute, but harnesses for the
durability gate (persist-before-send over 4–7 operations) and the leader schedule (the
64-slot window rule, by induction over one decided slot) did not finish in 10–20 minutes
and grew past 40 GB: their state is `Vec`s of `Vec`s, and symbolic copies, drains and
rotations dominate the formula. `Membership.tla` proves the schedule's window rule and
retirement at the model level, and Verus proves the gate, dedup, the schedule's window
rule and placement's state machine on ports of their code.

The gate proof needs a deductive verifier: an invariant over the queues, not a search of
states. Verus and Creusot both proved it (and the recorder's R1–R6) with similar effort.
Neither verifies the crate in place: Verus needs the code inside its `verus!` macro, and
Creusot needs a `DeepModel` for every type with a derived `PartialEq` or `Ord` across the
crate (its derive rejects `pub(crate)` items) and a separate nightly. So the proof runs on
a port, like the TLA+ models: Verus, as it installs from one archive, proves the gate in a
second, and needed fewer hints.

`verification/verus/gate.rs` keeps `gate.rs`'s logic statement by statement. Records,
messages and effects become ids, and sends and effects carry a ghost `need` (the writes
they wait for). It departs from the code where vstd has no specification, marked `DEV`:
`len() == 0` for `is_empty()`; `mem::swap` for `mem::take`; indexing for `back_mut()` and
`front()`; index loops for `while let` and `extend(map(..))`; `persisted` parks before
recording the ack (`park` reads neither the ack nor the ids); and the two debug-only
`debug_assert!`s are left out. A change to `gate.rs` must be ported to it.

What it assumes: the replica's calls (after `fence`, only `send` and `flush`, as in
`Replica::handle`), fewer than `u64::MAX - 1` persists, and that a checkpoint's records
reflect every write before it; it proves the persists carry those records, not what they
mean.

`verification/verus/dedup.rs` ports `first_time` and `contains` (not the encoding).
Departures, marked `DEV`: remove-then-insert for `entry(..).or_default()` (the state, and
so what every replica filters, is the same); the smallest key from `keys()` for
`pop_first()` and `keys().next()`; and a `loop` with the `remove` in its body for
`while w.above.remove(&w.below)`. It assumes ids below `u64::MAX`: decoding rejects a batch
or dedup state carrying that id, and a replica's own ids count up from 0 per incarnation
(2^64 proposals is out of reach). A change to `dedup.rs` must be ported to it.

`verification/verus/disk_health.rs` ports `Disk` (`crates/quepaxa/src/replica/disk.rs`)
whole, `late_at`'s hold and `check_aside`'s latch; the timers' arithmetic (δ, 4δ) and the
role check of `aside_at` are inputs. A ghost history of every event states the properties
independently of the fields that implement them. Departures, marked `DEV`: saturating
arithmetic, `max` and `min` spelled out; a loop over indexing for `while let Some(..) = front()`;
the latch in its own struct (the replica keeps it in `Watch`), and handing the batches on
when stepping aside is not ported. It assumes events in time order, times below
`u64::MAX` and ever larger write ids (the gate's); that a completion leaves every entry a
wake-up time needs δ above zero (`hedge_min` may be zero). A change to `disk.rs`, `late_at` or `check_aside` must be ported to it.

`verification/verus/schedule.rs` ports `with_order`, `leader`, `observe`, `reconfigure`
and `prune` (not the encoding, `knows`, `everyone` or `position`). Departures, marked
`DEV`: a scan for `partition_point`; `split_off` for `drain(..keep_from)`; a hand-built
rotation for `to_vec()` and `rotate_left(1)`. Beyond the window rule it proves that the
generation (changes applied plus rotations counted) never decreases and advances with every
new order, so a change carrying an older generation installs nothing and each change
installs at most once; the generation and epoch never overflow. It covers every schedule built by
`with_order` and fed decided slots in order, at most `MAX_SLOT` (as `log.rs` does, and as
restart now checks for every decided record). A schedule restored from a snapshot must
satisfy the proof's invariant for the slots the snapshot covers (`Schedule::fits`, checked
by `CoreState::decode`); a review found that decoding had accepted one whose first order
started after them, which a change could then replace inside the window. A change to `schedule.rs`
must be ported to it.

`verification/verus/placement.rs` ports all of `placement_policy.rs` but its test-only
accessors: `Led`'s statistics and measurement rule, and every transition of `Policy`
(`new`, `on_order_applied`, `on_restart`, `sample`, `on_submitted`, `on_resolved`,
`decide` and `explore`). Each transition keeps the invariant (the leader's samples all date
from two rounds into its tenure) and states what it changes, so its properties hold for
every sequence of transitions. Departures, marked `DEV`: `prev` and `next` for `old` and
`new` (`old` is Verus syntax); a flag and two vectors for `Option<(&[NodeId], &[Option<u128>])>`;
index loops keeping the first minimum for `min_by_key`, `position` and the `tied` vector;
a rebuild from the members for `retain`; get, add and insert for
`entry(..).or_default().add(..)`; matches for `is_some_and`, `map_or` and `!=`; the
`debug_assert!` in `on_submitted` as its precondition. The arithmetic saturates in the
crate too, so no bound on counts, costs or clocks is assumed. Not on the safety path, so
there is no TLA+ model. A change to `placement_policy.rs` must be ported to it.

`verification/verus/retirement.rs` ports `Retirement` (`crates/quepaxa/src/replica/retire.rs`)
whole, `removal` and `Replica::check_retired`; `Membership.tla` covers retirement at the
model level (`Recoverable`). Every call that reads the schedule gets the latest epoch, its
first slot and members, and must not go back; ghost history records barriers taken,
own commits, retirements reported and fencing. Departures, marked `DEV`: scans for
`contains`, `BTreeMap::get` and `entry(..).or_insert(0)`; matches for `filter`,
`is_some_and`, `is_none_or` and `!=` on `Phase`; `Removal`'s members and `me` passed
beside it; `submit`'s outcome an input (a fresh id, or none when refused or fenced), and
the catch-up requests returned, not sent. A change to `retire.rs` must be ported to it.

`verification/verus/entries.rs` ports `Entries` (`crates/quepaxa/src/replica/entries.rs`
and `entries/back.rs`) whole but the probes and `batch_count`. Entries are small keys
(origin, incarnation, id) with a change flag, a batch's value is its entries, and the dedup
state is an input set of keys (`dedup.rs` is proved apart), with a ghost copy of the last
call's. E1 is stated through a per-id census of where the copies are, so a step that moves
one entry leaves every other entry's census alone, plus an opaque `fwd_owned` invariant
keeping every forwarded entry tied to an awaited own record (`route` drops entries already
committed or absent from `own`, and `leave_epoch` moves unstarted batches and un-committed
relayed entries back to `pending`). Departures, marked `DEV`: vectors with
scans for the `VecDeque`s, `BTreeMap`s and `BTreeSet`, `remove(0)` and `insert(0, ..)` for
`pop_front` and `push_front`; a swap and filtered vector for `drain(..)` and `retain(..)`
(and `mem::take`); popping from the back
for `into_iter().rev()`; index loops for `filter().count()` and `any`; `get_mut` as out and
back in; at most `max` entries for `cut`'s byte budget, and its own entries moved as each
is taken (the code moves them after the cut, in one ordered walk of `own`: nothing reads
`own` in between); `lost_lead` and `step_aside` one
batch at a time in seq order (no step reads the others); `prune` removing in place;
`take_back`'s flags for the callers' closures; the records for the `Left`s, and `since` left
out of them; `dedup_grew` and `installed_snapshot` given the new dedup state; `takeover` for
`fire_timers`' `new_batch(Vec::new())` then `start`. It assumes own ids fresh (never held,
awaited or committed), at most 2^32 entries held at a call (stepping aside copies slotted
batches into `pending` and may double that, so the bound is the caller's again), and fewer
than `u64::MAX` batches. A change to `entries.rs` or `entries/back.rs` must be ported to it.

`verification/verus/recovery.rs` ports `Phase`, `CatchUp` and `Reservation`
(`crates/quepaxa/src/replica/recovery.rs`) whole, `read_catch_up_from`, and the lines of
`Replica::start`, `send_requests`, `apply`, `fire_timers` and `checkpoint` that use them.
The gate is taken at its contract, proved in `gate.rs`: records become durable in the order
written, a crash keeps any prefix of them, a checkpoint replaces every record before it, and
held sends and deferred effects wait for every record written before them. A record pending
when a checkpoint replaces it may become durable on its own in the port, which only allows
more histories. Ghost history records, over every incarnation, the reservations made
durable and the slots whose top-priority request left for another recorder or reached this
replica's register durably. Departures, marked `DEV`: a vector for the `BTreeSet` of answers
and the round's `BTreeMap`; a swap and a rebuild for assignment through a `let .. else` or
`if let` binding; a loop for `filter().count()` and for `max_by_key` (the last of equal
maxima, as the crate's); matches for `is_none_or`, `is_some_and`, `map_or`, `or`, `filter`,
`checked_sub`, `checked_add` and `Option::max`; a return for `?`; `read_from` passed evaluated,
not as a closure; `committed + 1` widened. A request at a later step than the first is assumed to leave only once
the reservation is durable: it follows the replies to the first step, each sent after the
records before it were durable. A change to `recovery.rs`, or to those lines, must be
ported to it.
