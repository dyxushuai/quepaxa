---
name: consensus-safety
description: "Formally verify QuePaxa core consensus safety (G1 agreement, G3 value lock, G4 register monotonicity, G5 linearizable reads, G6a/G6b content custody, persistence gating, and E1-E6 entry invariants) against real Rust `Replica` code and TLA+/Verus models. Invoke on edits to proposer, recorder, gate, log/log_state, custody, entries, schedule, dedup, or wire/durable codecs."
---

# QuePaxa Consensus Safety Formal Verification

Checks safety invariants directly over the real Rust `Replica` state machine using `quepaxa-sim`'s exhaustive delay-bounded state-space model checker, with TLA+ / TLAPS and Verus as full-suite unbounded / deductive counterparts in CI or when installed locally.

## What it verifies (plain words)

- **G1 Agreement:** Two replicas never decide different batches for the same slot. If violated, cluster state diverges silently across replicas.
- **G3 Value lock and G4 Monotonicity:** Once a slot has a decision at step `lock`, higher-step recorder registers only move forward and only preserve that decided value. If violated, crash or view changes overwrite committed client writes.
- **G5 Linearizable reads:** A read barrier that completes after an acknowledged write or read observes at least that slot. If violated, clients see stale state after an acknowledged write.
- **G6a / G6b Content custody and Gate persistence:** No replica cites or emits content hashes it lacks on disk or sends network commitments for unpersisted state. If violated, crashes lose committed entries or leave unreadable holes in the log.
- **E1–E6 Entry custody:** Every uncommitted proposal remains owned locally or explicitly handed to a peer without duplication or premature drop. If violated, acknowledged or in-flight writes vanish without a drop notification.

## Tool choice and why

- **Primary verifier (`quepaxa-sim --test model_check`):** Chosen because it explores all network/disk interleavings within configured delay/crash bounds directly on the production `quepaxa::Replica` implementation (compiled with `--cfg=quepaxa_model`), catches real code regressions immediately, and needs only the local Rust toolchain (`cargo` + `gcc`).
- **Unbounded / inductive models (`verification/tla/` & `verification/verus/`):** TLA+/TLAPS (`run.sh`, `prove.sh`, `traces.sh`) proves agreement, reconfiguration, reads, entries, and content safety for arbitrary cluster sizes; Verus (`verification/verus/prove.sh --strict-drift`) deductively proves internal data-structure invariants. Note: when running any TLA+ model check, read every result with the pstack `/statechart` skill so shortest counterexamples or state graphs are extracted accurately without relying on stale CLI flags.

## Honest scope and bounds

- Exhaustive exploration in `crates/quepaxa-sim/tests/model_check.rs` runs 21 bounded scenarios (`nodes: 3` or small resizes up to 4, `deviations: 1..=2`, `crashes: 0..=1`, `max_depth: 200`, `max_states: 1_000_000..10_000_000`). A pass asserts `report.complete > 0` and `report.exhausted == true`, meaning every schedule within those bounds settled safely.
- Bounds override env vars: `QPX_MODEL_EXTRA_DEVIATIONS`, `QPX_MODEL_STATES`, `QPX_MODEL_DEPTH`.
- Outside scope of `model_check`: unbounded deviations/crashes across `>4` nodes (covered by `verification/tla/`), disk WAL framing/network OS code (`examples/kv-tokio`), and multi-group sharding (`crates/quepaxa-multi`).

## Coverage record and sync commit

- **Sync commit:** `707c1ba` (verified against 21/21 `quepaxa-sim --profile sim --test model_check` on `2026-12-25`, plus 1.0 audit-fix tree; move this SHA forward after any covered change is committed and verified).
- **Covered implementation paths:**
  - `crates/quepaxa/src/proposer.rs` (`Proposer::new`, `Proposer::on_reply`, `Proposer::decide`)
  - `crates/quepaxa/src/proposal.rs`, `crates/quepaxa/src/recorder.rs`
  - `crates/quepaxa/src/replica/{gate.rs,rules.rs,log.rs,log_state.rs,log_state/replay.rs,custody.rs,custody/replica.rs,entries.rs,snapshot.rs,watch.rs}`
  - `crates/quepaxa/src/{schedule.rs,dedup.rs,wire.rs,durable.rs,core_state.rs}`
  - Harness & invariants: `crates/quepaxa-sim/tests/model_check.rs`, `crates/quepaxa-sim/src/{model/mod.rs,model/state.rs,model/steps.rs,invariants/mod.rs}`

Check whether covered paths changed since sync commit:

```bash
git diff 707c1ba..HEAD -- \
  crates/quepaxa/src/proposer.rs \
  crates/quepaxa/src/proposal.rs \
  crates/quepaxa/src/recorder.rs \
  crates/quepaxa/src/schedule.rs \
  crates/quepaxa/src/dedup.rs \
  crates/quepaxa/src/replica/
```

## How to run and interpret failures

Run the full 21-scenario exhaustive model check (~1–2 s):

```bash
CC=/usr/bin/gcc HOST_CC=/usr/bin/gcc PATH="$HOME/.cargo/bin:$PATH" \
  RUSTFLAGS="--cfg=quepaxa_model" \
  cargo test -p quepaxa-sim --profile sim --test model_check
```

Run a single scenario by test name (for example `contending_followers_are_safe`):

```bash
CC=/usr/bin/gcc HOST_CC=/usr/bin/gcc PATH="$HOME/.cargo/bin:$PATH" \
  RUSTFLAGS="--cfg=quepaxa_model" \
  cargo test -p quepaxa-sim --profile sim --test model_check contending_followers_are_safe
```

Also run Verus drift check and TLA+ when available (`java`/`tlc` / `verus`):

```bash
./verification/verus/prove.sh --strict-drift
./verification/tla/run.sh
```

**Distinguishing real bugs from bound/model drift:**
1. **`G1`, `G3`, `G4`, `G5`, `G6[ab]`, `E1..E6` panic:** Real safety or invariant failure in Rust code (unless wire/durable format intentionally changed and `model/state.rs` or `model/steps.rs` offsets were not updated to match). Inspect the printed seed/trace from the failing test before touching any invariant.
2. **`assertion failed: report.exhausted`:** State or depth bound was hit before every schedule settled (`QPX_MODEL_STATES` / `QPX_MODEL_DEPTH` too tight, or a liveness loop prevented quiescence).
3. **Rule for updating sync commit:** Never weaken invariants (`invariants.rs`, `model/steps.rs`) to silence a failure. Update the sync commit SHA in this file only after confirming every scenario in `--test model_check` passes and any wire/format changes match `crates/quepaxa-sim/src/model/` and `verification/verus/sources.tsv`.
