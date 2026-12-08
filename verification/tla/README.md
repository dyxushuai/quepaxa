# verification/tla

## Overview
Independent TLA+ formal specifications, TLAPS machine-checked safety proofs, TLC model-checking configurations, seeded-bug canaries, and Rust-to-TLA+ trace validation harnesses for QuePaxa's single-slot consensus, dynamic membership and retirement, linearizable reads, entry forwarding lifecycle, and batch content dissemination.

## Interface
- `[run.sh:parts]` / `[lib.sh:tlc]`: Runs `everystate v0.4.6` (`-deadlock`, `-workers ${TLA_WORKERS:-auto}`) by default on safety, simulation, seeded-bug, and trace models (`quepaxa`, `membership`, `reads`, `bugs`, `traces`) with zero Java/Docker, routes liveness specs (`entries`, `content`, or `TLA_ENGINE=tlc`) to Java TLC (`tla2tools-v1.7.4.jar`, `-Xmx${TLA_XMX:-6g}`), and supports `cross-check` / `TLA_CROSS_CHECK=1` to assert identical distinct-state counts between `everystate` and `tlc` across exhaustive `Membership` and `Reads` models.
- `[prove.sh:modules]`: Runs `tlapm` (`1.6.0-pre`) across all theorem-bearing proof modules (`QuePaxaSafety.tla`, `QuePaxaRecordStep.tla`, `QuePaxaInductive.tla`, `MembershipProof.tla`, `MembershipRecover.tla`, `ReadsLemmas.tla`, `ReadsProof.tla`, `ContentProof.tla`).
- `[traces.sh:run_family]`: Exports traces via five `cargo test -q -p quepaxa --lib <filter> -- --ignored` runs (`export_tla_traces`, `export_tla_membership_traces`, `export_tla_content_traces`, `export_tla_reads_traces`, `export_tla_entries_traces`) and validates traces and planted-deviation canaries in parallel (`TLA_TRACE_JOBS`, capped at 8) against `*Trace.tla` specs.
- `[QuePaxa.tla:Spec]`, `[QuePaxaProof.tla:HSpec]`, `[QuePaxaTrace.tla:TraceInit]`, `[QuePaxaTrace.tla:TraceNext]`: Single-slot consensus model (`Record`, `Deliver`), inductive history extension, and `slot_sim` trace validator.
- `[QuePaxaSafety.tla:IndAgreement]`, `[QuePaxaRecordStep.tla:InitInv]`, `[QuePaxaInductive.tla:NextInv]`, `[QuePaxaInductive.tla:Safety]`, `[QuePaxaInductive.tla:HSpecRefinesSpec]`: TLAPS safety proof of single-slot `Agreement`.
- `[Membership.tla:Spec]`, `[MembershipTrace.tla:TraceInit]`, `[MembershipTrace.tla:TraceNext]`: Dynamic membership, leader-order changes, rotations, and replica retirement model (`Decide`, `Learn`, `Persist`, `Crash`, `Retire`) and trace validator.
- `[MembershipProof.tla:FreshRule]`, `[MembershipProof.tla:WindowRule]`, `[MembershipProof.tla:InvAgree]`, `[MembershipRecover.tla:InvRecoverable]`, `[MembershipRecover.tla:RInvInit]`, `[MembershipRecover.tla:RInvNext]`, `[MembershipRecover.tla:RetireSafe]`, `[MembershipRecover.tla:FastAgree]`: TLAPS proofs for window agreement, generation freshness, `InvAgree`, and crash/retirement recoverability.
- `[Reads.tla:RSpec]`, `[ReadsTrace.tla:TraceInit]`, `[ReadsTrace.tla:TraceNext]`: Linearizable read-barrier and non-voting observer model (`Record`, `PersistRegisters`, `RDecide`, `DropRegister`, `Compact`, `RCrash`, `Request`, `Answer`, `Ready`) and trace validator.
- `[ReadsLemmas.tla:RNextRefinesNext]`, `[ReadsLemmas.tla:InitFInv]`, `[ReadsProof.tla:FInvNext]`, `[ReadsProof.tla:ReadsSafe]`, `[ReadsProof.tla:ObserverSafe]`, `[ReadsProof.tla:ReadsMembership]`: TLAPS refinement and safety proofs for linearizable reads and observers.
- `[Entries.tla:Spec]`, `[EntriesTrace.tla:TraceInit]`, `[EntriesTrace.tla:TraceNext]`: Entry queuing, forwarding, hedging, suspicion, step-aside, and slot-loss handback model and trace validator.
- `[Content.tla:Spec]`, `[ContentTrace.tla:TraceInit]`, `[ContentTrace.tla:TraceNext]`, `[ContentProof.tla:InitInv]`, `[ContentProof.tla:NextInv]`, `[ContentProof.tla:IndDurable]`, `[ContentProof.tla:ContentSafe]`: Batch content dissemination, rule P/R durability, eviction, compaction/snapshot, trace validator, and TLAPS durability proof.

## Invariants
- Single-slot safety: `[QuePaxa.tla:Agreement]`, `[QuePaxa.tla:Validity]`, `[QuePaxa.tla:TypeOK]`, `[QuePaxaProof.tla:IndInv]`, and `[QuePaxaProof.tla:HInv]` must hold on every reachable state.
- Membership & retirement safety: `[Membership.tla:ViewAgree]`, `[Membership.tla:FreshInstalls]`, `[Membership.tla:Recoverable]`, `[Membership.tla:RecoverableFast]`, `[Membership.tla:TypeOK]`, and `[MembershipRecover.tla:RInv]` preserve quorum intersection and durable custody across reconfigurations and retirements.
- Linearizable reads: `[Reads.tla:ReadSafe]`, `[Reads.tla:MarkOrder]`, `[Reads.tla:ObserverNoRegisters]`, and `[ReadsLemmas.tla:FInv]` ensure ready reads reflect all previously decided slots and observers never hold recorder registers.
- Entries & content safety/liveness: `[Entries.tla:AtMostOnce]`, `[Entries.tla:NoSilentLoss]`, `[Entries.tla:HeldDownstream]`, `[Entries.tla:TypeOK]`, `[Entries.tla:AtLeastOnce]`, `[Content.tla:DecidedContentDurable]`, `[Content.tla:TypeOK]`, `[Content.tla:ContentSpreads]`, `[ContentProof.tla:RegDurable]`, `[ContentProof.tla:Custody]`, and `[ContentProof.tla:IndInv]`.
- Proof & canary completeness: `[prove.sh:modules]` fails if any `.tla` module containing `THEOREM`/`LEMMA`/`PROPOSITION`/`COROLLARY` is omitted from `modules`; `[run.sh:bugs]` requires every seeded `sed` mutation to modify its spec and violate the target invariant; `[traces.sh:run_family]` requires valid traces to violate `Unfinished` (TLC status `12`) and planted-deviation canaries to be rejected.

## Side Effects
- `[lib.sh:tlc]`: Downloads and SHA-256 verifies `everystate-v0.4.6` into `${CARGO_TARGET_DIR:-target}/tla/` (zero Java/Docker) and lazily downloads `tla2tools-v1.7.4.jar` only when liveness specs or `TLA_ENGINE=tlc` need TLC (spawning `java` or hardened `docker run --user --memory --cpus` over `eclipse-temurin:21.0.4_7-jre`).
- `[prove.sh:tools]`: Downloads and SHA-256 verifies `tlapm-1.6.0-pre` into `target/tlapm-<digest>/`, stores proof obligation fingerprints in `target/tlaps/`, and runs via `docker run --rm --platform linux/amd64 ... ubuntu:24.04` on non-Linux `x86_64` hosts.
- `[run.sh:work]` / `[traces.sh:work]`: Creates/removes temporary `mktemp -d` directories; `[traces.sh:work]` invokes `cargo test -q -p quepaxa --lib <export_tla_traces|export_tla_membership_traces|export_tla_content_traces|export_tla_reads_traces|export_tla_entries_traces> -- --ignored` to emit `TraceData.tla` trace modules.

## Verification
- Run: `./verification/tla/run.sh` (or `./verification/tla/run.sh quepaxa`, `membership`, `reads`, `entries`, `content`, `bugs`, `traces`)
- Run: `./verification/tla/prove.sh` (TLAPS proofs) and `./verification/tla/traces.sh` (Rust trace validation only)
