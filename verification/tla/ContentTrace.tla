---------------------------- MODULE ContentTrace ----------------------------
(***************************************************************************)
(* Trace validation: does the Rust Replica implementation only do what     *)
(* Content.tla allows? crates/quepaxa/src/replica/tla_traces/content.rs    *)
(* runs real Replicas with Data dissemination, loss, parking (rule R),     *)
(* fetch rotation, eviction, compaction, Compacted -> SnapshotNeeded ->    *)
(* install_snapshot, crashes and restarts, and logs every state step.      *)
(*                                                                         *)
(* Each logged event must match Content.tla's Init/Next and lead to the    *)
(* logged state, with three documented implementation details:             *)
(* 1. Initial Data broadcast from Create may arrive before Wants(r, b),    *)
(*    or a Fetch reply may arrive after the sender crashed/evicted.        *)
(* 2. A proposer that started a slot and sent RecordRequest may crash or   *)
(*    learn the slot before the recorder's persist finishes (proposed      *)
(*    records every value validly proposed under rule P).                  *)
(* 3. Replica also writes Data ahead of Decided in learn/wake, and a       *)
(*    checkpoint (replace: true) drops unreferenced Data from disk while   *)
(*    keeping every batch still referenced by reg or known >= floor.       *)
(*                                                                         *)
(* The invariant Unfinished is violated exactly when the whole trace is    *)
(* matched, while TypeOK, DecidedContentDurable and RegDurable are checked *)
(* at every state.                                                         *)
(***************************************************************************)
EXTENDS Content, TraceData, Sequences

VARIABLES i,         \* index of the last matched trace entry
          proposed   \* {[s |-> s, v |-> v]} validly proposed under rule P

View == [created |-> created, data |-> data, ddata |-> ddata, prop |-> prop,
         reg |-> reg, decided |-> decided, known |-> known, floor |-> floor,
         down |-> down, crashes |-> crashes]

TraceInit ==
    /\ i = 1
    /\ Init
    /\ proposed = {}
    /\ View = Trace[1].state

\* Delayed Create broadcast before Wants, or Fetch reply after sender evicted/crashed.
DeliverData(r, b) ==
    /\ Live(r)
    /\ b \in created
    /\ b \notin data[r]
    /\ data' = [data EXCEPT ![r] = @ \cup {b}]
    /\ UNCHANGED <<created, ddata, prop, reg, decided, known, floor, down, crashes>>

\* Recorder persists a validly proposed value after its proposer crashed/learned.
RecordInFlight(r, s, v) ==
    /\ [s |-> s, v |-> v] \in proposed
    /\ Live(r) /\ v # {}
    /\ s >= floor[r] /\ s \notin known[r] /\ reg[r][s] = {}
    /\ v \subseteq data[r]
    /\ ddata' = [ddata EXCEPT ![r] = @ \cup (v \cap data[r])]
    /\ reg' = [reg EXCEPT ![r][s] = v]
    /\ UNCHANGED <<created, data, prop, decided, known, floor, down, crashes>>

\* Learn with optional Record::Data written ahead of Record::Decided.
LearnWithData(r, s, wrote) ==
    /\ Live(r) /\ decided[s] # {} /\ s \notin known[r] /\ s >= floor[r]
    /\ wrote \subseteq (decided[s] \cap data[r])
    /\ known' = [known EXCEPT ![r] = @ \cup {s}]
    /\ reg' = [reg EXCEPT ![r][s] = {}]
    /\ prop' = IF r \in Proposers THEN [prop EXCEPT ![r][s] = {}] ELSE prop
    /\ ddata' = [ddata EXCEPT ![r] = @ \cup wrote]
    /\ UNCHANGED <<created, data, decided, floor, down, crashes>>

\* Missing-log fetch woke up and persisted Record::Data for an already-learned slot.
WakeData(r, b) ==
    /\ Live(r) /\ b \in data[r]
    /\ \E s \in known[r] : s >= floor[r] /\ b \in decided[s]
    /\ ddata' = [ddata EXCEPT ![r] = @ \cup {b}]
    /\ UNCHANGED <<created, data, prop, reg, decided, known, floor, down, crashes>>

\* Checkpoint (replace: true) drops unreferenced Data from disk while promoting
\* newly referenced memory batches and keeping every batch referenced by registers
\* or held decided slots >= floor[r]. Since ddata[r] \subseteq data[r] holds across
\* all trace transitions, (1) reg[r][t] \subseteq new_ddata preserves RegDurable
\* (G6a), and (2) for every t \in known[r] with t >= floor[r] previously covered
\* durably (decided[t] \subseteq ddata[r] \subseteq data[r]), decided[t] \subseteq new_ddata
\* holds, preserving Keeps(r, t) and DecidedContentDurable (G6b). Both RegDurable
\* and DecidedContentDurable are checked at every trace state by ContentTrace.cfg.
CheckpointDisk(r, new_ddata) ==
    /\ Live(r)
    /\ ddata[r] \subseteq data[r]
    /\ new_ddata \subseteq ddata[r] \cup data[r]
    /\ \A t \in Slots : reg[r][t] \subseteq new_ddata
    /\ \A t \in known[r] : t >= floor[r] => (decided[t] \cap data[r]) \subseteq new_ddata
    /\ ddata' = [ddata EXCEPT ![r] = new_ddata]
    /\ UNCHANGED <<created, data, prop, reg, decided, known, floor, down, crashes>>

\* Compacted with proposer slots below the new floor dropped (`install_snapshot`).
CompactedSnap(r, q, s) ==
    /\ Live(r) /\ Live(q) /\ r # q
    /\ s \in known[r] /\ s >= floor[r] /\ ~(decided[s] \subseteq data[r])
    /\ s < floor[q]
    /\ floor' = [floor EXCEPT ![r] = floor[q]]
    /\ reg' = [reg EXCEPT ![r] = [t \in Slots |-> IF t < floor[q] THEN {} ELSE reg[r][t]]]
    /\ prop' = IF r \in Proposers
               THEN [prop EXCEPT ![r] = [t \in Slots |-> IF t < floor[q] THEN {} ELSE prop[r][t]]]
               ELSE prop
    /\ UNCHANGED <<created, data, ddata, decided, known, down, crashes>>

TraceNext ==
    /\ i < Len(Trace)
    /\ i' = i + 1
    /\ LET e == Trace[i + 1].event
       IN CASE e.kind = "create" ->
                 Create(e.b, e.to) /\ UNCHANGED proposed
            [] e.kind = "fetch" ->
                 /\ IF Wants(e.r, e.b) /\ Live(e.q) /\ e.b \in data[e.q]
                    THEN Fetch(e.r, e.q, e.b)
                    ELSE DeliverData(e.r, e.b)
                 /\ UNCHANGED proposed
            [] e.kind = "compacted" ->
                 /\ IF \A t \in Slots : t < floor[e.q] => prop[e.r][t] = {}
                    THEN Compacted(e.r, e.q, e.s)
                    ELSE CompactedSnap(e.r, e.q, e.s)
                 /\ UNCHANGED proposed
            [] e.kind = "propose" ->
                 /\ Propose(e.p, e.s, e.v)
                 /\ proposed' = proposed \cup {[s |-> e.s, v |-> e.v]}
            [] e.kind = "record" ->
                 /\ IF \E p \in Proposers : prop[p][e.s] = e.v
                    THEN \E p \in Proposers : prop[p][e.s] = e.v /\ Record(e.r, p, e.s)
                    ELSE RecordInFlight(e.r, e.s, e.v)
                 /\ UNCHANGED proposed
            [] e.kind = "decide" ->
                 Decide(e.s, e.v) /\ UNCHANGED proposed
            [] e.kind = "learn" ->
                 /\ IF e.wrote = {} THEN Learn(e.r, e.s) ELSE LearnWithData(e.r, e.s, e.wrote)
                 /\ UNCHANGED proposed
            [] e.kind = "wake_data" ->
                 WakeData(e.r, e.b) /\ UNCHANGED proposed
            [] e.kind = "evict" ->
                 Evict(e.r, e.b) /\ UNCHANGED proposed
            [] e.kind = "compact" ->
                 Compact(e.r, e.k) /\ UNCHANGED proposed
            [] e.kind = "checkpoint" ->
                 CheckpointDisk(e.r, e.ddata) /\ UNCHANGED proposed
            [] e.kind = "crash" ->
                 Crash(e.r) /\ UNCHANGED proposed
            [] e.kind = "stop" ->
                 Stop(e.r) /\ UNCHANGED proposed
    /\ View' = Trace[i + 1].state

\* G6a: every register's content is durable at its recorder.
RegDurable == \A r \in Replicas, s \in Slots : reg[r][s] \subseteq ddata[r]

\* Violated once the whole trace is matched.
Unfinished == i < Len(Trace)
=============================================================================
