---------------------------- MODULE ReadsTrace -----------------------------
(***************************************************************************)
(* Trace validation: does the Rust Replica implementation only do what     *)
(* Reads.tla allows? crates/quepaxa/src/replica/tla_traces/reads.rs drives *)
(* real Replicas (members and permanent non-voting observers) across       *)
(* writes, faults, crashes, torn writes, compaction, membership changes,   *)
(* leader rotations and retirements, and logs every state step.            *)
(*                                                                         *)
(* Each logged event must match Reads.tla's RInit/RNext and lead to the    *)
(* logged state. Four implementation details are recorded explicitly:      *)
(* 1. Async disk pipelining and torn writes can persist a subset S of      *)
(*    log[r] (containing dlog[r]) before newer in-memory decisions.        *)
(* 2. Batched recorder writes can persist a subset S of vreg[r].           *)
(* 3. A late RecordRequest may reach a slow member after another majority  *)
(*    already decided slot s, before r learns s (RecordLate).              *)
(* 4. At or past Latest(r).from <= Prefix(log[r]), the old epoch st.cur    *)
(*    ended before Prefix(log[r]), so Schedule::read_member_sets checks   *)
(*    st.nxt and later epochs (ReadySettled). When p < N,                 *)
(*    MembersAt(p, PrefixKnown(r)) = st.nxt already lies in p..N-1; at    *)
(*    the trace boundary p = N, p..N-1 = {} so every slot in 0..N-1 is    *)
(*    applied and cov = {st.nxt} checks a majority of the active epoch    *)
(*    without requiring retired members of st.cur.                        *)
(*                                                                         *)
(* Unfinished is violated once the whole trace is matched; TypeOK,         *)
(* ReadSafe, MarkOrder and ObserverNoRegisters are checked at every state. *)
(***************************************************************************)
EXTENDS Reads, TraceData, Sequences

VARIABLE i  \* index of the last matched trace entry

View == [decided |-> decided, log |-> log, dlog |-> dlog, retired |-> retired,
         vreg |-> vreg, reg |-> reg, floor |-> floor, rd |-> rd]

TraceInit ==
    /\ i = 1
    /\ RInit
    /\ View = Trace[1].state

\* Async disk pipelining or a torn write may persist a prefix S of log[r].
PersistPartial(r, S) ==
    /\ r \notin retired
    /\ dlog[r] \subseteq S
    /\ dlog[r] # S
    /\ S \subseteq log[r]
    /\ dlog' = [dlog EXCEPT ![r] = S]
    /\ UNCHANGED <<decided, log, retired, vreg, reg, floor, rd>>

\* Persist a non-empty subset S of r's volatile registers.
PersistRegistersPartial(r, S) ==
    /\ r \notin retired
    /\ S # {}
    /\ S \subseteq vreg[r]
    /\ reg' = [reg EXCEPT ![r] = @ \cup S]
    /\ vreg' = [vreg EXCEPT ![r] = @ \ S]
    /\ UNCHANGED <<decided, log, dlog, retired, floor, rd>>

\* A late RecordRequest arrives for slot s after another majority decided it,
\* before r learned s (s \notin log[r]).
RecordLate(r, s) ==
    /\ r \notin retired
    /\ r \in MembersAt(s, Truth)
    /\ s >= floor[r]
    /\ decided[s] # None
    /\ s \notin log[r]
    /\ s \notin vreg[r] \cup reg[r]
    /\ vreg' = [vreg EXCEPT ![r] = @ \cup {s}]
    /\ UNCHANGED <<decided, log, dlog, retired, reg, floor, rd>>

\* Checkpoint through k <= Prefix(dlog[r]) when emitted <= committed.
CompactTo(r, k) ==
    /\ r \notin retired
    /\ floor[r] < k
    /\ k <= Prefix(dlog[r])
    /\ floor' = [floor EXCEPT ![r] = k]
    /\ reg' = [reg EXCEPT ![r] = {t \in @ : t >= k}]
    /\ vreg' = [vreg EXCEPT ![r] = {t \in @ : t >= k}]
    /\ UNCHANGED <<decided, log, dlog, retired, rd>>

\* Once Latest(r).from <= p (p = Prefix(log[r])), st.cur ended before p
\* and Schedule::read_member_sets checks st.nxt and later epochs.
\* Precondition st.from <= p ensures:
\* - For p < N: st.cur is inactive for all t >= p, and MembersAt(p, PrefixKnown(r)) = st.nxt.
\* - For p = N: all slots 0..N-1 are applied (p..N-1 = {}) and cov = {st.nxt}
\*   verifies a majority of the active settled epoch st.nxt (TypeOK & ReadSafe hold).
ReadySettled(j) ==
    LET r == rd[j].at
        A == rd[j].who
        K == rd[j].k
        p == Prefix(log[r])
        st == Latest(r)
        cov == IF p < N THEN {MembersAt(t, PrefixKnown(r)) : t \in p..N-1} \cup {st.nxt} ELSE {st.nxt}
    IN /\ rd[j].st = "open"
       /\ r \notin retired
       /\ p >= K
       /\ st.from <= p
       /\ \A E \in cov : 2 * Cardinality(A \cap E) > Cardinality(E)
       /\ rd' = [rd EXCEPT ![j].st = "ready", ![j].applied = p]
       /\ UNCHANGED <<decided, log, dlog, retired, vreg, reg, floor>>

TraceNext ==
    /\ i < Len(Trace)
    /\ i' = i + 1
    /\ LET e == Trace[i + 1].event
       IN CASE e.kind = "decide"      -> RDecide(e.r, e.s, e.v)
            [] e.kind = "learn"       -> Learn(e.r, e.s) /\ UNCHANGED rvars
            [] e.kind = "persist"     ->
                 IF e.s = log[e.r]
                 THEN Persist(e.r) /\ UNCHANGED rvars
                 ELSE PersistPartial(e.r, e.s)
            [] e.kind = "record"      ->
                 IF decided[e.s] = None
                 THEN Record(e.r, e.s)
                 ELSE RecordLate(e.r, e.s)
            [] e.kind = "persist_reg" ->
                 IF e.s = vreg[e.r]
                 THEN PersistRegisters(e.r)
                 ELSE PersistRegistersPartial(e.r, e.s)
            [] e.kind = "drop_reg"    -> DropRegister(e.r, e.s)
            [] e.kind = "compact"     ->
                 IF e.k = Prefix(dlog[e.r])
                 THEN Compact(e.r)
                 ELSE CompactTo(e.r, e.k)
            [] e.kind = "crash"       -> RCrash(e.r)
            [] e.kind = "retire"      -> Retire(e.r) /\ UNCHANGED rvars
            [] e.kind = "request"     -> Request(e.id, e.r)
            [] e.kind = "answer"      -> Answer(e.id, e.q)
            [] e.kind = "ready"       ->
                 IF Latest(rd[e.id].at).from <= Prefix(log[rd[e.id].at])
                 THEN ReadySettled(e.id)
                 ELSE Ready(e.id)
    /\ View' = Trace[i + 1].state

\* Violated once the whole trace is matched.
Unfinished == i < Len(Trace)
=============================================================================
