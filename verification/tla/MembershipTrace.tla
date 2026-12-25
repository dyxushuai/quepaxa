-------------------------- MODULE MembershipTrace --------------------------
(***************************************************************************)
(* Trace validation: does the Rust Replica implementation only do what     *)
(* Membership.tla allows? crates/quepaxa/src/replica/tla_traces/ drives    *)
(* real Replicas over a faulty network and async disks (crashes, torn      *)
(* writes, grow/shrink, leader-order changes, rotations and retirement)    *)
(* and logs every abstract state transition.                               *)
(*                                                                         *)
(* Each logged event must match Membership.tla's Init/Next and lead to the *)
(* logged state. One exception: async disk pipelining and torn writes on   *)
(* crash can make a subset S of log[r] (containing dlog[r]) durable before *)
(* later in-memory decisions; MembershipRecover.tla proves RInv holds for  *)
(* any dlog[r] \subseteq S \subseteq log[r].                               *)
(*                                                                         *)
(* The invariant Unfinished is violated exactly when the whole trace is    *)
(* matched, which accepts it; otherwise TLC stops at the first event the   *)
(* spec does not allow.                                                    *)
(***************************************************************************)
EXTENDS Membership, TraceData, Sequences

VARIABLE i  \* index of the last matched trace entry

View == [decided |-> decided, log |-> log, dlog |-> dlog, retired |-> retired]

TraceInit ==
    /\ i = 1
    /\ Init
    /\ View = Trace[1].state

\* Async disk pipelining or a torn write on crash may persist a prefix of pending
\* writes while newer slots are already in log[r] (dlog[r] \subset S \subseteq log[r]).
PersistPartial(r, S) ==
    /\ r \notin retired
    /\ dlog[r] \subseteq S
    /\ dlog[r] # S
    /\ S \subseteq log[r]
    /\ dlog' = [dlog EXCEPT ![r] = S]
    /\ UNCHANGED <<decided, log, retired>>

TraceNext ==
    /\ i < Len(Trace)
    /\ i' = i + 1
    /\ LET e == Trace[i + 1].event
       IN CASE e.kind = "decide"  -> Decide(e.r, e.s, e.v)
            [] e.kind = "learn"   -> Learn(e.r, e.s)
            [] e.kind = "persist" ->
                 IF e.s = log[e.r] THEN Persist(e.r) ELSE PersistPartial(e.r, e.s)
            [] e.kind = "crash"   -> Crash(e.r)
            [] e.kind = "retire"  -> Retire(e.r)
    /\ View' = Trace[i + 1].state

\* Strict single-pass evaluation via singleton-set binding so Truth, Known(r),
\* and the 0..N folded schedule are materialized once per state instead of
\* re-evaluated by name inside nested quantifiers. Checks exact equivalents of
\* ViewAgree, FreshInstalls, and RecoverableFast over finite domain 0..N.
TraceFolded(val) ==
    LET f[n \in 0..N] == IF n = 0 THEN Start ELSE FoldStep(f[n - 1], n - 1, val)
    IN f

TraceMemOf(f, s) == LET st == f[s] IN IF st.from <= s THEN st.nxt ELSE st.cur

TraceInvariants ==
    \A valT \in {Truth} :
      \A fT \in {TraceFolded(valT)} :
        \A memT \in {[t \in 0..N |-> TraceMemOf(fT, t)]} :
          /\ \A r \in Replicas :
               r \notin retired =>
                 \A p \in {Prefix(log[r])} :
                   \A valK \in {Known(r)} :
                     \A fK \in {TraceFolded(valK)} :
                       \A s \in Slots :
                         (s \notin log[r] /\ s < p + LAG) => TraceMemOf(fK, s) = memT[s]
          /\ \A pushes \in {LET g[n \in 0..N] ==
                              IF n = 0 THEN 0
                              ELSE g[n - 1] + (IF Schedules(fT[n - 1], n - 1, valT) THEN 1 ELSE 0)
                            IN g} :
               \A t \in Slots : fT[t + 1].from = t + LAG =>
                 valT[t].k = "change" /\ valT[t].b = pushes[t]
          /\ \A cur \in {fT[N]} :
               \A suffix \in {LET suf[s \in 0..N] ==
                                IF s = N THEN {memT[N], cur.cur, cur.nxt}
                                ELSE {memT[s]} \cup suf[s + 1]
                              IN suf} :
                 \A s \in Slots : decided[s] # None =>
                   \A D \in SUBSET Replicas :
                     LET gone == retired \cup D
                     IN \/ \E r \in Replicas \ gone : s \in dlog[r]
                        \/ 2 * Cardinality(memT[s] \ gone) > Cardinality(memT[s])
                        \/ \E E \in suffix[s] : ~(2 * Cardinality(D \cap E) < Cardinality(E))

\* Violated once the whole trace is matched.
Unfinished == i < Len(Trace)
=============================================================================
