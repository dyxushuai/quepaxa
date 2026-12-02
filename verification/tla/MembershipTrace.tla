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

\* Violated once the whole trace is matched.
Unfinished == i < Len(Trace)
=============================================================================
