---------------------------- MODULE EntriesTrace ----------------------------
(***************************************************************************)
(* Trace validation: does the Rust Replica implementation only do what     *)
(* Entries.tla allows? crates/quepaxa/src/replica/tla_traces/entries.rs    *)
(* drives real Replicas across forwarding, queue drops, resends, hedges    *)
(* (Late), target suspicion (Suspect/Hear), disk-stall StepAside/Back,     *)
(* contended slots, losing-batch handbacks (#185/#224 D2) and leader       *)
(* handover (D3), and logs every state step.                               *)
(*                                                                         *)
(* Each logged event must match Entries.tla's Init/Next and lead to the    *)
(* logged state, with four documented implementation details:              *)
(* 1. Forwarding (`Entries::route`) and receiving (`Replica::on_forward`)  *)
(*    drop entries already in `dedup`; `Entries::prune` drops unslotted    *)
(*    batches whose entries all committed.                                 *)
(* 2. Unacknowledged forwards are resent (`forwards.rs`, v0.10).           *)
(* 3. Decisions decide globally once at the winner (`DecideWin` /          *)
(*    `DecideLose`), while peers settle their own losing batches via       *)
(*    `LoseSlot` and the origin clears `fwd` when applying (`CommitWin`).  *)
(*                                                                         *)
(* Unfinished is violated once the whole trace is matched; TypeOK,         *)
(* AtMostOnce, NoSilentLoss and HeldDownstream are checked at every state. *)
(***************************************************************************)
EXTENDS Entries, TraceData, Sequences

VARIABLES i,           \* index of the last matched trace entry
          slot_winner  \* slot_winner[s]: replica whose proposal won slot s

View == [submitted |-> submitted, pending |-> pending, relayed |-> relayed,
         fwd |-> fwd, batches |-> batches, msgs |-> msgs, susp |-> susp,
         aside |-> aside, order |-> order, dedup |-> dedup, count |-> count,
         lost |-> lost, left |-> left]

TraceInit ==
    /\ i = 1
    /\ Init
    /\ slot_winner = [s \in Slots |-> Origin]
    /\ View = Trace[1].state

\* `route` strips entries already in `r`'s local `dedup` (which may lag global `dedup`).
ForwardLag(r, sent) ==
    /\ ~Direct(r) /\ pending[r] # {}
    /\ (pending[r] \ dedup) \subseteq sent /\ sent \subseteq pending[r]
    /\ msgs' = IF sent = {} THEN msgs ELSE msgs \cup {[to |-> Target(r), ents |-> sent]}
    /\ fwd' = IF r = Origin THEN fwd \cup sent ELSE fwd
    /\ pending' = [pending EXCEPT ![r] = {}]
    /\ UNCHANGED <<submitted, relayed, batches, susp, aside, order, dedup, count, lost, left,
                   slot_winner>>

\* `step_aside` keeping `keep` (`>= UNION Keep(b)`) when `r`'s local `dedup` lags global `dedup`.
StepAsideLag(r, keep) ==
    /\ left.aside > 0 /\ ~aside[r]
    /\ FirstUnsusp(r) = r /\ NextAfter(r) # r
    /\ (UNION {Keep(b) : b \in batches[r]}) \subseteq keep
    /\ keep \subseteq (UNION {b.ents : b \in batches[r]})
    /\ left' = [left EXCEPT !.aside = @ - 1]
    /\ aside' = [aside EXCEPT ![r] = TRUE]
    /\ pending' = [pending EXCEPT ![r] = @ \cup relayed[r] \cup keep]
    /\ relayed' = [relayed EXCEPT ![r] = {}]
    /\ batches' = [batches EXCEPT ![r] = {[b EXCEPT !.handed = TRUE] : b \in Slotted(r)}]
    /\ UNCHANGED <<submitted, fwd, msgs, susp, order, dedup, count, lost, slot_winner>>

\* `on_forward` strips entries already in `r`'s local `dedup` (which may lag global `dedup`).
ReceiveLag(m, kept) ==
    LET r == m.to IN
    /\ m \in msgs
    /\ (m.ents \ dedup) \subseteq kept /\ kept \subseteq m.ents
    /\ msgs' = msgs \ {m}
    /\ IF Leads(r) \/ aside[r]
       THEN pending' = [pending EXCEPT ![r] = @ \cup kept] /\ UNCHANGED relayed
       ELSE relayed' = [relayed EXCEPT ![r] = @ \cup kept] /\ UNCHANGED pending
    /\ UNCHANGED <<submitted, fwd, batches, susp, aside, order, dedup, count, lost, left,
                   slot_winner>>

DeliverLag(m, kept) == m.to # Origin /\ ReceiveLag(m, kept)
DeputyHandBackLag(m, kept) == m.to = Origin /\ ReceiveLag(m, kept)

\* `drive` when `r`'s local queues hold entries already committed globally (`take_ents \subseteq dedup`).
DriveLag(r, s, take_ents) ==
    LET live == {b \in batches[r] : b.slot # NoSlot \/ b.ents \ dedup # {}}
        take == relayed[r] \cup (IF Direct(r) THEN pending[r] ELSE {})
        contended == \E q \in Replicas \ {r} : InSlot(q, s) # {}
        starts == take_ents \ dedup # {}
    IN /\ Cardinality({b \in live : b.slot # NoSlot}) < Cap(r)
       /\ InSlot(r, s) = {}
       /\ take # {}
       /\ (take \ dedup) \subseteq take_ents /\ take_ents \subseteq take
       /\ starts /\ contended => left.loss > 0
       /\ left' = IF starts /\ contended THEN [left EXCEPT !.loss = @ - 1] ELSE left
       /\ batches' = [batches EXCEPT ![r] = live \cup
             (IF take_ents = {} THEN {} ELSE {[ents |-> take_ents, slot |-> s, handed |-> FALSE]})]
       /\ relayed' = [relayed EXCEPT ![r] = {}]
       /\ pending' = [pending EXCEPT ![r] = IF Direct(r) THEN {} ELSE @]
       /\ UNCHANGED <<submitted, fwd, msgs, susp, aside, order, dedup, count, lost, slot_winner>>

\* `resend_forwards`: unacknowledged forwarded entries sent again to the same target.
ResendForward(to, ents) ==
    /\ ~Direct(Origin) /\ to = Target(Origin)
    /\ ents # {} /\ ents \subseteq fwd
    /\ msgs' = msgs \cup {[to |-> to, ents |-> ents]}
    /\ UNCHANGED <<submitted, pending, relayed, fwd, batches, susp, aside, order, dedup,
                   count, lost, left, slot_winner>>

\* `entries::prune`: drops unslotted batches whose entries are all committed.
PruneDead(r) ==
    /\ batches' = [batches EXCEPT ![r] = {b \in @ : b.slot # NoSlot \/ b.ents \ dedup # {}}]
    /\ UNCHANGED <<submitted, pending, relayed, fwd, msgs, susp, aside, order, dedup,
                   count, lost, left, slot_winner>>

\* Winner `w` decides slot `s` with its own batch (`is_batch = TRUE`), applying `dedup` and
\* `count`; `applied_here` removes the batch from `batches[w]` and (`resolve_fwd`) clears `fwd`.
DecideWin(s, w, applied_here, resolve_fwd) ==
    /\ ~aside[w]
    /\ \E v \in InSlot(w, s) :
         /\ dedup' = dedup \cup v.ents
         /\ count' = [e \in E |-> IF e \in v.ents \ dedup THEN count[e] + 1 ELSE count[e]]
         /\ fwd' = IF resolve_fwd THEN fwd \ v.ents ELSE fwd
         /\ batches' = IF applied_here THEN [batches EXCEPT ![w] = @ \ {v}] ELSE batches
         /\ slot_winner' = [slot_winner EXCEPT ![s] = w]
    /\ UNCHANGED <<submitted, pending, relayed, msgs, susp, aside, order, lost, left>>

\* Slot `s` decides a value from outside `E` (empty takeover or another member's payload).
DecideLose(s, w, has_batch) ==
    /\ has_batch => (left.loss > 0 /\ \E r \in Replicas : InSlot(r, s) # {})
    /\ left' = IF has_batch THEN [left EXCEPT !.loss = @ - 1] ELSE left
    /\ slot_winner' = [slot_winner EXCEPT ![s] = w]
    /\ UNCHANGED <<submitted, pending, relayed, fwd, batches, msgs, susp, aside, order,
                   dedup, count, lost>>

\* Replica `r` settles its losing batch in slot `s` (`lost_slot` / `lost_slot_kept`).
LoseSlot(r, s, keep, dec_r) ==
    /\ InSlot(r, s) # {}
    /\ dec_r => (slot_winner[s] = Target(r))
    /\ \E b \in InSlot(r, s) :
         /\ (b.ents \ dedup) \subseteq keep
         /\ keep \subseteq b.ents
         /\ IF Direct(r)
            THEN /\ batches' = [batches EXCEPT ![r] = (@ \ {b}) \cup {[b EXCEPT !.slot = NoSlot]}]
                 /\ UNCHANGED <<pending, relayed>>
            ELSE LET mine == IF r = Origin THEN keep ELSE {}
                     others == IF r = Origin \/ b.handed THEN {} ELSE keep
                 IN /\ batches' = [batches EXCEPT ![r] = @ \ {b}]
                    /\ pending' = [pending EXCEPT ![r] = @ \cup mine \cup (IF dec_r THEN others ELSE {})]
                    /\ relayed' = [relayed EXCEPT ![r] = @ \cup (IF dec_r THEN {} ELSE others)]
    /\ UNCHANGED <<submitted, fwd, msgs, susp, aside, order, dedup, count, lost, left,
                   slot_winner>>

\* Replica `r` applies slot `s` later (`emit_commits`), dropping its winning batch if unapplied
\* and resolving any committed own entries from `fwd` when `r = Origin`.
CommitWin(r, s, resolve_fwd, ents) ==
    /\ ents \subseteq dedup
    /\ fwd' = IF resolve_fwd /\ r = Origin THEN fwd \ ents ELSE fwd
    /\ batches' = [batches EXCEPT ![r] =
          {b \in @ : ~(b.slot = s /\ b.ents = ents)}]
    /\ UNCHANGED <<submitted, pending, relayed, msgs, susp, aside, order, dedup, count,
                   lost, left, slot_winner>>

TraceNext ==
    /\ i < Len(Trace)
    /\ i' = i + 1
    /\ LET e == Trace[i + 1].event
       IN CASE e.kind = "submit" ->
                 Submit(e.e) /\ UNCHANGED slot_winner
            [] e.kind = "forward" ->
                 IF pending[e.r] \cap dedup = {} /\ e.sent = pending[e.r]
                 THEN Forward(e.r) /\ UNCHANGED slot_winner
                 ELSE ForwardLag(e.r, e.sent)
            [] e.kind = "deliver" ->
                 IF e.m.ents \cap dedup = {} /\ e.kept = e.m.ents
                 THEN Deliver(e.m) /\ UNCHANGED slot_winner
                 ELSE DeliverLag(e.m, e.kept)
            [] e.kind = "hand_back" ->
                 IF e.m.ents \cap dedup = {} /\ e.kept = e.m.ents
                 THEN DeputyHandBack(e.m) /\ UNCHANGED slot_winner
                 ELSE DeputyHandBackLag(e.m, e.kept)
            [] e.kind = "resend" ->
                 ResendForward(e.to, e.ents)
            [] e.kind = "drop" ->
                 Drop(e.m) /\ UNCHANGED slot_winner
            [] e.kind = "drive" ->
                 IF \/ \E b \in batches[e.r] : b.slot = NoSlot /\ b.ents \ dedup # {}
                    \/ \A e2 \in (relayed[e.r] \cup (IF Direct(e.r) THEN pending[e.r] ELSE {})) : e2 \notin dedup
                 THEN Drive(e.r, e.s) /\ UNCHANGED slot_winner
                 ELSE DriveLag(e.r, e.s, e.take)
            [] e.kind = "prune" ->
                 PruneDead(e.r)
            [] e.kind = "decide_win" ->
                 DecideWin(e.s, e.w, e.applied_here, e.resolve_fwd)
            [] e.kind = "decide_lose" ->
                 DecideLose(e.s, e.w, e.has_batch)
            [] e.kind = "lose_slot" ->
                 LoseSlot(e.r, e.s, e.keep, e.dec_r)
            [] e.kind = "commit_win" ->
                 CommitWin(e.r, e.s, e.resolve_fwd, e.ents)
            [] e.kind = "step_aside" ->
                 IF \A b \in batches[e.r] : Keep(b) = b.ents
                 THEN StepAside(e.r) /\ UNCHANGED slot_winner
                 ELSE StepAsideLag(e.r, e.keep)
            [] e.kind = "back" ->
                 Back(e.r) /\ UNCHANGED slot_winner
            [] e.kind = "late" ->
                 Late(e.e) /\ UNCHANGED slot_winner
            [] e.kind = "suspect" ->
                 Suspect /\ UNCHANGED slot_winner
            [] e.kind = "hear" ->
                 Hear(e.n) /\ UNCHANGED slot_winner
            [] e.kind = "handover" ->
                 Handover /\ UNCHANGED slot_winner
    /\ View' = Trace[i + 1].state

\* Violated once the whole trace is matched.
Unfinished == i < Len(Trace)
=============================================================================
