---------------------------- MODULE ReadsProof ----------------------------
(***************************************************************************)
(* TLAPS inductive step and safety theorems for Reads.tla under dynamic    *)
(* membership changes, leader rotations, observers, compaction and         *)
(* retirement; helper lemmas and invariant definitions are in              *)
(* ReadsLemmas.tla.                                                        *)
(***************************************************************************)
EXTENDS ReadsLemmas

LEMMA FInvNext == FInv /\ [RNext]_allvars => FInv'
<1> SUFFICES ASSUME FInv, [RNext]_allvars PROVE FInv' OBVIOUS
<1>t. RInvTypes BY DEF FInv
<1>r. RInv' BY <1>t, RNextRefinesNext, RInvNext DEF RInvTypes
<1>1. ASSUME NEW r \in Replicas, NEW s \in Slots, NEW v \in Values, RDecide(r, s, v) PROVE FInv'
  <2>1. PICK Q \in Maj(MembersAt(s, Known(r))) :
            /\ Decide(r, s, v)
            /\ reg' = [x \in Replicas |-> IF x \in Q THEN reg[x] \cup {s} ELSE reg[x]]
            /\ vreg' = [x \in Replicas |-> IF x \in Q THEN vreg[x] \ {s} ELSE vreg[x]]
            /\ UNCHANGED <<floor, rd>>
    BY <1>1 DEF RDecide
  <2>2. MembersAt(s, Known(r)) = MembersAt(s, Truth)
    BY <1>t, <2>1, InvAgree DEF Decide, RInvTypes, RInv, ViewAgree
  <2>3. decided' = [decided EXCEPT ![s] = v] /\ dlog' = dlog /\ decided[s] = None
    BY <2>1 DEF Decide
  <2>q. Q \subseteq Replicas /\ Q \cap Observers = {}
    BY <1>t, <2>2, MembersAtTruthProps DEF RInvTypes, RInv, Maj
  <2>4. RInvTypes' BY <1>t, <1>r, <2>1, <2>q DEF RInvTypes
  <2>o. ObserverNoRegisters'
    BY <1>t, <2>1, <2>q DEF RInvTypes, FInv, ObserverNoRegisters, Observers
  <2>5. DCovKeep BY <2>1, <2>3, <2>q, DCovGrow
  <2>6. \A q \in Q : DCov(q, s)' BY <2>1, <2>q DEF DCov
  <2>d. PICK tv : tv = Truth OBVIOUS
  <2>e. PICK tv2 : tv2 = Truth' OBVIOUS
  <2>7. /\ \A t \in Slots : decided[t] # None => decided'[t] # None /\ MembersAt(t, Truth)' = MembersAt(t, Truth)
        /\ MembersAt(s, Truth)' = MembersAt(s, Truth)
    BY <1>t, <2>1, <2>3, <2>d, <2>e, DecideTruth DEF RInvTypes, RInv, Inv
  <2>8. \A u \in Slots : decided'[u] # None => Covered(u)'
    <3> SUFFICES ASSUME NEW u \in Slots, decided'[u] # None PROVE Covered(u)' OBVIOUS
    <3>1. CASE u = s BY <2>2, <2>6, <2>7, <3>1 DEF Covered
    <3>2. CASE u # s
      <4>1. decided[u] # None BY <1>t, <2>3, <3>2 DEF RInvTypes, RInv, Inv
      <4>2. Covered(u) BY <4>1 DEF FInv
      <4> QED BY <1>t, <2>5, <2>7, <4>1, <4>2, CoveredKept DEF RInvTypes, RInv
    <3> QED BY <3>1, <3>2
  <2>9. \A i \in ReadIds : rd'[i].st = "open" => OpenOK(i)'
    BY <1>t, <2>1, <2>5, <2>7, OpenKept DEF FInv
  <2> QED BY <2>1, <2>4, <2>o, <2>8, <2>9 DEF FInv, ReadSafe
<1>2. ASSUME NEW r \in Replicas, NEW s \in Slots, Learn(r, s) /\ UNCHANGED rvars PROVE FInv'
  <2>1. RInvTypes' BY <1>2, <1>r, <1>t DEF RInvTypes, rvars
  <2>o. ObserverNoRegisters' BY <1>2 DEF FInv, ObserverNoRegisters, rvars
  <2>2. DCovKeep BY <1>2, DCovGrow DEF Learn, rvars
  <2> QED BY <1>2, <2>1, <2>o, <2>2, ReadsKept DEF Learn, rvars
<1>3. ASSUME NEW r \in Replicas, NEW s \in Slots, Record(r, s) PROVE FInv'
  <2>1. RInvTypes' BY <1>3, <1>r, <1>t DEF Record, RInvTypes
  <2>m. r \notin Observers
    BY <1>3, <1>t, MembersAtTruthProps DEF Record, RInvTypes, RInv
  <2>o. ObserverNoRegisters'
    BY <1>3, <1>t, <2>m DEF Record, RInvTypes, FInv, ObserverNoRegisters, Observers
  <2>2. DCovKeep BY <1>3, DCovGrow DEF Record
  <2> QED BY <1>3, <2>1, <2>o, <2>2, ReadsKept DEF Record
<1>4. ASSUME NEW r \in Replicas, NEW s \in Slots, DropRegister(r, s) PROVE FInv'
  <2>1. RInvTypes' BY <1>4, <1>r, <1>t DEF DropRegister, RInvTypes
  <2>o. ObserverNoRegisters'
    BY <1>4, <1>t DEF DropRegister, RInvTypes, FInv, ObserverNoRegisters, Observers
  <2>2. DCovKeep
    <3> SUFFICES ASSUME NEW q \in Replicas, NEW u \in Slots, DCov(q, u) PROVE DCov(q, u)'
      BY DEF DCovKeep
    <3>1. CASE q = r /\ u = s BY <1>4, <3>1 DEF DropRegister, DCov
    <3>2. CASE ~(q = r /\ u = s) BY <1>4, <3>2, <1>t DEF DropRegister, DCov, RInvTypes
    <3> QED BY <3>1, <3>2
  <2> QED BY <1>4, <2>1, <2>o, <2>2, ReadsKept DEF DropRegister
<1>5. ASSUME NEW r \in Replicas, Persist(r) /\ UNCHANGED rvars PROVE FInv'
  <2>1. RInvTypes' BY <1>5, <1>r, <1>t DEF RInvTypes, rvars
  <2>o. ObserverNoRegisters' BY <1>5 DEF FInv, ObserverNoRegisters, rvars
  <2>2. \A q \in Replicas : dlog[q] \subseteq dlog'[q] BY <1>5, <1>t DEF Persist, RInvTypes, RInv, Inv
  <2>3. DCovKeep BY <1>5, <2>2, DCovGrow DEF Persist, rvars
  <2> QED BY <1>5, <2>1, <2>o, <2>3, ReadsKept DEF Persist, rvars
<1>6. ASSUME NEW r \in Replicas, RCrash(r) PROVE FInv'
  <2>1. RInvTypes' BY <1>6, <1>r, <1>t DEF RCrash, RInvTypes
  <2>o. ObserverNoRegisters' BY <1>6, <1>t DEF RCrash, RInvTypes, FInv, ObserverNoRegisters, Observers
  <2>2. DCovKeep BY <1>6, DCovGrow DEF RCrash
  <2> QED BY <1>6, <2>1, <2>o, <2>2, ReadsKept DEF RCrash
<1>7. ASSUME NEW r \in Replicas, Retire(r) /\ UNCHANGED rvars PROVE FInv'
  <2>1. RInvTypes' BY <1>7, <1>r, <1>t DEF RInvTypes, rvars
  <2>o. ObserverNoRegisters' BY <1>7 DEF FInv, ObserverNoRegisters, rvars
  <2>2. DCovKeep BY <1>7, DCovGrow DEF Retire, rvars
  <2> QED BY <1>7, <2>1, <2>o, <2>2, ReadsKept DEF Retire, rvars
<1>8. ASSUME NEW r \in Replicas, PersistRegisters(r) PROVE FInv'
  <2>1. RInvTypes' BY <1>8, <1>r, <1>t DEF PersistRegisters, RInvTypes
  <2>o. ObserverNoRegisters'
    BY <1>8, <1>t DEF PersistRegisters, RInvTypes, FInv, ObserverNoRegisters, Observers
  <2>2. \A q \in Replicas : reg[q] \subseteq reg'[q] BY <1>8, <1>t DEF PersistRegisters, RInvTypes
  <2>3. DCovKeep BY <1>8, <2>2, DCovGrow DEF PersistRegisters
  <2> QED BY <1>8, <2>1, <2>o, <2>3, ReadsKept DEF PersistRegisters
<1>9. ASSUME NEW r \in Replicas, Compact(r) PROVE FInv'
  <2>1. Prefix(dlog[r]) \in 0..N BY <1>t, PrefixProps DEF RInvTypes, RInv, Inv
  <2>2. RInvTypes' BY <1>9, <1>r, <1>t, <2>1 DEF Compact, RInvTypes
  <2>o. ObserverNoRegisters'
    BY <1>9, <1>t DEF Compact, RInvTypes, FInv, ObserverNoRegisters, Observers
  <2>3. DCovKeep
    <3> SUFFICES ASSUME NEW q \in Replicas, NEW u \in Slots, DCov(q, u) PROVE DCov(q, u)'
      BY DEF DCovKeep
    <3>1. CASE q # r BY <1>9, <3>1, <1>t DEF Compact, DCov, RInvTypes
    <3>2. CASE q = r
      <4>1. floor'[r] = Prefix(dlog[r]) /\ floor[r] < Prefix(dlog[r])
            /\ reg'[r] = {t \in reg[r] : t >= Prefix(dlog[r])} /\ dlog' = dlog
        BY <1>9, <1>t DEF Compact, RInvTypes
      <4>2. u \in Nat /\ floor[r] \in Nat BY <1>t, MAssumptions DEF Slots, RInvTypes
      <4> QED BY <4>1, <4>2, <2>1, <3>2 DEF DCov
    <3> QED BY <3>1, <3>2
  <2> QED BY <1>9, <2>2, <2>o, <2>3, ReadsKept DEF Compact
<1>10. ASSUME NEW i \in ReadIds, NEW r \in Replicas, Request(i, r) PROVE FInv'
  <2> DEFINE new == [st |-> "open", at |-> r, before |-> {t \in Slots : decided[t] # None},
                     who |-> {}, k |-> 1, applied |-> 0]
  <2>1. rd' = [rd EXCEPT ![i] = new] /\ rd[i].st = "idle"
        /\ UNCHANGED <<decided, log, dlog, retired, vreg, reg, floor>>
    BY <1>10 DEF Request
  <2>2. rd'[i] = new /\ \A j \in ReadIds \ {i} : rd'[j] = rd[j] BY <2>1, <1>t DEF RInvTypes
  <2>3. RInvTypes' BY <2>1, <2>2, <1>r, <1>t DEF RInvTypes, ReadState
  <2>4. DCovKeep BY <2>1, DCovGrow
  <2>5. OpenOK(i)'
    <3>0. decided' = decided /\ \A x, t : DCov(x, t)' = DCov(x, t) BY <2>1 DEF DCov
    <3>1. \A t \in new.before : \A u \in 0..(t - LAG) : u \in new.before
      BY <1>t, MAssumptions DEF RInvTypes, RInv, DecidedBelow, Slots
    <3>2. \A t \in new.before : decided[t] # None /\ Covered(t) BY DEF FInv
    <3>3. \A t \in new.before :
              \E Q \in Maj(MembersAt(t, Truth)') :
                  /\ \A x \in Q : DCov(x, t)'
                  /\ \A x \in Q \cap new.who : t < new.k
      BY <3>0, <3>2 DEF Covered, Truth
    <3> QED BY <2>2, <3>0, <3>1, <3>2, <3>3 DEF OpenOK
  <2>6. \A j \in ReadIds \ {i} : (rd'[j].st = "open" => OpenOK(j)') /\ (rd'[j].st = "ready" =>
            \A t \in rd'[j].before : t < rd'[j].applied)
    BY <2>1, <2>2, <2>3, <2>4, OthersKept
  <2>7. \A s \in Slots : decided'[s] # None => Covered(s)'
    BY <1>t, <2>1, <2>4, CoveredKept DEF FInv, RInvTypes, RInv, Truth
  <2>o. ObserverNoRegisters' BY <2>1 DEF FInv, ObserverNoRegisters
  <2> QED BY <2>2, <2>3, <2>o, <2>5, <2>6, <2>7 DEF FInv, ReadSafe
<1>11. ASSUME NEW i \in ReadIds, NEW q \in Replicas, Answer(i, q) PROVE FInv'
  <2> DEFINE k2 == Max({rd[i].k, Mark(q)})
  <2>1. rd' = [rd EXCEPT ![i].who = @ \cup {q}, ![i].k = k2] /\ rd[i].st = "open"
        /\ UNCHANGED <<decided, log, dlog, retired, vreg, reg, floor>>
    BY <1>11 DEF Answer
  <2>0. rd[i] \in ReadState BY <1>t DEF RInvTypes
  <2>2. /\ rd'[i] = [rd[i] EXCEPT !.who = rd[i].who \cup {q}, !.k = k2]
        /\ \A j \in ReadIds \ {i} : rd'[j] = rd[j]
    BY <2>1, <1>t DEF RInvTypes
  <2>3. Mark(q) \in 0..N /\ rd[i].k \in Nat BY <1>t, MarkNat, <2>0 DEF ReadState
  <2>4. k2 \in Nat /\ rd[i].k <= k2 /\ Mark(q) <= k2
    <3>1. {rd[i].k, Mark(q)} \in SUBSET (0..(rd[i].k + N)) /\ rd[i].k + N \in Nat BY <2>3, MAssumptions
    <3>2. k2 \in {rd[i].k, Mark(q)} /\ \A x \in {rd[i].k, Mark(q)} : x <= k2 BY <3>1, MaxProps
    <3> QED BY <3>2, <2>3
  <2>5. /\ rd'[i].st = "open" /\ rd'[i].at = rd[i].at /\ rd'[i].before = rd[i].before
        /\ rd'[i].who = rd[i].who \cup {q} /\ rd'[i].k = k2
    BY <2>0, <2>1, <2>2 DEF ReadState
  <2>6. RInvTypes'
    <3>1. rd'[i] \in ReadState BY <2>0, <2>2, <2>4, <1>t DEF ReadState, RInvTypes
    <3>2. rd' \in [ReadIds -> ReadState] BY <3>1, <2>1, <2>2, <1>t DEF RInvTypes
    <3> QED BY <3>2, <2>1, <1>r, <1>t DEF RInvTypes
  <2>7. DCovKeep BY <2>1, DCovGrow
  <2>8. OpenOK(i)'
    <3>1. rd[i].at \in Replicas /\ rd[i].before \subseteq Slots
          /\ \A t \in rd[i].before : \A u \in 0..(t - LAG) : u \in rd[i].before
      BY <2>1, <2>0 DEF FInv, OpenOK, ReadState
    <3>2. \A t \in rd[i].before :
              \E Q \in Maj(MembersAt(t, Truth)) :
                  /\ \A x \in Q : DCov(x, t)
                  /\ \A x \in Q \cap rd'[i].who : t < rd'[i].k
      <4> SUFFICES ASSUME NEW t \in rd[i].before
                   PROVE  \E Q \in Maj(MembersAt(t, Truth)) :
                              /\ \A x \in Q : DCov(x, t)
                              /\ \A x \in Q \cap rd'[i].who : t < rd'[i].k
        OBVIOUS
      <4>1. PICK Q \in Maj(MembersAt(t, Truth)) :
                /\ \A x \in Q : DCov(x, t)
                /\ \A x \in Q \cap rd[i].who : t < rd[i].k
        BY <2>1 DEF FInv, OpenOK
      <4>2. t \in Slots /\ t \in Nat BY <3>1, MAssumptions DEF Slots
      <4>3. q \in Q => t < Mark(q) BY <4>1, <4>2, <1>t, CovMark
      <4>4. \A x \in Q \cap rd'[i].who : t < rd'[i].k
        BY <2>3, <2>4, <2>5, <4>1, <4>2, <4>3
      <4> QED BY <4>1, <4>4
    <3>3. \A t \in rd[i].before : decided[t] # None BY <2>1 DEF FInv, OpenOK
    <3>0. decided' = decided /\ \A x, t : DCov(x, t)' = DCov(x, t) BY <2>1 DEF DCov
    <3> QED BY <2>5, <3>0, <3>1, <3>2, <3>3 DEF OpenOK, Truth
  <2>9. \A j \in ReadIds \ {i} : (rd'[j].st = "open" => OpenOK(j)') /\ (rd'[j].st = "ready" =>
            \A t \in rd'[j].before : t < rd'[j].applied)
    BY <2>1, <2>2, <2>6, <2>7, OthersKept
  <2>10. \A s \in Slots : decided'[s] # None => Covered(s)'
    BY <1>t, <2>1, <2>7, CoveredKept DEF FInv, RInvTypes, RInv, Truth
  <2>o. ObserverNoRegisters' BY <2>1 DEF FInv, ObserverNoRegisters
  <2> QED BY <2>5, <2>6, <2>o, <2>8, <2>9, <2>10 DEF FInv, ReadSafe
<1>12. ASSUME NEW i \in ReadIds, Ready(i) PROVE FInv'
  <2> DEFINE r == rd[i].at
             p == Prefix(log[r])
  <2>1. rd' = [rd EXCEPT ![i].st = "ready", ![i].applied = p]
        /\ rd[i].st = "open"
        /\ p >= rd[i].k
        /\ \A E \in Covering(r, p) : 2 * Cardinality(rd[i].who \cap E) > Cardinality(E)
        /\ UNCHANGED <<decided, log, dlog, retired, vreg, reg, floor>>
    BY <1>12 DEF Ready
  <2>u. UNCHANGED <<decided, log, dlog, retired, vreg, reg, floor>> BY <1>12 DEF Ready
  <2>0. rd[i] \in ReadState BY <1>t DEF RInvTypes
  <2>2. /\ rd'[i] = [rd[i] EXCEPT !.st = "ready", !.applied = p]
        /\ \A j \in ReadIds \ {i} : rd'[j] = rd[j]
    BY <2>1, <1>t DEF RInvTypes
  <2>3. r \in Replicas BY <2>1 DEF FInv, OpenOK
  <2>4. p \in 0..N BY <2>3, <1>t, PrefixProps DEF RInvTypes, RInv, Inv
  <2>5. /\ rd'[i].st = "ready" /\ rd'[i].before = rd[i].before /\ rd'[i].applied = p
    BY <2>0, <2>2 DEF ReadState
  <2>6. \A t \in rd[i].before : t < p
    <3> SUFFICES ASSUME \E t \in rd[i].before : p <= t PROVE FALSE
      <4> SUFFICES ASSUME NEW t \in rd[i].before PROVE t < p OBVIOUS
      <4>1. t \in Nat /\ p \in Nat BY <2>0, <2>4, MAssumptions DEF ReadState, Slots
      <4> QED BY <4>1
    <3>1. rd[i].before \in SUBSET Slots
          /\ \A t \in rd[i].before : \A u \in 0..(t - LAG) : u \in rd[i].before
      BY <2>0, <2>1 DEF FInv, OpenOK, ReadState
    <3>2. p \in Nat BY <2>4
    <3>3. PICK s \in rd[i].before : p <= s /\ s < p + LAG
      <4> HIDE DEF p
      <4> QED BY <3>1, <3>2, SmallestUnapplied
    <3>4. s \in Slots BY <3>1
    <3>5. MembersAt(s, Truth) \in Covering(r, p)
      BY <1>t, <2>3, <3>3, <3>4, CoveringWindow DEF RInvTypes, RInv
    <3>6. 2 * Cardinality(rd[i].who \cap MembersAt(s, Truth)) > Cardinality(MembersAt(s, Truth))
      BY <2>1, <3>5
    <3>7. PICK Q \in Maj(MembersAt(s, Truth)) :
              /\ \A x \in Q : DCov(x, s)
              /\ \A x \in Q \cap rd[i].who : s < rd[i].k
      BY <2>1 DEF FInv, OpenOK
    <3>8. IsFiniteSet(MembersAt(s, Truth)) BY <1>t, <3>4, MembersAtTruthProps DEF RInvTypes, RInv
    <3>9. Q \cap (rd[i].who \cap MembersAt(s, Truth)) # {}
      BY <3>6, <3>7, <3>8, QuorumsMeet DEF Maj
    <3>10. s < rd[i].k BY <3>7, <3>9
    <3>11. s \in Nat /\ rd[i].k \in Nat BY <2>0, <3>4, MAssumptions DEF ReadState, Slots
    <3> QED BY <2>1, <3>2, <3>3, <3>10, <3>11
  <2>7. RInvTypes'
    <3>1. rd'[i] \in ReadState BY <2>0, <2>2, <2>4, <1>t DEF ReadState, RInvTypes
    <3>2. rd' \in [ReadIds -> ReadState] BY <3>1, <2>1, <2>2, <1>t DEF RInvTypes
    <3> QED BY <3>2, <2>u, <1>r, <1>t DEF RInvTypes
  <2>8. DCovKeep
    <3>1. floor' = floor /\ reg' = reg /\ dlog' = dlog BY <2>u
    <3> QED BY <3>1 DEF DCovKeep, DCov
  <2>9. \A j \in ReadIds \ {i} : (rd'[j].st = "open" => OpenOK(j)') /\ (rd'[j].st = "ready" =>
            \A t \in rd'[j].before : t < rd'[j].applied)
    BY <2>u, <2>2, <2>7, <2>8, OthersKept
  <2>10. \A s \in Slots : decided'[s] # None => Covered(s)'
    BY <1>t, <2>u, <2>8, CoveredKept DEF FInv, RInvTypes, RInv, Truth
  <2>o. ObserverNoRegisters' BY <2>u DEF FInv, ObserverNoRegisters
  <2> QED BY <2>5, <2>6, <2>7, <2>o, <2>9, <2>10 DEF FInv, ReadSafe
<1>13. CASE UNCHANGED allvars
  <2>1. RInvTypes' BY <1>13, <1>r, <1>t DEF allvars, RInvTypes
  <2>o. ObserverNoRegisters' BY <1>13 DEF FInv, ObserverNoRegisters, allvars
  <2>2. DCovKeep BY <1>13, DCovGrow DEF allvars
  <2> QED BY <1>13, <2>1, <2>o, <2>2, ReadsKept DEF allvars
<1> QED BY <1>1, <1>2, <1>3, <1>4, <1>5, <1>6, <1>7, <1>8, <1>9, <1>10, <1>11, <1>12, <1>13
    DEF RNext

THEOREM ReadsSafe == RSpec => []ReadSafe
<1>1. RInit => FInv BY InitFInv
<1>2. FInv /\ [RNext]_allvars => FInv' BY FInvNext
<1>3. FInv => ReadSafe BY DEF FInv
<1> QED BY <1>1, <1>2, <1>3, PTL DEF RSpec

THEOREM ObserverSafe == RSpec => [](ReadSafe /\ ObserverNoRegisters)
<1>1. RInit => FInv BY InitFInv
<1>2. FInv /\ [RNext]_allvars => FInv' BY FInvNext
<1>3. FInv => ReadSafe /\ ObserverNoRegisters BY DEF FInv
<1> QED BY <1>1, <1>2, <1>3, PTL DEF RSpec

THEOREM ReadsMembership == RSpec => [](ViewAgree /\ FreshInstalls /\ Recoverable)
<1>1. RInit => FInv BY InitFInv
<1>2. FInv /\ [RNext]_allvars => FInv' BY FInvNext
<1>3. FreshInstalls
  <2> SUFFICES ASSUME NEW t \in Slots, Folded(Truth)[t + 1].from = t + LAG
               PROVE  Truth[t].k = "change" /\ Truth[t].b = Pushes(Truth)[t]
    BY DEF FreshInstalls
  <2>1. PICK tv : tv = Truth OBVIOUS
  <2>2. t \in Nat BY MAssumptions DEF Slots
  <2>3. Truth[t].k = "change" /\ Truth[t].b = Folded(Truth)[t].gen BY <2>1, <2>2, FreshFold
  <2>4. Folded(Truth)[t].gen = Pushes(Truth)[t] BY <2>1, <2>2, GenCounts
  <2> QED BY <2>3, <2>4
<1>4. FInv => ViewAgree /\ FreshInstalls /\ Recoverable
  BY <1>3, InvAgree, InvRecoverable DEF FInv, RInvTypes, RInv
<1> QED BY <1>1, <1>2, <1>4, PTL DEF RSpec
=============================================================================
