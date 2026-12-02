---------------------------- MODULE ReadsLemmas -----------------------------
(***************************************************************************)
(* TLAPS proof of Reads.tla's ReadSafe and ObserverNoRegisters for any     *)
(* number of replicas (including non-voting observers in                   *)
(* Replicas \ (InitMembers \cup UNION Changes)), slots, LAG >= 1,          *)
(* membership changes (Changes), leader rotations (Rotate), crashes,       *)
(* register compaction and retired replicas.                               *)
(*                                                                         *)
(* Every step of RNext refines [Next]_vars of Membership.tla, so           *)
(* MembershipProof.tla's ViewAgree and FreshInstalls and                   *)
(* MembershipRecover.tla's RInv (with DecidedBelow and Recoverable) hold   *)
(* throughout. A decided slot s was recorded durably by a majority of      *)
(* MembersAt(s, Truth) (matching Known(r) by ViewAgree), and stays covered *)
(* there (DCov), even across register drops, compaction and retirement.    *)
(*                                                                         *)
(* An open read tracks that each slot in rd[i].before is covered at a      *)
(* majority of its own MembersAt(t, Truth) whose answers so far exceed t,  *)
(* and that rd[i].before is downward-closed by LAG (from DecidedBelow).    *)
(* When Ready fires at applied prefix p, any unapplied s in rd[i].before   *)
(* has a smallest element s >= p, forcing s < p + LAG. By WindowEff and    *)
(* PrefixAgree, MembersAt(s, PrefixKnown(r)) = MembersAt(s, Truth), which  *)
(* therefore lies in Covering(r, p), so Ready's answering majority meets   *)
(* s's covering majority and forces s < k <= p, a contradiction.           *)
(***************************************************************************)
EXTENDS Reads, MembershipRecover

-----------------------------------------------------------------------------
(* Cluster member sets and window agreement *)

ClusterMembers == InitMembers \cup UNION Changes

LEMMA FoldedCluster ==
    ASSUME NEW val, \A t \in Slots : val[t].m \subseteq ClusterMembers
    PROVE  \A n \in 0..N :
               Folded(val)[n].cur \subseteq ClusterMembers
               /\ Folded(val)[n].nxt \subseteq ClusterMembers
<1> DEFINE P(n) ==
               n <= N =>
                   Folded(val)[n].cur \subseteq ClusterMembers
                   /\ Folded(val)[n].nxt \subseteq ClusterMembers
<1>1. P(0) BY FoldedDef DEF Start, ClusterMembers
<1>2. \A n \in Nat : P(n) => P(n + 1)
  <2> SUFFICES ASSUME NEW n \in Nat, P(n), n + 1 <= N
               PROVE  Folded(val)[n + 1].cur \subseteq ClusterMembers
                      /\ Folded(val)[n + 1].nxt \subseteq ClusterMembers
    OBVIOUS
  <2> DEFINE st == Folded(val)[n]
  <2>1. Folded(val)[n + 1] = FoldStep(st, n, val) /\ IsSt(st) BY FoldedDef, FoldedShape
  <2>2. val[n].m \subseteq ClusterMembers BY MAssumptions DEF Slots
  <2>3. st.cur \subseteq ClusterMembers /\ st.nxt \subseteq ClusterMembers BY MAssumptions
  <2>4. /\ Folded(val)[n + 1].cur = IF st.from <= n THEN st.nxt ELSE st.cur
        /\ Folded(val)[n + 1].nxt = IF Installs(st, n, val) THEN val[n].m ELSE st.nxt
    BY <2>1, StepFields
  <2> QED BY <2>2, <2>3, <2>4
<1> HIDE DEF P
<1>3. \A n \in Nat : P(n) BY <1>1, <1>2, NatInduction
<1> QED BY <1>3, MAssumptions DEF P

LEMMA MembersAtTruthProps ==
    ASSUME Inv, NEW s \in Slots
    PROVE  /\ MembersAt(s, Truth) \subseteq ClusterMembers
           /\ MembersAt(s, Truth) \subseteq Replicas
           /\ IsFiniteSet(MembersAt(s, Truth))
           /\ MembersAt(s, Truth) \cap Observers = {}
<1>1. \A v \in Values : v.m \subseteq ClusterMembers
  BY ValueKinds DEF Write, Miss, ClusterMembers
<1>2. \A t \in Slots : Truth[t].m \subseteq ClusterMembers
  BY <1>1 DEF Inv, Truth, Write, ClusterMembers
<1>3. PICK tv : tv = Truth OBVIOUS
<1>4. \A n \in 0..N : Folded(tv)[n].cur \subseteq ClusterMembers
                      /\ Folded(tv)[n].nxt \subseteq ClusterMembers
  BY <1>2, <1>3, FoldedCluster
<1>5. s \in 0..N BY MAssumptions DEF Slots
<1>6. MembersAt(s, Truth) \subseteq ClusterMembers BY <1>3, <1>4, <1>5 DEF MembersAt
<1>7. ClusterMembers \subseteq Replicas BY RAssumptions DEF ClusterMembers
<1>8. MembersAt(s, Truth) \subseteq Replicas BY <1>6, <1>7
<1>9. IsFiniteSet(MembersAt(s, Truth)) BY <1>8, RAssumptions, FS_Subset
<1>10. MembersAt(s, Truth) \cap Observers = {} BY <1>6 DEF Observers, ClusterMembers
<1> QED BY <1>6, <1>8, <1>9, <1>10

\* Any unapplied slot within LAG of r's commit index uses Truth's members in Covering(r, p).
LEMMA CoveringWindow ==
    ASSUME Inv, NEW r \in Replicas, NEW s \in Slots,
           Prefix(log[r]) <= s, s < Prefix(log[r]) + LAG
    PROVE  MembersAt(s, Truth) \in Covering(r, Prefix(log[r]))
<1> DEFINE p == Prefix(log[r])
<1>1. p \in 0..N /\ \A t \in 0..(p - 1) : t \in log[r] BY PrefixProps DEF Inv
<1>2. s \in Nat /\ s \in p..(N - 1) BY <1>1, MAssumptions DEF Slots
<1>3. PICK pv : pv = PrefixKnown(r) OBVIOUS
<1>4. PICK tv : tv = Truth OBVIOUS
<1>5. \A t \in 0..(p - 1) : pv[t] = tv[t]
  <2> SUFFICES ASSUME NEW t \in 0..(p - 1) PROVE pv[t] = tv[t] OBVIOUS
  <2>1. t \in log[r] /\ t \in Slots BY <1>1, MAssumptions DEF Slots
  <2>2. decided[t] # None BY <2>1 DEF Inv, Decided
  <2> QED BY <1>1, <1>3, <1>4, <2>1, <2>2 DEF PrefixKnown, Truth
<1>6. Folded(pv)[p] = Folded(tv)[p] BY <1>1, <1>3, <1>4, <1>5, MAssumptions, PrefixAgree
<1>7. Eff(Folded(pv)[s], s) = Eff(Folded(pv)[p], s)
      /\ Eff(Folded(tv)[s], s) = Eff(Folded(tv)[p], s)
  BY <1>1, <1>2, MAssumptions, WindowEff
<1>8. MembersAt(s, pv) = MembersAt(s, tv) BY <1>6, <1>7 DEF MembersAt, Eff
<1> QED BY <1>2, <1>3, <1>4, <1>8 DEF Covering

\* A LAG-closed subset of Slots with an element >= p has one in p..(p + LAG - 1).
LEMMA SmallestUnapplied ==
    ASSUME NEW p \in Nat, NEW S \in SUBSET Slots,
           \A t \in S : \A u \in 0..(t - LAG) : u \in S,
           \E t \in S : p <= t
    PROVE  \E s \in S : p <= s /\ s < p + LAG
<1> DEFINE P(n) == n \in S /\ p <= n
<1>1. \E t \in Nat : P(t) BY MAssumptions DEF Slots
<1>2. \E s \in Nat : P(s) /\ \A j \in 0..(s - 1) : ~P(j)
  <2> HIDE DEF P
  <2> QED BY <1>1, SmallestNatural
<1>3. PICK s \in Nat : P(s) /\ \A j \in 0..(s - 1) : ~P(j) BY <1>2
<1>4. s \in S /\ p <= s BY <1>3 DEF P
<1>5. CASE s < LAG
  <2>1. s < p + LAG BY <1>5, MAssumptions
  <2> QED BY <1>4, <2>1
<1>6. CASE s >= LAG
  <2>1. s - LAG \in 0..(s - LAG) /\ s - LAG \in 0..(s - 1) BY <1>6, MAssumptions
  <2>2. s - LAG \in S BY <1>4, <2>1
  <2>3. ~(p <= s - LAG) BY <1>3, <2>1, <2>2 DEF P
  <2>4. s < p + LAG BY <2>3, MAssumptions
  <2> QED BY <1>4, <2>4
<1> QED BY <1>5, <1>6, MAssumptions

-----------------------------------------------------------------------------
(* Arithmetic and sets *)

LEMMA MaxProps ==
    ASSUME NEW n \in Nat, NEW S \in SUBSET (0..n), S # {}
    PROVE  Max(S) \in S /\ \A x \in S : x <= Max(S)
<1> DEFINE P(m) == \A T \in SUBSET (0..m) : T # {} => \E y \in T : \A x \in T : x <= y
<1>1. P(0) OBVIOUS
<1>2. \A m \in Nat : P(m) => P(m + 1)
  <2> SUFFICES ASSUME NEW m \in Nat, P(m), NEW T \in SUBSET (0..(m + 1)), T # {}
               PROVE  \E y \in T : \A x \in T : x <= y
    OBVIOUS
  <2>1. CASE m + 1 \in T BY <2>1
  <2>2. CASE m + 1 \notin T
    <3>1. T \in SUBSET (0..m) BY <2>2
    <3> QED BY <3>1
  <2> QED BY <2>1, <2>2
<1> HIDE DEF P
<1>3. \A m \in Nat : P(m) BY <1>1, <1>2, NatInduction
<1>4. \E y \in S : \A x \in S : x <= y BY <1>3 DEF P
<1> QED BY <1>4 DEF Max

LEMMA QuorumsMeet ==
    ASSUME NEW E, IsFiniteSet(E), NEW Q \in SUBSET E, NEW A \in SUBSET E,
           2 * Cardinality(Q) > Cardinality(E), 2 * Cardinality(A) > Cardinality(E)
    PROVE  Q \cap A # {}
<1> SUFFICES ASSUME Q \cap A = {} PROVE FALSE OBVIOUS
<1>1. IsFiniteSet(Q) /\ IsFiniteSet(A) BY FS_Subset
<1>2. Cardinality(Q \cup A) = Cardinality(Q) + Cardinality(A) - Cardinality(Q \cap A)
  BY <1>1, FS_Union
<1>3. Cardinality(Q \cap A) = 0 BY FS_EmptySet
<1>4. Cardinality(Q \cup A) <= Cardinality(E) BY <1>1, FS_Subset
<1>5. Cardinality(Q) \in Nat /\ Cardinality(A) \in Nat /\ Cardinality(E) \in Nat
  BY <1>1, FS_CardinalityType
<1> QED BY <1>2, <1>3, <1>4, <1>5

-----------------------------------------------------------------------------
(* The invariant *)

\* Slot s is covered by what q holds durably.
DCov(q, s) == s < floor[q] \/ s \in reg[q] \/ s \in dlog[q]

ReadState == [st : {"idle", "open", "ready"}, at : Replicas \cup {0}, before : SUBSET Slots,
              who : SUBSET Replicas, k : Nat, applied : Nat]

RInvTypes ==
    /\ RInv
    /\ vreg \in [Replicas -> SUBSET Slots]
    /\ reg \in [Replicas -> SUBSET Slots]
    /\ floor \in [Replicas -> 0..N]
    /\ rd \in [ReadIds -> ReadState]

\* Every decided slot is durably covered at a majority of its own members.
Covered(s) == \E Q \in Maj(MembersAt(s, Truth)) : \A q \in Q : DCov(q, s)

\* An open read: before is LAG-closed, and every slot in before is covered at a majority of
\* its own members whose answers so far all exceed it.
OpenOK(i) ==
    /\ rd[i].at \in Replicas
    /\ \A t \in rd[i].before : \A u \in 0..(t - LAG) : u \in rd[i].before
    /\ \A t \in rd[i].before :
           /\ decided[t] # None
           /\ \E Q \in Maj(MembersAt(t, Truth)) :
                  /\ \A q \in Q : DCov(q, t)
                  /\ \A q \in Q \cap rd[i].who : t < rd[i].k

FInv ==
    /\ RInvTypes
    /\ ObserverNoRegisters
    /\ \A s \in Slots : decided[s] # None => Covered(s)
    /\ \A i \in ReadIds : rd[i].st = "open" => OpenOK(i)
    /\ ReadSafe

-----------------------------------------------------------------------------
(* Marks *)

\* What q answers: the largest of a nonempty set of 0..N.
LEMMA MarkProps ==
    ASSUME RInvTypes, NEW q \in Replicas
    PROVE  LET held == vreg[q] \cup reg[q] \cup {t \in log[q] : t >= floor[q]}
               S == {floor[q]} \cup {t + 1 : t \in held}
           IN  /\ Mark(q) \in S /\ \A x \in S : x <= Mark(q)
               /\ Mark(q) \in 0..N
<1> DEFINE held == vreg[q] \cup reg[q] \cup {t \in log[q] : t >= floor[q]}
           S == {floor[q]} \cup {t + 1 : t \in held}
<1>1. held \subseteq Slots /\ floor[q] \in 0..N BY DEF RInvTypes, RInv, Inv
<1>2. S \in SUBSET (0..N) /\ S # {} BY <1>1, MAssumptions DEF Slots
<1>3. Max(S) \in S /\ \A x \in S : x <= Max(S) BY <1>2, MaxProps, MAssumptions
<1> QED BY <1>2, <1>3 DEF Mark

\* What q answers exceeds every slot it covers.
LEMMA CovMark ==
    ASSUME RInvTypes, NEW q \in Replicas, NEW s \in Slots, DCov(q, s)
    PROVE  s < Mark(q)
<1> DEFINE held == vreg[q] \cup reg[q] \cup {t \in log[q] : t >= floor[q]}
           S == {floor[q]} \cup {t + 1 : t \in held}
<1>1. Mark(q) \in 0..N /\ \A x \in S : x <= Mark(q) BY MarkProps
<1>2. s \in Nat /\ floor[q] \in Nat BY MAssumptions DEF Slots, RInvTypes
<1>3. CASE s < floor[q]
  <2>1. floor[q] \in S OBVIOUS
  <2> QED BY <1>1, <1>2, <1>3, <2>1
<1>4. CASE s \in held
  <2>1. s + 1 \in S BY <1>4
  <2> QED BY <1>1, <1>2, <1>4, <2>1
<1>5. dlog[q] \subseteq log[q] BY DEF RInvTypes, RInv
<1> QED BY <1>2, <1>3, <1>4, <1>5 DEF DCov

LEMMA MarkNat ==
    ASSUME RInvTypes, NEW q \in Replicas
    PROVE  Mark(q) \in 0..N
BY MarkProps

-----------------------------------------------------------------------------
(* Refinement of Membership and FInv inductiveness *)

LEMMA RNextRefinesNext == RInv /\ [RNext]_allvars => [Next]_vars
<1> SUFFICES ASSUME RInv, [RNext]_allvars PROVE [Next]_vars OBVIOUS
<1>1. ASSUME NEW r \in Replicas, NEW s \in Slots, NEW v \in Values, RDecide(r, s, v) PROVE Next
  BY <1>1 DEF RDecide, Next
<1>2. ASSUME NEW r \in Replicas, NEW s \in Slots, Learn(r, s) /\ UNCHANGED rvars PROVE Next
  BY <1>2 DEF Next
<1>3. ASSUME NEW r \in Replicas, Persist(r) /\ UNCHANGED rvars PROVE Next
  BY <1>3 DEF Next
<1>4. ASSUME NEW r \in Replicas, Retire(r) /\ UNCHANGED rvars PROVE Next
  BY <1>4 DEF Next
<1>5. ASSUME NEW r \in Replicas, RCrash(r) PROVE [Next]_vars
  <2>1. CASE log[r] # dlog[r] BY <1>5, <2>1 DEF RCrash, Crash, Next
  <2>2. CASE log[r] = dlog[r]
    <3>1. log \in [Replicas -> SUBSET Slots] BY DEF RInv, Inv
    <3>2. log' = log BY <1>5, <2>2, <3>1 DEF RCrash
    <3> QED BY <1>5, <3>2 DEF RCrash, vars
  <2> QED BY <2>1, <2>2
<1>6. ASSUME NEW r \in Replicas, NEW s \in Slots, Record(r, s) PROVE UNCHANGED vars
  BY <1>6 DEF Record, vars
<1>7. ASSUME NEW r \in Replicas, NEW s \in Slots, DropRegister(r, s) PROVE UNCHANGED vars
  BY <1>7 DEF DropRegister, vars
<1>8. ASSUME NEW r \in Replicas, PersistRegisters(r) \/ Compact(r) PROVE UNCHANGED vars
  BY <1>8 DEF PersistRegisters, Compact, vars
<1>9. ASSUME NEW i \in ReadIds, Ready(i) \/ \E r \in Replicas : Request(i, r) \/ Answer(i, r)
      PROVE  UNCHANGED vars
  BY <1>9 DEF Ready, Request, Answer, vars
<1>10. CASE UNCHANGED allvars BY <1>10 DEF allvars, vars
<1> QED BY <1>1, <1>2, <1>3, <1>4, <1>5, <1>6, <1>7, <1>8, <1>9, <1>10 DEF RNext

LEMMA InitFInv == RInit => FInv
<1> SUFFICES ASSUME RInit PROVE FInv OBVIOUS
<1>1. RInv BY RInvInit DEF RInit
<1>2. RInvTypes BY <1>1, MAssumptions DEF RInit, RInvTypes, Idle, ReadState
<1>3. ObserverNoRegisters BY DEF RInit, ObserverNoRegisters, Observers
<1> QED BY <1>1, <1>2, <1>3 DEF RInit, Init, FInv, Idle, ReadSafe, None

\* Durable coverage that every replica keeps.
DCovKeep == \A q \in Replicas, u \in Slots : DCov(q, u) => DCov(q, u)'

LEMMA DCovGrow ==
    ASSUME \A q \in Replicas : floor'[q] = floor[q] /\ reg[q] \subseteq reg'[q] /\ dlog[q] \subseteq dlog'[q]
    PROVE  DCovKeep
BY DEF DCovKeep, DCov

LEMMA CoveredKept ==
    ASSUME Inv, DCovKeep, NEW s \in Slots, Covered(s), MembersAt(s, Truth)' = MembersAt(s, Truth)
    PROVE  Covered(s)'
<1>1. PICK Q \in Maj(MembersAt(s, Truth)) : \A q \in Q : DCov(q, s) BY DEF Covered
<1>2. Q \subseteq Replicas BY MembersAtTruthProps DEF Maj
<1> QED BY <1>1, <1>2 DEF Covered, DCovKeep

LEMMA OpenKept ==
    ASSUME RInvTypes, DCovKeep, NEW i \in ReadIds, OpenOK(i), rd'[i] = rd[i],
           \A t \in Slots : decided[t] # None => decided'[t] # None /\ MembersAt(t, Truth)' = MembersAt(t, Truth)
    PROVE  OpenOK(i)'
<1>1. rd[i].before \subseteq Slots BY DEF RInvTypes, ReadState
<1>2. \A t \in rd[i].before :
          \E Q \in Maj(MembersAt(t, Truth)') :
              /\ \A q \in Q : DCov(q, t)'
              /\ \A q \in Q \cap rd[i].who : t < rd[i].k
  <2> SUFFICES ASSUME NEW t \in rd[i].before
               PROVE  \E Q \in Maj(MembersAt(t, Truth)') :
                          /\ \A q \in Q : DCov(q, t)'
                          /\ \A q \in Q \cap rd[i].who : t < rd[i].k
    OBVIOUS
  <2>1. PICK Q \in Maj(MembersAt(t, Truth)) :
            /\ \A q \in Q : DCov(q, t)
            /\ \A q \in Q \cap rd[i].who : t < rd[i].k
    BY DEF OpenOK
  <2>2. Q \subseteq Replicas BY <1>1, MembersAtTruthProps DEF RInvTypes, RInv, Maj
  <2>3. MembersAt(t, Truth)' = MembersAt(t, Truth) BY <1>1 DEF OpenOK
  <2> QED BY <2>1, <2>2, <2>3, <1>1 DEF DCovKeep
<1> QED BY <1>1, <1>2 DEF OpenOK

\* A step that leaves decisions and reads alone and keeps durable coverage and observer
\* non-recording keeps FInv.
LEMMA ReadsKept ==
    ASSUME FInv, RInvTypes', ObserverNoRegisters', DCovKeep, rd' = rd, decided' = decided
    PROVE  FInv'
<1>1. RInvTypes BY DEF FInv
<1>2. \A t \in Slots : decided[t] # None => decided'[t] # None /\ MembersAt(t, Truth)' = MembersAt(t, Truth)
  BY DEF Truth
<1>3. \A s \in Slots : decided'[s] # None => Covered(s)'
  BY <1>1, <1>2, CoveredKept DEF FInv, RInvTypes, RInv
<1>4. \A i \in ReadIds : rd'[i].st = "open" => OpenOK(i)' BY <1>1, <1>2, OpenKept DEF FInv
<1> QED BY <1>3, <1>4 DEF FInv, ReadSafe

\* Updates of one read leave the others as they were.
LEMMA OthersKept ==
    ASSUME FInv, RInvTypes', DCovKeep, decided' = decided, NEW i \in ReadIds,
           \A j \in ReadIds \ {i} : rd'[j] = rd[j]
    PROVE  \A j \in ReadIds \ {i} : (rd'[j].st = "open" => OpenOK(j)') /\ (rd'[j].st = "ready" =>
               \A t \in rd'[j].before : t < rd'[j].applied)
<1>1. RInvTypes BY DEF FInv
<1>2. \A t \in Slots : decided[t] # None => decided'[t] # None /\ MembersAt(t, Truth)' = MembersAt(t, Truth)
  BY DEF Truth
<1> QED BY <1>1, <1>2, OpenKept DEF FInv, ReadSafe

=============================================================================
