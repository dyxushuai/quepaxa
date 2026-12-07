# How QuePaxa works

A short tour of the protocol as this crate implements it, for readers who want to know
what the replica is doing. The source is *QuePaxa: Escaping the Tyranny of Timeouts in
Consensus* (Tennage, Basescu, Kokoris-Kogias, Syta, Jovanovic, Estrada-Galiñanes, Ford;
SOSP 2023).

## Roles

Every replica plays two roles for every slot of the log:

- A **recorder** holds one register per slot: the current *step*, the first value it
  recorded at that step, the highest value at that step, and the highest value at the
  previous step. It answers each request with a summary of the register. Recorders are
  passive and stateless beyond the register; their state is what must be durable.
- A **proposer** drives a slot by sending requests to all recorders of the slot and
  advancing through steps when a majority answers. A proposer keeps no durable state:
  safety comes from the recorders.

## Steps and rounds

A slot's clock is the step `4·round + phase`, starting at round 1, phase 0. In each round:

- **Phase 0** — propose: each proposer sends its value with a fresh random priority per
  recorder (the leader, in round 1 only, uses the reserved top priority). From a majority
  of replies it adopts the highest *first* value it sees. If, in round 1, every reply
  carries the leader's top-priority value first, that value is **decided** — the fast path,
  one round trip.
- **Phases 1–2** — spread the adopted value; at phase 2, if the highest previous-step value
  a majority reports is the proposer's own, it is **decided**.
- **Phase 3** — adopt the highest previous-step value a majority reports, and start the
  next round.

Randomized priorities make it likely that one value dominates a round even when several
proposers compete, so the slot terminates with probability 1 — without relying on timeouts
for liveness. Timeouts (hedging) only decide *who* proposes when, to save work.

## Safety in one paragraph

A decision at phase 2 of round *r* means a majority recorded the value as the highest of
step `4r + 1`; any majority intersects it, so every proposer that completes phase 3 of
round *r* adopts that value, and every later round can only carry it (the paper's lemmas;
this crate checks them as invariants G1–G5 on real replicas in simulation and model
checking). The fast path is safe because only one proposer per slot may use the top
priority, and a majority holding it first at step 4 forces every proposer to adopt it.

## Around the core protocol

What the paper leaves open, the crate fixes as follows:

- **Log.** Each slot is an independent instance; a replica drives up to
  `max_in_flight_slots` at once and applies decided slots in order.
- **Leader.** Derived from the decided log, so it needs no election; it rotates after eight
  consecutive slots it did not lead. Once a miss-based rotation is counted, replicas route
  proposals to the incoming leader immediately rather than waiting out the 64-slot lag (the
  top priority still changes only at `slot + 64`; planned reconfigurations keep routing to
  the current leader until they take effect). A restarted leader reserves its top priority
  durably before using it, so it can never use it twice in one slot.
- **Hedging.** Followers forward entries to the leader and propose them themselves only if
  they are not committed within an adaptive delay; duplicates are filtered when committed.
  A follower whose batch loses its slot forwards the entries to the leader again rather
  than competing with it for the next slot. Every forward is numbered and the leader
  acknowledges each one it takes (`ForwardAck` lists the numbers, still at most once per
  eighth of `retransmit_interval`); one left unacknowledged for twice the usual delay of
  those acknowledgements is sent again to the same leader, backing off as record requests
  do, so a forward lost on the wire is retried
  rather than hedged. A leader that keeps deciding slots of its own is working through a
  backlog: an acknowledged entry is hedged around it only once it has decided nothing for
  four hedge delays (at most `hedge_max`), counted from its last decision; an
  unacknowledged one four hedge delays after the forward. Either way an entry is hedged at
  most four times `hedge_max` after its forward. On a saturated link, hedges made while
  the leader still decided took a third of its egress. A
  leader that says nothing at all for about a commit latency after a forward is suspected
  (it acknowledges forwards at once, before any write, so a slow disk does not make
  it silent): the follower hands its entries to the next member of the leader order,
  which proposes them, so followers do not contend for slots before the schedule rotates,
  and the leader's unfinished slots are taken over as soon. Hearing from it ends the
  suspicion and still updates the reply delay R (capped at `hedge_max`), so a leader delayed
  behind a saturated link is not suspected over and over on a stale short σ. A leader whose own disk is stuck (a write waiting four hedge delays, while
  others still decide slots) steps aside the same way: it hands its entries to the next
  member and stops acknowledging forwards until its disk catches up; once it decides
  slots of its own again, the next member hands back what it was given rather than lose
  slot after slot to it. A follower whose own
  disk is stuck while nobody decides (a write in flight and none completed for a hedge
  delay: every disk may be stuck, one shared disk) does not hedge, and counts the delay
  again from when its disk catches up: a hedge could not be decided sooner, and would
  contend with the leader's slots, off its fast path, the moment the disks resume. A disk
  that keeps completing writes is slow, not stuck, and does not hold hedges; nor does
  one that would be stuck by the time a hedge is due, until it is.

  Client boundary: at-most-once deduplication covers a single [`Replica::propose`](crate::Replica::propose)
  call's [`ProposalId`](crate::ProposalId) on one ingress replica; clients retrying or hedging the same write
  across different replicas must deduplicate in the application state machine. Topology-aware
  clients can route directly to `members[0]` via [`Replica::members`](crate::Replica::members) to skip the forward hop,
  but should avoid layering client-side hedging onto a follower's `propose` without accounting
  for the follower's own forward and hedge wait.
- **Retransmission.** A record request left unanswered is sent again after the resend
  floor: `retransmit_interval`, or twice the smoothed time first-step slots take to decide
  if that is longer (a slot never resent updates the estimate both ways; a resent slot's
  time since its last copy only raises it, so a link whose round trip crosses the floor
  does not keep resending every slot). Each further resend of the same step waits twice as long as
  the one before, up to `hedge_max` (or the floor, if longer); a new step starts from the floor. On a saturated link
  a request is queued, not lost, and resending it at a fixed period shorter than the queue
  sends every value again and collapses throughput.
- **Decisions.** A proposer that decides tells every replica with `Decided`, which names
  the value by its key (and priority) without carrying it, as does a recorder asked about
  a slot it already knows decided. A key names exactly one value, so the receiver takes it
  from whatever it holds under that key: the register's values for the slot, its own
  proposer there, or its own batch. A receiver that holds none, having missed the
  requests, asks the sender for the slot with `CatchUp`, again every retransmit interval
  (through the slot's other members, in case the decider is gone) until it learns the
  slot; one request per peer covers every slot it waits for. A slot far past its own
  decided prefix it asks for only on the timer, as bulk catch-up usually brings it first.
  The leader so sends each
  value once per peer per slot.
- **Batch references.** With `Config::inline_batch_bytes` below `max_batch_bytes`
  (default `1024`; set to `u32::MAX` to keep every chunk inline), an origin whose forwarded chunk of application entries
  exceeds `inline_batch_bytes` sends the chunk directly to every member as `Data { id, bytes }`
  and puts only a 33-byte `Ref { id, len, crc32c }` in `Forward`; control entries (barriers
  and membership changes) stay inline so the decided prefix, leader schedule and membership
  never wait for content. Consensus still agrees on slot values: rule R delays any
  *changing* record request until the recorder holds every referenced data batch and writes
  its `Data` record ahead of `Recorder` (a non-changing request is answered at once), and
  rule P delays a proposer's record requests until it holds every reference in its working
  value (fetching adopted content from the recorder that reported it first). Missing content
  is fetched from the requester or sender first, then rotated across the origin and the
  slot's members once per `retransmit_interval`. Applied commits (`emitted`) wait for
  missing content; catch-up and retirement progress use the *held* prefix (decided, with
  every reference's content durable).
- **Durability.** Recorder state (and any referenced `Data` record it needs) is written
  before any reply that reports it leaves.
- **Snapshots, catch-up, membership.** See the other chapters.

### Disk health

Each replica judges its own disk (`replica/disk.rs`) from three events: a write issued, writes
completed, and a slot another replica decided. δ is the hedge delay; *quiet* means no write
completed for max(δ, four usual write times) while one was in flight; *due* is four usual
write times after the oldest write in flight was issued.

| Phase | Becomes | When |
|---|---|---|
| Idle | Writing | a write is issued |
| Writing | Idle | every write in flight completes |
| Writing | Stuck | time passes: quiet, and someone decided after due |
| Writing | SharedStall | time passes: quiet, and nobody decided after due |
| SharedStall | Stuck | a decision arrives after due |
| Stuck, SharedStall | Writing, Idle | a write completes (from SharedStall: δ for held hedges restarts) |

Followers hold hedges only in SharedStall. The replica others hand their entries to steps
aside once its oldest write has waited 4δ (at most `hedge_max`, at least four usual write
times) with a decision since it was issued, and comes back when that no longer holds; the
two alternate.

## Glossary

- **Replica** — one member of the cluster; runs a proposer and a recorder for every slot.
- **Slot** — one position in the log, decided by one consensus instance.
- **Step** — a slot's logical clock, `4·round + phase`.
- **Decided** — a slot whose value can no longer change.
- **Batch** — the value decided in one slot: one or more proposed entries.
- **Leader** — the replica allowed the top priority in a slot's first step.
- **Hedge delay** — how long a replica waits before driving work itself; affects only
  performance.
- **Epoch** — a range of slots with one set of members.
