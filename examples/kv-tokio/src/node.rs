//! The replica event loop: one thread owns the `Replica` and executes its actions in order.
//! Persists issued while handling a burst of events share one fsync on the writer thread
//! (group commit); their gated messages leave only after it. Commits, and everything that
//! reads or answers from the KV state, go in order to the apply thread (`apply.rs`).

use std::cell::Cell;
use std::collections::HashMap;
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use quepaxa::{Action, Input, PersistId, ProposalId, Replica, Slot, Timestamp};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{self as tmpsc, Sender};
use tokio::sync::oneshot;

use crate::apply::{self, Applier, Job};
use crate::client::{Cmd, Failure, Reply};
use crate::ops::RangeReq;
use crate::storage::{Disk, Log, SnapshotWriter, decode_snapshot};
use crate::sync::mpsc::{self, Receiver, SyncSender};
use crate::sync::{Arc, Condvar, Mutex, MutexGuard, thread};

/// Largest frame on a peer link; snapshots larger than this are not taken (see `maybe_snapshot`).
pub const MAX_FRAME: usize = 64 << 20;

/// A frame between replicas: `[kind u8][payload]`.
#[derive(Debug)]
pub enum PeerFrame {
    Msg(Bytes),
    SnapshotRequest,
    Snapshot(Bytes),
}

impl PeerFrame {
    pub fn encode(&self) -> Vec<u8> {
        let (kind, body): (u8, &[u8]) = match self {
            PeerFrame::Msg(b) => (0, b),
            PeerFrame::SnapshotRequest => (1, &[]),
            PeerFrame::Snapshot(b) => (2, b),
        };
        let mut v = Vec::with_capacity(1 + body.len());
        v.push(kind);
        v.extend_from_slice(body);
        v
    }

    pub fn decode(b: Bytes) -> Option<Self> {
        match b.first()? {
            0 => Some(PeerFrame::Msg(b.slice(1..))),
            1 => Some(PeerFrame::SnapshotRequest),
            2 => Some(PeerFrame::Snapshot(b.slice(1..))),
            _ => None,
        }
    }
}

/// The bounded queues to one peer, each drained onto its own connection. Liveness probes take
/// `ctrl`, consensus messages take `msgs`, bulk payload messages (`Data`, `Entries`) take
/// `data`, and snapshots take the paced `bulk` queue: liveness never waits behind proposal
/// payloads, and consensus never waits behind bulk data or a snapshot.
#[derive(Debug)]
pub struct PeerLink {
    ctrl: Sender<Vec<u8>>,
    msgs: Sender<Vec<u8>>,
    data: Sender<Vec<u8>>,
    bulk: Sender<Vec<u8>>,
    /// Bytes queued onto this link, 4-byte length prefixes included; dropped frames are not.
    sent: Cell<u64>,
}

impl PeerLink {
    pub fn new(
        ctrl: Sender<Vec<u8>>,
        msgs: Sender<Vec<u8>>,
        data: Sender<Vec<u8>>,
        bulk: Sender<Vec<u8>>,
    ) -> Self {
        Self { ctrl, msgs, data, bulk, sent: Cell::new(0) }
    }

    /// Queues `frame`, or drops it if its queue is full (the peer is unreachable or slow):
    /// the protocol retransmits what still matters, and a lagging peer asks for a snapshot
    /// again.
    pub fn send(&self, frame: PeerFrame) {
        self.send_on(frame, quepaxa::OutboundClass::Consensus);
    }

    /// Queues a protocol message on the connection matching its [`quepaxa::OutboundClass`].
    pub fn send_outbound(&self, o: quepaxa::Outbound) {
        let class = o.class();
        self.send_on(PeerFrame::Msg(o.bytes), class);
    }

    fn send_on(&self, frame: PeerFrame, class: quepaxa::OutboundClass) {
        let queue = if matches!(frame, PeerFrame::Snapshot(_)) {
            &self.bulk
        } else {
            match class {
                quepaxa::OutboundClass::Control => &self.ctrl,
                quepaxa::OutboundClass::Bulk => &self.data,
                _ => &self.msgs,
            }
        };
        let frame = frame.encode();
        let len = 4 + frame.len() as u64;
        if queue.try_send(frame).is_ok() {
            self.sent.set(self.sent.get() + len);
        }
    }
}

#[derive(Debug)]
pub enum Ev {
    Peer {
        from: u32,
        frame: PeerFrame,
    },
    Client {
        cmd: Cmd,
        reply: oneshot::Sender<Reply>,
    },
    /// A background snapshot write finished: `Ok(false)` if a newer snapshot won.
    SnapshotSaved {
        through: u64,
        core: Bytes,
        bytes: Bytes,
        saved: Result<bool, String>,
    },
    /// The writer thread has reports in `Written`.
    Written,
}

/// The writer thread made persists up to `id` durable (or failed to).
struct Report {
    id: PersistId,
    then: Vec<quepaxa::Outbound>,
    ok: bool,
}

/// What the writer thread has done, shared with the event loop. Reports pass here rather
/// than through the event queue so the writer never blocks: the event loop may be waiting
/// for it (see `MAX_UNWRITTEN`) and so not making room in that queue.
#[derive(Default)]
struct Written {
    state: Mutex<(u64, Vec<Report>)>,
    advanced: Condvar,
}

impl Written {
    fn lock(&self) -> MutexGuard<'_, (u64, Vec<Report>)> {
        self.state.lock().expect("written lock poisoned")
    }

    /// `bytes` of records are now durable (or will never be written), with `report`.
    fn advance(&self, bytes: u64, report: Option<Report>) {
        let mut state = self.lock();
        state.0 = bytes;
        state.1.extend(report);
        self.advanced.notify_all();
    }

    fn wait_for(&self, bytes: u64) {
        let mut state = self.lock();
        while state.0 < bytes {
            state = self.advanced.wait(state).expect("written lock poisoned");
        }
    }

    fn reports(&self) -> Vec<Report> {
        std::mem::take(&mut self.lock().1)
    }
}

/// Record bytes that may be handed to the writer thread and not yet be durable. Past this,
/// the event loop waits for the disk: a slow disk then backs up the event queue, and through
/// it peers and clients, instead of piling records up in memory. A group of events is
/// flushed early past an eighth of it, so one hand-off cannot overshoot it by much.
const MAX_UNWRITTEN: u64 = 64 << 20;

/// Default admission budget in full batches: 16 × `max_batch_bytes` (16 MiB at the default
/// 1 MiB batch), matching the historic default (`W = 8` × 2) without coupling admission to
/// `max_in_flight_slots` or the active runtime `W` (#251).
const DEFAULT_ADMISSION_BATCHES: u64 = 16;

/// Default bytes of its own writes a replica holds accepted but not yet committed before it
/// answers `Busy`. Past the link's capacity a deeper queue only adds latency, and every entry
/// in it may be sent again or hedged (#231); a client told `Busy` backs off instead. Sized
/// independently of `max_in_flight_slots` so lowering `W` (statically or at runtime) never
/// sheds writes that fit the node's admission budget (#251).
pub fn admission_bytes(cfg: &quepaxa::Config) -> u64 {
    u64::from(cfg.max_batch_bytes).saturating_mul(DEFAULT_ADMISSION_BATCHES)
}

struct PendingPersist {
    id: PersistId,
    records: Vec<Bytes>,
    then: Vec<quepaxa::Outbound>,
    replace: bool,
}

pub struct Node {
    replica: Replica,
    /// Taken by the writer thread when the node runs.
    disk: Option<Disk>,
    snapshots: SnapshotWriter,
    /// Persists for the writer thread, in order.
    jobs: Option<mpsc::Sender<Vec<PendingPersist>>>,
    /// Record bytes handed to the writer thread, and how many of them it has written.
    handed: u64,
    /// `MAX_UNWRITTEN`, lowered by tests.
    max_unwritten: u64,
    written: Arc<Written>,
    /// Jobs for the apply thread, handed over together at the end of a turn (`hand_off`).
    to_apply: Vec<Job>,
    applies: SyncSender<Vec<Job>>,
    /// Taken by the apply thread when the node runs; tests run it by hand.
    applier: Option<(Applier, Receiver<Vec<Job>>)>,
    /// Next slot to hand to the apply thread.
    applied: u64,
    snapshot_every: u64,
    last_snapshot: u64,
    /// The newest snapshot saved here (its `through` and encoding), served to peers.
    own_snapshot: Option<(u64, Bytes)>,
    /// A snapshot is being written in the background.
    snapshotting: bool,
    /// For background work to report back to the event loop.
    events: Sender<Ev>,
    /// The peer a snapshot was requested from; snapshots from anyone else are ignored.
    snapshot_from: Option<u32>,
    peers: HashMap<u32, PeerLink>,
    start: Instant,
    /// Linearizable reads waiting for their barrier.
    reads: HashMap<ProposalId, (RangeReq, oneshot::Sender<Reply>)>,
    persists: Vec<PendingPersist>,
    /// Record bytes in `persists`.
    pending: u64,
    /// Own writes accepted and not yet committed or dropped, with their sizes.
    admitted: HashMap<ProposalId, u64>,
    /// Their total size, and the most `admit` lets in before writes are refused with `Busy`.
    admitted_bytes: u64,
    admit: u64,
}

/// How many queued events are handled before their persists are flushed together.
const GROUP: usize = 512;

/// The event loop's end of the bounded event queue. IO tasks await room in it (`send`), so
/// a busy loop holds them back without polling; the loop sleeps while the queue is empty,
/// and the queue's waker rings the bell to wake it.
struct Inbox {
    rx: tmpsc::Receiver<Ev>,
    bell: std::sync::Arc<Bell>,
    waker: Waker,
}

enum Received {
    /// At least one event, in the batch.
    Events,
    Timeout,
    /// Every sender is gone.
    Closed,
}

/// A wake-up that outlives the moment it is rung: one rung between the loop's poll and its
/// wait ends that wait at once. A lock and a condition variable rather than thread parking,
/// whose spurious wake-ups shuttle would explore as an endless poll loop.
#[derive(Default)]
struct Bell {
    state: Mutex<BellState>,
    rung: Condvar,
}

#[derive(Default)]
struct BellState {
    rung: bool,
    /// The loop waits: only then does a ring notify (a system call).
    waiting: bool,
}

impl Wake for Bell {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        let waiting = {
            let mut state = self.state.lock().expect("bell lock poisoned");
            state.rung = true;
            state.waiting
        };
        // After unlocking: the woken loop would otherwise block on the lock at once.
        if waiting {
            self.rung.notify_one();
        }
    }
}

impl Bell {
    /// Waits until rung or `until` (for ever if `None`), and unrings.
    fn wait(&self, until: Option<Instant>) {
        let mut state = self.state.lock().expect("bell lock poisoned");
        state.waiting = true;
        while !state.rung {
            state = match until.map(|t| t.saturating_duration_since(Instant::now())) {
                None => self.rung.wait(state).expect("bell lock poisoned"),
                Some(Duration::ZERO) => break,
                Some(wait) => self.rung.wait_timeout(state, wait).expect("bell lock poisoned").0,
            };
        }
        *state = BellState::default();
    }
}

impl Inbox {
    fn new(rx: tmpsc::Receiver<Ev>) -> Self {
        let bell = std::sync::Arc::new(Bell::default());
        Self { rx, waker: Waker::from(bell.clone()), bell }
    }

    /// Up to `GROUP + 1` queued events into `batch`, waiting for the first until `until`
    /// (for ever if `None`). Taken together, their queue slots are released at once: one
    /// wake-up of the senders waiting for room rather than one per event.
    fn recv(&mut self, until: Option<Instant>, batch: &mut Vec<Ev>) -> Received {
        let mut cx = Context::from_waker(&self.waker);
        // No spinning before the wait: measured, it cost CPU at low load and throughput at
        // overload, where the loop shares its CPUs with the IO workers it waits on.
        loop {
            match self.rx.poll_recv_many(&mut cx, batch, GROUP + 1) {
                Poll::Ready(0) => return Received::Closed,
                Poll::Ready(_) => return Received::Events,
                Poll::Pending if until.is_some_and(|t| t <= Instant::now()) => return Received::Timeout,
                Poll::Pending => self.bell.wait(until),
            }
        }
    }
}

impl Node {
    pub fn new(
        replica: Replica,
        disk: Disk,
        peers: HashMap<u32, PeerLink>,
        every: u64,
        events: Sender<Ev>,
    ) -> Self {
        let snapshots = disk.snapshots();
        Self::with(replica, Some(disk), snapshots, peers, every, events)
    }

    /// A node whose writer thread is started on `disk` when it runs, or by hand.
    fn with(
        replica: Replica,
        disk: Option<Disk>,
        snapshots: SnapshotWriter,
        peers: HashMap<u32, PeerLink>,
        every: u64,
        events: Sender<Ev>,
    ) -> Self {
        let (applies, jobs) = mpsc::sync_channel(apply::QUEUE);
        let applier = Applier::new(replica.id(), replica.incarnation(), snapshots.clone(), events.clone());
        Self {
            replica,
            snapshots,
            disk,
            jobs: None,
            handed: 0,
            max_unwritten: MAX_UNWRITTEN,
            written: Arc::default(),
            to_apply: Vec::new(),
            applies,
            applier: Some((applier, jobs)),
            applied: 0,
            snapshot_every: every,
            last_snapshot: 0,
            own_snapshot: None,
            snapshotting: false,
            events,
            snapshot_from: None,
            peers,
            start: Instant::now(),
            reads: HashMap::new(),
            persists: Vec::new(),
            pending: 0,
            admitted: HashMap::new(),
            admitted_bytes: 0,
            admit: u64::MAX,
        }
    }

    /// Refuses writes with `Busy` while `bytes` of accepted ones wait to commit.
    pub fn admit_up_to(&mut self, bytes: u64) {
        self.admit = bytes;
    }

    fn settled(&mut self, id: ProposalId) {
        if let Some(n) = self.admitted.remove(&id) {
            self.admitted_bytes -= n;
        }
    }

    fn now(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_nanos() as u64)
    }

    /// Restores the application snapshot taken before a restart, if any. A snapshot the
    /// replica rejects is a corrupted data directory: refuse to start rather than serve a
    /// state inconsistent with the log.
    pub fn restore(&mut self) -> Result<(), String> {
        let disk = self.disk.as_ref().ok_or("restore before run")?;
        let bytes = disk.load_snapshot().map_err(|e| format!("read snapshot: {e}"))?;
        let Some(bytes) = bytes else { return Ok(()) };
        let snap = decode_snapshot(&bytes).ok_or("snapshot.bin is corrupt")?;
        self.to_apply.push(Job::Install(snap.kv));
        self.applied = snap.through + 1;
        self.last_snapshot = self.applied;
        self.drain();
        let now = self.now();
        // The application snapshot may be newer than the replica's last durable checkpoint.
        self.replica
            .install_snapshot(now, Slot(snap.through), snap.core)
            .map_err(|e| format!("snapshot.bin does not match the log: {e}"))?;
        self.own_snapshot = Some((snap.through, bytes));
        self.drain();
        Ok(())
    }

    /// Runs the event loop on the calling thread, which sleeps in `Inbox::recv` between events.
    pub fn run(mut self, rx: tmpsc::Receiver<Ev>) {
        let mut inbox = Inbox::new(rx);
        let mut batch = Vec::with_capacity(GROUP + 1);
        if let Some(disk) = self.disk.take() {
            self.start_writer(disk);
        }
        self.start_applier();
        self.drain();
        self.flush();
        self.hand_off();
        loop {
            // Due timers first: a steady stream of events must not starve retransmission,
            // hedging or catch-up.
            if self.replica.next_deadline().is_some_and(|t| t <= self.now()) {
                let now = self.now();
                let _ = self.replica.handle_timeout(now);
                self.drain();
                self.flush();
                self.hand_off();
            }
            let wait = self.replica.next_deadline().map_or(Duration::from_secs(1), |Timestamp(t)| {
                Duration::from_nanos(t.saturating_sub(self.now().0))
            });
            match inbox.recv(Some(Instant::now() + wait), &mut batch) {
                Received::Events => {
                    for ev in batch.drain(..) {
                        self.on_event(ev);
                        if self.pending > self.max_unwritten / 8 {
                            self.flush();
                        }
                    }
                }
                Received::Timeout => {}
                Received::Closed => return,
            }
            self.on_written();
            self.flush();
            self.maybe_snapshot();
            self.hand_off();
        }
    }

    fn start_applier(&mut self) {
        if let Some((applier, jobs)) = self.applier.take() {
            thread::spawn(move || applier.run(&jobs));
        }
    }

    /// Hands this turn's jobs to the apply thread, waiting only while its queue is full.
    fn hand_off(&mut self) {
        if !self.to_apply.is_empty() {
            let jobs = std::mem::take(&mut self.to_apply);
            self.applies.send(jobs).expect("the apply thread stopped");
        }
    }

    /// Hands this turn's jobs over and applies them on the calling thread, for tests that
    /// drive the node by hand.
    #[cfg(all(test, not(feature = "shuttle")))]
    fn apply_now(&mut self) {
        self.hand_off();
        let (applier, jobs) = self.applier.as_mut().expect("the apply thread runs");
        while let Ok(batch) = jobs.try_recv() {
            batch.into_iter().for_each(|job| applier.handle(job));
        }
    }

    fn start_writer(&mut self, log: impl Log + Send + 'static) {
        let (jobs, queue) = mpsc::channel();
        let (events, written) = (self.events.clone(), self.written.clone());
        thread::spawn(move || {
            write_persists(log, &queue, &events, &written);
            // Nothing more will be written: the event loop must not wait for it.
            written.advance(u64::MAX, None);
        });
        self.jobs = Some(jobs);
    }

    fn on_event(&mut self, ev: Ev) {
        let now = self.now();
        match ev {
            Ev::Peer { frame: PeerFrame::Msg(b), .. } => {
                let _ = self.replica.handle(now, Input::Message(b));
            }
            Ev::Peer { from, frame: PeerFrame::SnapshotRequest } => {
                if let Some((_, s)) = self.own_snapshot.clone() {
                    self.send(from, PeerFrame::Snapshot(s));
                }
            }
            Ev::Peer { from, frame: PeerFrame::Snapshot(bytes) } => {
                if self.snapshot_from == Some(from) {
                    self.install(bytes);
                }
            }
            Ev::Client { cmd, reply } => self.on_client(now, cmd, reply),
            Ev::Written => {} // taken by `on_written`
            Ev::SnapshotSaved { through, core, bytes, saved } => {
                self.snapshotting = false;
                match saved {
                    // The application snapshot is durable: the log below it may go.
                    Ok(true) => {
                        // A newer (peer) snapshot may have been saved after this one.
                        let newest = self.own_snapshot.as_ref().is_none_or(|(t, _)| *t < through);
                        if self.replica.compact(now, Slot(through), core).is_ok() && newest {
                            self.own_snapshot = Some((through, bytes));
                        }
                    }
                    Ok(false) => {} // a newer (peer) snapshot was saved meanwhile
                    Err(e) => eprintln!("kv-tokio: cannot save snapshot ({e}); not compacting"),
                }
            }
        }
        self.drain();
    }

    /// Takes the writer thread's reports: gated messages leave, and the replica hears of
    /// its persists. Checked on every turn, since a wake-up may not fit in the event queue.
    fn on_written(&mut self) {
        // Each report is drained before the next: the replica refuses input while actions
        // are pending.
        for Report { id, then, ok } in self.written.reports() {
            let now = self.now();
            if !ok {
                eprintln!("kv-tokio: storage failed; fencing this replica");
                self.persists.clear();
                self.pending = 0;
                self.jobs = None;
                let _ = self.replica.handle(now, Input::StorageFailed(id));
                self.drain();
                break;
            }
            for o in then {
                self.send_outbound(o);
            }
            let _ = self.replica.handle(now, Input::Persisted(id));
            self.drain();
        }
    }

    fn on_client(&mut self, now: Timestamp, cmd: Cmd, reply: oneshot::Sender<Reply>) {
        let refused = |e| Reply::Failed(Failure::Refused(e));
        match cmd {
            Cmd::Write(req) => {
                let payload = req.encode();
                let size = payload.len() as u64;
                if self.admitted_bytes.saturating_add(size) > self.admit && !self.admitted.is_empty() {
                    let _ = reply.send(refused(quepaxa::Error::Busy));
                    return;
                }
                match self.replica.propose(now, Bytes::from(payload.clone())) {
                    Ok(id) => {
                        self.admitted.insert(id, size);
                        self.admitted_bytes += size;
                        self.to_apply.push(Job::Proposed { id, payload, reply })
                    }
                    Err(e) => {
                        let _ = reply.send(refused(e));
                    }
                }
            }
            Cmd::Read { range, linearizable: true } => match self.replica.read_barrier(now) {
                Ok(id) => {
                    self.reads.insert(id, (range, reply));
                }
                Err(e) => {
                    let _ = reply.send(refused(e));
                }
            },
            Cmd::Read { range, linearizable: false } => self.to_apply.push(Job::Read { range, reply }),
            Cmd::Stats => {
                let order: Vec<String> = self.replica.members().iter().map(|m| m.id.0.to_string()).collect();
                let mut egress: Vec<_> = self.peers.iter().map(|(id, p)| (*id, p.sent.get())).collect();
                egress.sort_unstable();
                let egress: Vec<String> = egress.iter().map(|(id, b)| format!("{id}={b}")).collect();
                let stats = format!(
                    "STATS {:?} EGRESS {} LEADERS {}",
                    self.replica.metrics(),
                    egress.join(","),
                    order.join(",")
                );
                let _ = reply.send(Reply::Text(stats));
            }
            Cmd::Reconfigure(members, leaders) => {
                // A member nobody can reach would be decided all the same, and could cost the
                // new epoch its quorum for good.
                let me = self.replica.id();
                if let Some(m) = members.iter().find(|m| **m != me && !self.peers.contains_key(&m.0)) {
                    let _ =
                        reply.send(Reply::Text(format!("ERR unknown replica {} (add it to --peers)", m.0)));
                    return;
                }
                match self.replica.propose_reconfiguration(now, members, leaders) {
                    Ok(id) => self.to_apply.push(Job::Proposed { id, payload: Vec::new(), reply }),
                    Err(e) => {
                        let _ = reply.send(refused(e));
                    }
                }
            }
            Cmd::LeaderOrder(order) => match self.replica.propose_leader_order(now, order) {
                Ok(id) => self.to_apply.push(Job::Proposed { id, payload: Vec::new(), reply }),
                Err(e) => {
                    let _ = reply.send(refused(e));
                }
            },
        }
    }

    /// Adopts a peer's snapshot. The replica validates it first (its checkpoint persist is
    /// only queued); the application snapshot is then saved, and only if that succeeds may
    /// the checkpoint compact the log.
    fn install(&mut self, bytes: Bytes) {
        let Some(snap) = decode_snapshot(&bytes) else { return };
        let now = self.now();
        let through = snap.through;
        if self.replica.install_snapshot(now, Slot(through), snap.core) != Ok(true) {
            return;
        }
        // Adopt the state before draining: commits after `through` apply on top of it.
        self.to_apply.push(Job::Install(snap.kv));
        self.applied = through + 1;
        self.last_snapshot = self.applied;
        self.snapshot_from = None;
        self.drain();
        if let Err(e) = self.snapshots.save(through, &bytes) {
            eprintln!("kv-tokio: cannot save the received snapshot ({e}); fencing this replica");
            if let Some(last) = self.persists.last().map(|p| p.id) {
                self.persists.clear();
                self.pending = 0;
                let _ = self.replica.handle(now, Input::StorageFailed(last));
            }
            return;
        }
        self.own_snapshot = Some((through, bytes));
    }

    /// Takes every pending action; persists wait for `flush`.
    fn drain(&mut self) {
        let mut actions = Vec::new();
        self.replica.poll_actions(&mut actions);
        for a in actions {
            match a {
                Action::Send(o) => self.send_outbound(o),
                Action::Persist { id, records, then, replace } => {
                    self.pending += records.iter().map(|r| r.len() as u64).sum::<u64>();
                    self.persists.push(PendingPersist { id, records, then, replace })
                }
                Action::Commit { slot, entries } => {
                    if slot.0 >= self.applied {
                        self.to_apply.push(Job::Commit { slot: slot.0, entries });
                        self.applied = slot.0 + 1;
                    }
                }
                Action::Committed { id, slot } => {
                    self.settled(id);
                    self.to_apply.push(Job::Committed { id, slot: slot.0 })
                }
                // Queued behind every commit emitted before it, so it reads their effects.
                Action::ReadReady { id, .. } => {
                    if let Some((range, reply)) = self.reads.remove(&id) {
                        self.to_apply.push(Job::Read { range, reply });
                    }
                }
                Action::SnapshotNeeded { peer, .. } => {
                    self.snapshot_from = Some(peer.0);
                    self.send(peer.0, PeerFrame::SnapshotRequest);
                }
                Action::Reconfigured { epoch, from, members } => {
                    eprintln!("kv-tokio: epoch {epoch} from slot {}: members {members:?}", from.0);
                }
                // The new members durably hold everything this replica was needed for, and no
                // change decided before the replica's own read barrier added it back.
                Action::Retired { epoch } => {
                    eprintln!("kv-tokio: not a member of epoch {epoch} and no longer needed; exiting");
                    std::process::exit(0);
                }
                Action::Dropped { id, reason } => {
                    self.settled(id);
                    self.to_apply.push(Job::Dropped { id, reason });
                    if let Some((_, r)) = self.reads.remove(&id) {
                        let _ = r.send(Reply::Failed(Failure::Fenced));
                    }
                }
                _ => {}
            }
        }
    }

    fn send(&self, to: u32, frame: PeerFrame) {
        if let Some(p) = self.peers.get(&to) {
            p.send(frame);
        }
    }

    fn send_outbound(&self, o: quepaxa::Outbound) {
        if let Some(p) = self.peers.get(&o.to.0) {
            p.send_outbound(o);
        }
    }

    /// Hands pending persists to the writer thread; their messages leave, and the replica
    /// hears of them, once they are durable (`on_written`). The loop keeps running
    /// meanwhile, so persists issued during one fsync share the next (group commit).
    fn flush(&mut self) {
        if self.persists.is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.persists);
        let bytes = std::mem::take(&mut self.pending);
        if let Some(jobs) = &self.jobs {
            self.handed += bytes;
            let _ = jobs.send(batch);
            self.written.wait_for(self.handed.saturating_sub(self.max_unwritten));
        }
    }

    /// Asks the apply thread for a snapshot at the last slot handed to it, with the replica
    /// state taken at the same point (`core_state` covers exactly the commits emitted so
    /// far). Once it is durable (`Ev::SnapshotSaved`), the replica compacts its log through
    /// it: never past what was applied and saved.
    fn maybe_snapshot(&mut self) {
        if self.snapshotting || self.applied == 0 || self.applied < self.last_snapshot + self.snapshot_every {
            return;
        }
        let through = self.applied - 1;
        let core = self.replica.core_state();
        // The next attempt waits a full interval, also after a failure.
        self.last_snapshot = self.applied;
        self.snapshotting = true;
        self.to_apply.push(Job::Snapshot { through, core });
    }
}

fn batch_bytes(batch: &[PendingPersist]) -> u64 {
    batch.iter().flat_map(|p| &p.records).map(|r| r.len() as u64).sum()
}

/// The writer thread: makes persists durable in order, each group with one fsync, and
/// reports them; after a failure it writes nothing more (later records assume it).
fn write_persists(
    mut disk: impl Log,
    queue: &Receiver<Vec<PendingPersist>>,
    events: &Sender<Ev>,
    written: &Written,
) {
    let mut total = 0;
    while let Ok(mut batch) = queue.recv() {
        while let Ok(more) = queue.try_recv() {
            batch.extend(more);
        }
        total += batch_bytes(&batch);
        let mut appends: Vec<Bytes> = Vec::new();
        let (mut last, mut then, mut ok) = (None, Vec::new(), true);
        for p in batch {
            if p.replace {
                appends.clear();
                ok = ok && disk.replace(&p.records).is_ok();
            } else {
                appends.extend(p.records);
            }
            then.extend(p.then);
            last = Some(p.id);
        }
        ok = ok && (appends.is_empty() || disk.append(&appends).is_ok());
        let Some(id) = last else {
            written.advance(total, None);
            continue;
        };
        written.advance(total, Some(Report { id, then, ok }));
        // A full queue needs no wake-up: the event loop has events to handle and takes
        // the reports with them.
        if matches!(events.try_send(Ev::Written), Err(TrySendError::Closed(_))) || !ok {
            return;
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod incarnation_tests;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
