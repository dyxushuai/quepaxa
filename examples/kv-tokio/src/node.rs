//! The replica event loop: one thread owns the `Replica` and executes its actions in order.
//! Persists flow through `persist` (group commit on the writer thread, ADR 0002), peer
//! frames through `peer_io`, and KV apply / snapshot jobs in order to `apply`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use quepaxa::{Action, Input, ProposalId, Replica, Slot, Timestamp};
use tokio::sync::mpsc::{self as tmpsc, Sender};
use tokio::sync::oneshot;

use crate::apply::{self, Applier, Job};
use crate::client::{Cmd, Failure, Reply};
use crate::ops::RangeReq;
use crate::peer_io::{PeerFrame, Peers};
use crate::persist::{self, PersistOutcome, Persister};
use crate::storage::{Disk, SnapshotWriter, decode_snapshot};
use crate::sync::mpsc::{self, Receiver, SyncSender};
use crate::sync::thread;

pub mod inbox;
mod snapshots;

pub use inbox::Ev;
pub(crate) use inbox::PeerSink;
use inbox::{GROUP, Inbox, Received};
use snapshots::Snapshots;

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

enum DiskState {
    /// Local disk owned here for `restore()` and synchronous tests; moved to writer on `run()`.
    Local(Disk),
    /// Detached (moved to the writer thread, or running with a test-supplied log).
    Detached,
}

enum ApplyState {
    /// Applier has not been spawned yet; tests can step it synchronously via `apply_now()`.
    Manual(Box<Applier>, Receiver<Vec<Job>>),
    /// Applier is running on its dedicated thread.
    Running,
}

pub struct Node {
    replica: Replica,
    disk: DiskState,
    snapshots: Snapshots,
    persist: Persister,
    /// Jobs for the apply thread, handed over together at the end of a turn (`hand_off`).
    to_apply: Vec<Job>,
    applies: Option<SyncSender<Vec<Job>>>,
    applier: ApplyState,
    apply_thread: Option<thread::JoinHandle<()>>,
    /// Next slot to hand to the apply thread.
    applied: u64,
    /// For background work to report back to the event loop.
    events: Sender<Ev>,
    peers: Peers,
    start: Instant,
    /// Linearizable reads waiting for their barrier.
    reads: HashMap<ProposalId, (RangeReq, oneshot::Sender<Reply>)>,
    /// Own writes accepted and not yet committed or dropped, with their sizes.
    admitted: HashMap<ProposalId, u64>,
    /// Their total size, and the most `admit` lets in before writes are refused with `Busy`.
    admitted_bytes: u64,
    admit: u64,
    retired: bool,
}

impl Node {
    pub fn new(replica: Replica, disk: Disk, peers: Peers, every: u64, events: Sender<Ev>) -> Self {
        let snapshots = disk.snapshots();
        Self::with_state(replica, DiskState::Local(disk), snapshots, peers, every, events)
    }

    #[cfg(all(test, feature = "shuttle"))]
    fn with_detached_disk(
        replica: Replica,
        snapshots: SnapshotWriter,
        peers: Peers,
        every: u64,
        events: Sender<Ev>,
    ) -> Self {
        Self::with_state(replica, DiskState::Detached, snapshots, peers, every, events)
    }

    fn with_state(
        replica: Replica,
        disk: DiskState,
        snapshots: SnapshotWriter,
        peers: Peers,
        every: u64,
        events: Sender<Ev>,
    ) -> Self {
        let (applies, jobs) = mpsc::sync_channel(apply::QUEUE);
        let ev_tx = events.clone();
        let applier = Applier::new(replica.id(), replica.incarnation(), snapshots.clone(), move |s| {
            let _ = ev_tx.blocking_send(Ev::SnapshotSaved {
                through: s.through,
                core: s.core,
                bytes: s.bytes,
                saved: s.saved,
            });
        });
        Self {
            replica,
            disk,
            snapshots: Snapshots::new(snapshots, every),
            persist: Persister::new(),
            to_apply: Vec::new(),
            applies: Some(applies),
            applier: ApplyState::Manual(Box::new(applier), jobs),
            apply_thread: None,
            applied: 0,
            events,
            peers,
            start: Instant::now(),
            reads: HashMap::new(),
            admitted: HashMap::new(),
            admitted_bytes: 0,
            admit: u64::MAX,
            retired: false,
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
        let DiskState::Local(disk) = &self.disk else {
            return Err("restore before run".to_owned());
        };
        let bytes = disk.load_snapshot().map_err(|e| format!("read snapshot: {e}"))?;
        let Some(bytes) = bytes else { return Ok(()) };
        let snap = decode_snapshot(&bytes).ok_or("snapshot.bin is corrupt")?;
        self.to_apply.push(Job::Install(snap.kv));
        self.applied = snap.through.checked_add(1).ok_or("snapshot through overflow")?;
        self.drain();
        let now = self.now();
        // The application snapshot may be newer than the replica's last durable checkpoint.
        self.replica
            .install_snapshot(now, Slot(snap.through), snap.core)
            .map_err(|e| format!("snapshot.bin does not match the log: {e}"))?;
        self.snapshots.mark_restored(snap.through, bytes);
        self.drain();
        Ok(())
    }

    /// Runs the event loop on the calling thread, which sleeps in `Inbox::recv` between events.
    pub fn run(mut self, rx: tmpsc::Receiver<Ev>) {
        let mut inbox = Inbox::new(rx);
        let mut batch = Vec::with_capacity(GROUP + 1);
        if let DiskState::Local(disk) = std::mem::replace(&mut self.disk, DiskState::Detached) {
            let ev_tx = self.events.clone();
            self.persist.start(
                disk,
                move || !matches!(ev_tx.try_send(Ev::Written), Err(tmpsc::error::TrySendError::Closed(_))),
                persist::MAX_UNWRITTEN,
            );
        }
        self.start_applier();
        self.drain();
        self.persist.flush();
        self.hand_off();
        loop {
            // Due timers first: a steady stream of events must not starve retransmission,
            // hedging or catch-up.
            if !self.retired && self.replica.next_deadline().is_some_and(|t| t <= self.now()) {
                let now = self.now();
                let _ = self.replica.handle_timeout(now);
                self.drain();
                self.persist.flush();
                self.hand_off();
            }
            let mut stopping = self.retired;
            if !stopping {
                let wait = self.replica.next_deadline().map_or(Duration::from_secs(1), |Timestamp(t)| {
                    Duration::from_nanos(t.saturating_sub(self.now().0))
                });
                match inbox.recv(Some(Instant::now() + wait), &mut batch) {
                    Received::Events => {
                        for ev in batch.drain(..) {
                            if matches!(ev, Ev::Shutdown) {
                                stopping = true;
                                break;
                            }
                            self.on_event(ev);
                            if self.persist.should_flush_early() {
                                self.persist.flush();
                            }
                            if self.retired {
                                break;
                            }
                        }
                    }
                    Received::Timeout => {}
                    Received::Closed => stopping = true,
                }
            }
            self.on_written();
            self.persist.flush();
            self.maybe_snapshot();
            self.hand_off();
            if stopping || self.retired {
                drop(inbox);
                self.applies.take();
                let _ = self.apply_thread.take().map(thread::JoinHandle::join);
                self.persist.shutdown();
                return;
            }
        }
    }

    fn start_applier(&mut self) {
        if let ApplyState::Manual(applier, jobs) = std::mem::replace(&mut self.applier, ApplyState::Running) {
            self.apply_thread = Some(thread::spawn(move || applier.run(&jobs)));
        }
    }

    /// Hands this turn's jobs to the apply thread, waiting only while its queue is full.
    fn hand_off(&mut self) {
        if !self.to_apply.is_empty()
            && let Some(tx) = &self.applies
        {
            tx.send(std::mem::take(&mut self.to_apply)).expect("the apply thread stopped");
        }
    }

    /// Hands this turn's jobs over and applies them on the calling thread, for tests that
    /// drive the node by hand.
    #[cfg(all(test, not(feature = "shuttle")))]
    fn apply_now(&mut self) {
        self.hand_off();
        let ApplyState::Manual(applier, jobs) = &mut self.applier else {
            panic!("the apply thread is already running");
        };
        while let Ok(batch) = jobs.try_recv() {
            batch.into_iter().for_each(|job| applier.handle(job));
        }
    }

    fn on_event(&mut self, ev: Ev) {
        let now = self.now();
        match ev {
            Ev::Peer { frame: PeerFrame::Msg(f), .. } => {
                let _ = self.replica.handle(now, Input::Message(f.into_bytes()));
            }
            Ev::Peer { from, frame: PeerFrame::SnapshotRequest } => self.snapshots.send_to(from, &self.peers),
            Ev::Peer { from, frame: PeerFrame::Snapshot(bytes) } => {
                if self.snapshots.expects_from(from) {
                    self.install(bytes);
                }
            }
            Ev::Peer {
                from,
                frame: PeerFrame::GroupSnapshotChunk { cluster_id, through, offset, total_len, data },
            } if cluster_id == [0u8; 16] && self.snapshots.expects_from(from) => {
                if let Some(bytes) = self.snapshots.accept_chunk(through, offset, total_len, &data) {
                    self.install(bytes);
                }
            }
            Ev::Peer { .. } => {}
            Ev::Client { cmd, reply } => self.on_client(now, cmd, reply),
            Ev::Written | Ev::Shutdown => {} // `Written` taken by `on_written`; `Shutdown` handled in `run`
            Ev::SnapshotSaved { through, core, bytes, saved } => {
                self.snapshots.finish_save();
                match saved {
                    // The application snapshot is durable: the log below it may go.
                    Ok(true) => {
                        if self.replica.compact(now, Slot(through), core).is_ok() {
                            self.snapshots.record_saved_if_newest(through, bytes);
                        }
                    }
                    Ok(false) => {} // a newer (peer) snapshot was saved meanwhile
                    Err(e) => eprintln!("kv-tokio: cannot save snapshot ({e}); not compacting"),
                }
            }
            Ev::PeerSnapshotSaved { through, core, kv, bytes, saved } => {
                self.snapshots.finish_peer_save();
                match saved {
                    Ok(true) if self.replica.install_snapshot(now, Slot(through), core) == Ok(true) => {
                        self.to_apply.push(Job::Install(kv));
                        self.applied = through + 1;
                        self.snapshots.mark_installed(through);
                        self.snapshots.record_saved_if_newest(through, bytes);
                    }
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!("kv-tokio: cannot save the received snapshot ({e}); fencing this replica");
                        let _ = self.persist.fence_last_id();
                        self.replica.fence();
                    }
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
        for outcome in self.persist.drain_outcomes() {
            let now = self.now();
            match outcome {
                PersistOutcome::Durable { id, then } => {
                    for o in then {
                        self.peers.send_outbound(o);
                    }
                    let _ = self.replica.handle(now, Input::Persisted(id));
                    self.drain();
                }
                PersistOutcome::Failed { id } => {
                    eprintln!("kv-tokio: storage failed on persist {}; fencing this replica", id.0);
                    let _ = self.replica.handle(now, Input::StorageFailed);
                    self.drain();
                }
            }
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
                    Err(e) => drop(reply.send(refused(e))),
                }
            }
            Cmd::Read { range, linearizable: true } => match self.replica.read_barrier(now) {
                Ok(id) => drop(self.reads.insert(id, (range, reply))),
                Err(e) => drop(reply.send(refused(e))),
            },
            Cmd::Read { range, linearizable: false } => self.to_apply.push(Job::Read { range, reply }),
            Cmd::Stats => {
                let order: Vec<String> = self.replica.members().iter().map(|m| m.id.0.to_string()).collect();
                let stats = format!(
                    "STATS {:?} EGRESS {} LEADERS {}",
                    self.replica.metrics(),
                    self.peers.egress_summary(),
                    order.join(",")
                );
                let _ = reply.send(Reply::Text(stats));
            }
            Cmd::Reconfigure(members, leaders) => {
                // A member nobody can reach would be decided all the same, and could cost the
                // new epoch its quorum for good.
                let me = self.replica.id();
                if let Some(m) = members.iter().find(|m| **m != me && !self.peers.contains(m.0)) {
                    let _ =
                        reply.send(Reply::Text(format!("ERR unknown replica {} (add it to --peers)", m.0)));
                    return;
                }
                match self.replica.propose_reconfiguration(now, members, leaders) {
                    Ok(id) => self.to_apply.push(Job::Proposed { id, payload: Vec::new(), reply }),
                    Err(e) => drop(reply.send(refused(e))),
                }
            }
            Cmd::LeaderOrder(order) => match self.replica.propose_leader_order(now, order) {
                Ok(id) => self.to_apply.push(Job::Proposed { id, payload: Vec::new(), reply }),
                Err(e) => drop(reply.send(refused(e))),
            },
            Cmd::Split { .. } | Cmd::Merge { .. } => {
                let _ = reply.send(Reply::Text("ERR split/merge requires multi-group mode".to_owned()));
            }
            Cmd::Scoped { group: 1, inner } => self.on_client(now, *inner, reply),
            Cmd::Scoped { group, .. } => {
                let _ = reply.send(Reply::Text(format!("ERR unknown group {group} in single-group mode")));
            }
        }
    }

    /// Validates a peer snapshot without mutating state and offloads its durable write.
    fn install(&mut self, bytes: Bytes) {
        if self.snapshots.is_peer_saving() {
            return;
        }
        let Some(snap) = decode_snapshot(&bytes) else { return };
        if self.replica.can_install_snapshot(Slot(snap.through), &snap.core) != Ok(true) {
            return;
        }
        self.snapshots.begin_peer_save(snap, bytes, self.events.clone());
    }

    /// Takes every pending action; persists wait for `persist.flush()`.
    fn drain(&mut self) {
        let mut actions = Vec::new();
        self.replica.poll_actions(&mut actions);
        for a in actions {
            match a {
                Action::Send(o) => self.peers.send_outbound(o),
                Action::Persist { id, records, then, mode } => {
                    self.persist.queue(id, records, then, mode.is_replace());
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
                    if self.snapshots.should_request(peer.0, Instant::now()) {
                        self.peers.send(peer.0, PeerFrame::SnapshotRequest);
                    }
                }
                Action::Reconfigured { epoch, from, members } => {
                    eprintln!("kv-tokio: epoch {epoch} from slot {}: members {members:?}", from.0);
                }
                // The new members durably hold everything this replica was needed for, and no
                // change decided before the replica's own read barrier added it back.
                Action::Retired { epoch } => {
                    eprintln!("kv-tokio: not a member of epoch {epoch} and no longer needed; exiting");
                    self.retired = true;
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

    /// Asks the apply thread for a snapshot at the last slot handed to it, with the replica
    /// state taken at the same point (`core_state` covers exactly the commits emitted so
    /// far). Once it is durable (`Ev::SnapshotSaved`), the replica compacts its log through
    /// it: never past what was applied and saved.
    fn maybe_snapshot(&mut self) {
        if let Some(job) = self.snapshots.maybe_take(self.applied, || self.replica.core_state()) {
            self.to_apply.push(job);
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod incarnation_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod p0_install_tests;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
