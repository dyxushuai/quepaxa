//! Whole-node write, snapshot-save, and apply handoff tests under shuttle's schedulers:
//! PCT samples a whole node's interleavings, and DFS explores snapshot saves and apply
//! handoffs exhaustively.

use quepaxa::{Config, NodeId};
use tokio::sync::oneshot;

use super::*;
use crate::client::{Cmd, Reply};
use crate::kv::Kv;
use crate::ops::{Applied, Request, Response};
use crate::persist::MAX_UNWRITTEN;
use crate::persist::shuttle_tests::{MemLog, dfs};

/// Runs `f` under `iterations` PCT schedules from a fixed seed.
fn pct(iterations: usize, f: impl Fn() + Send + Sync + 'static) {
    let mut config = shuttle::Config::new();
    // The replica's calls need more than the default 60 KiB of stack.
    config.stack_size = 1 << 20;
    shuttle::Runner::new(shuttle::scheduler::PctScheduler::new_from_seed(7, 3, iterations), config).run(f);
}

/// What a run of `writes` produced.
struct Outcome {
    replies: Vec<Option<Reply>>,
    /// A linearizable read of the first write's key, made once every write was decided.
    read: Option<Reply>,
    /// Appends the writer attempted.
    appends: usize,
    fenced: bool,
}

/// Takes events, as the event loop does, until every persist handed to the writer is
/// reported (in a single-member cluster, every proposal is then decided) or the storage
/// failure has fenced the replica. Hands each turn's jobs to the apply thread.
fn settle(n: &mut Node, inbox: &mut Inbox) {
    loop {
        n.on_written();
        n.persist.flush();
        n.hand_off();
        if n.persist.is_settled() {
            return;
        }
        // Parks until the writer reports or the queued event is taken; a lost wake-up
        // leaves this thread parked for good, which shuttle reports as a deadlock.
        let _ = inbox.recv(None, &mut Vec::new());
    }
}

/// A single-member node writing through `log`, with its writer and apply threads, as its
/// event loop would: `writes` client writes, each flushed at once, then events taken until
/// every write is decided or the storage failure has fenced the replica, then a
/// linearizable read. The event queue holds one event, and one other event is queued at
/// the start, so the writer may find it full when it reports. The replies are taken once
/// the apply thread has stopped.
fn writes(count: usize, max_unwritten: u64, log: MemLog) -> Outcome {
    let cfg = Config::new([1; 16], NodeId(0), vec![NodeId(0)], [2; 32]);
    let replica = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let (events, rx) = tmpsc::channel(1);
    events.try_send(Ev::Written).unwrap();
    let mut inbox = Inbox::new(rx);
    let snapshots = SnapshotWriter::new(&std::env::temp_dir());
    let mut n = Node::with_detached_disk(replica, snapshots, Peers::default(), u64::MAX, events.clone());
    n.drain();
    let state = log.state.clone();
    n.persist.start(
        log,
        move || !matches!(events.try_send(Ev::Written), Err(tmpsc::error::TrySendError::Closed(_))),
        max_unwritten,
    );
    let ApplyState::Manual(applier, jobs) = std::mem::replace(&mut n.applier, ApplyState::Running) else {
        panic!("expected manual applier");
    };
    let apply = thread::spawn(move || applier.run(&jobs));
    let mut answers = Vec::new();
    for i in 0..count {
        let (reply, answer) = oneshot::channel();
        let put = Request::Put { key: format!("k{i}").into_bytes(), value: b"v".to_vec(), prev_kv: false };
        n.on_client(n.now(), Cmd::Write(put), reply);
        n.drain();
        n.persist.flush();
        n.hand_off();
        answers.push(answer);
    }
    settle(&mut n, &mut inbox);
    let fenced = n.persist.is_fenced();
    let (reply, mut read) = oneshot::channel();
    n.on_client(n.now(), Cmd::Read { range: RangeReq::key(b"k0"), linearizable: true }, reply);
    n.drain();
    n.persist.flush();
    settle(&mut n, &mut inbox);
    // Closes the apply queue: the apply thread stops once it has taken every job.
    drop(n);
    apply.join().unwrap();
    let replies = answers.iter_mut().map(|a| a.try_recv().ok()).collect();
    let appends = state.lock().unwrap().1;
    Outcome { replies, read: read.try_recv().ok(), appends, fenced }
}

/// Every write is answered, in order, a read after them sees them, and no event-loop wait
/// outlives the writer.
fn every_write_commits(max_unwritten: u64) {
    let out = writes(2, max_unwritten, MemLog::default());
    assert!(!out.fenced);
    for (i, r) in out.replies.iter().enumerate() {
        let Some(Reply::Done(applied)) = r else { panic!("write {i} answered {r:?}") };
        assert_eq!(applied.revision, i as u64 + 1, "writes commit in order");
    }
    let Some(Reply::Done(Applied { revision: 2, response: Response::Range { kvs, .. } })) = &out.read else {
        panic!("the read after both writes answered {:?}", out.read)
    };
    assert_eq!(kvs.len(), 1, "the read missed a decided write");
    assert!(out.appends > 0);
}

#[test]
fn writes_commit_under_sampled_schedules() {
    // One byte: every flush waits for the writer to catch up with the one before.
    pct(2_000, || every_write_commits(1));
    pct(2_000, || every_write_commits(MAX_UNWRITTEN));
}

#[test]
fn a_failed_append_fences_the_node_under_sampled_schedules() {
    pct(2_000, || {
        // Every flush waits for the one before, so the second write is the second append.
        let out = writes(2, 1, MemLog { fail_at: Some(2), ..MemLog::default() });
        assert!(out.fenced, "the storage failure fenced the replica");
        assert_eq!(out.appends, 2, "the writer stopped at the failure");
        assert!(
            !matches!(out.replies[1], Some(Reply::Done(_))),
            "a write that never reached the log was acknowledged"
        );
    });
}

#[test]
fn concurrent_snapshot_saves_keep_the_newest() {
    dfs(|| {
        let dir = std::env::temp_dir().join(format!("kv-tokio-shuttle-snap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let _ = std::fs::remove_file(dir.join("snapshot.bin"));
        let w = SnapshotWriter::new(&dir);
        let older = {
            let w = w.clone();
            thread::spawn(move || w.save(10, b"through 10").unwrap())
        };
        assert!(w.save(20, b"through 20").unwrap(), "nothing newer was saved");
        older.join().unwrap();
        assert_eq!(std::fs::read(dir.join("snapshot.bin")).unwrap(), b"through 20");
    });
}

/// The apply handoff alone: the event loop hands over one job per batch through a queue of
/// one batch, so it waits for the apply thread whenever the queue is full. A write, its
/// commit, a read released after it, a snapshot install and a commit on top of that.
#[test]
fn the_apply_handoff_keeps_the_order_under_every_schedule() {
    dfs(|| {
        let me = NodeId(0);
        let entry = |id, value: &[u8]| {
            quepaxa::Entry::new(
                me,
                1,
                ProposalId(id),
                Bytes::from(
                    Request::Put { key: b"k".to_vec(), value: value.to_vec(), prev_kv: false }.encode(),
                ),
            )
        };
        let (events, _rx) = tmpsc::channel(1);
        let applier = Applier::new(me, 1, SnapshotWriter::new(&std::env::temp_dir()), move |s| {
            let _ = events.blocking_send(Ev::SnapshotSaved {
                through: s.through,
                core: s.core,
                bytes: s.bytes,
                saved: s.saved,
            });
        });
        let (applies, jobs) = mpsc::sync_channel(1);
        let apply = thread::spawn(move || applier.run(&jobs));
        let (write, mut written) = oneshot::channel();
        let (read, mut first) = oneshot::channel();
        let (read2, mut second) = oneshot::channel();
        let mut installed = Kv::default();
        for _ in 0..5 {
            installed.next_revision();
        }
        let payload = entry(1, b"1").payload.to_vec();
        for job in [
            Job::Proposed { id: ProposalId(1), payload, reply: write },
            Job::Commit { slot: 0, entries: vec![entry(1, b"1")] },
            Job::Committed { id: ProposalId(1), slot: 0 },
            Job::Read { range: RangeReq::key(b"k"), reply: read },
            Job::Install(installed),
            Job::Commit { slot: 9, entries: vec![entry(2, b"2")] },
            Job::Read { range: RangeReq::key(b"k"), reply: read2 },
        ] {
            applies.send(vec![job]).unwrap();
        }
        drop(applies);
        apply.join().unwrap();
        let revision = |r: Result<Reply, _>| match r {
            Ok(Reply::Done(a)) => a.revision,
            other => panic!("{other:?}"),
        };
        assert_eq!(revision(written.try_recv()), 1, "the write's own result");
        assert_eq!(revision(first.try_recv()), 1, "the read saw the commit before it");
        assert_eq!(revision(second.try_recv()), 6, "the commit after the install applied on top of it");
    });
}
