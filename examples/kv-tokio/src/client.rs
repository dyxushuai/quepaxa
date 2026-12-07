//! What clients ask the event loop for, what they get back, and how a committed request's
//! result finds the client waiting for it. Both front ends (lines and etcd gRPC) use these.

use std::collections::HashMap;
use std::time::Duration;

use quepaxa::{DropReason, NodeId, ProposalId};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::node::Ev;
use crate::ops::{Applied, RangeReq, Request, Response};

#[derive(Debug)]
pub enum Cmd {
    /// A request that goes through the log (put, delete range, transaction).
    Write(Request),
    /// A range: through a read barrier when linearizable, else from local state.
    Read { range: RangeReq, linearizable: bool },
    /// The replica's counters, on one line.
    Stats,
    /// New members, preferred leaders first (empty: by id).
    Reconfigure(Vec<NodeId>, Vec<NodeId>),
    /// A new leader order for the members in force.
    LeaderOrder(Vec<NodeId>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Done(Applied),
    /// The request committed but its result is not known here: an installed snapshot
    /// resolved it. `revision` is the store revision when the reply was made.
    Unknown {
        revision: u64,
    },
    Text(String),
    Failed(Failure),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    /// The replica refused the request; nothing was proposed.
    Refused(quepaxa::Error),
    /// The replica fenced before the outcome was known: it may or may not commit.
    OutcomeUnknown,
    /// The replica fenced; the read was not served.
    Fenced,
    /// A membership change was ignored: another change or a rotation came first.
    Superseded,
    /// A membership change was decided, but a snapshot hid whether it was applied.
    Unresolved,
}

/// The line protocol's reply to a request.
pub fn line(reply: Reply) -> String {
    match reply {
        Reply::Done(Applied { response: Response::Range { kvs, .. }, .. }) => match kvs.first() {
            // A line break would split the reply; such a value came in over gRPC.
            Some((_, e)) if e.value.iter().any(|b| matches!(b, b'\n' | b'\r')) => {
                "ERR value contains a line break; read it over the etcd API".to_owned()
            }
            Some((_, e)) => format!("VALUE {}", String::from_utf8_lossy(&e.value)),
            None => "NONE".to_owned(),
        },
        Reply::Done(_) | Reply::Unknown { .. } => "OK".to_owned(),
        Reply::Text(t) => t,
        Reply::Failed(Failure::Refused(e)) => format!("ERR {e}"),
        Reply::Failed(Failure::OutcomeUnknown) => "ERR outcome unknown (replica fenced)".to_owned(),
        Reply::Failed(Failure::Fenced) => "ERR replica fenced".to_owned(),
        Reply::Failed(Failure::Superseded) => "ERR change superseded; propose it again".to_owned(),
        Reply::Failed(Failure::Unresolved) => "ERR change decided; check the members in force".to_owned(),
    }
}

/// Proposals this replica made and is waiting on.
#[derive(Default)]
pub struct Pending {
    /// The proposal's payload (empty for a reconfiguration) and its client.
    writes: HashMap<ProposalId, (Vec<u8>, oneshot::Sender<Reply>)>,
    /// Results of this replica's own committed entries, by id: the slot they committed in.
    results: HashMap<ProposalId, Vec<(u64, Applied)>>,
}

impl Pending {
    pub fn has_writes(&self) -> bool {
        !self.writes.is_empty()
    }

    pub fn write(&mut self, id: ProposalId, payload: Vec<u8>, reply: oneshot::Sender<Reply>) {
        self.writes.insert(id, (payload, reply));
    }

    /// An entry this replica originated was applied in `slot`. Its result is kept only if a
    /// client waits on that id with the same payload. The caller must first filter entries
    /// to the current incarnation: payload equality cannot distinguish two identical requests.
    pub fn applied(&mut self, slot: u64, id: ProposalId, payload: &[u8], applied: Applied) {
        if self.writes.get(&id).is_some_and(|(p, _)| p == payload) {
            self.results.entry(id).or_default().push((slot, applied));
        }
    }

    /// `id` committed in `slot` (or, after a snapshot, at or before it): answers its client.
    pub fn committed(&mut self, id: ProposalId, slot: u64, revision: u64) {
        let found = self.results.remove(&id).and_then(|rs| rs.into_iter().find(|(s, _)| *s == slot));
        if let Some((payload, reply)) = self.writes.remove(&id) {
            let r = match found {
                Some((_, applied)) => Reply::Done(applied),
                None if payload.is_empty() => Reply::Text("OK".to_owned()),
                None => Reply::Unknown { revision },
            };
            let _ = reply.send(r);
        }
    }

    pub fn dropped(&mut self, id: ProposalId, reason: DropReason) {
        self.results.remove(&id);
        if let Some((_, reply)) = self.writes.remove(&id) {
            let failure = match reason {
                DropReason::Superseded => Failure::Superseded,
                DropReason::Unresolved => Failure::Unresolved,
                _ => Failure::OutcomeUnknown,
            };
            let _ = reply.send(Reply::Failed(failure));
        }
    }
}

/// Longest request line; a longer one is answered with an error and closes the connection.
pub const MAX_LINE: usize = 1 << 20;
/// Requests one connection may have queued for replies (plus the one being written and the
/// one being read); past that, its requests are no longer read (TCP pushes back on the
/// client) until replies drain.
pub const MAX_PIPELINE: usize = 1024;

pub fn parse_cmd(line: &str) -> Option<Cmd> {
    let ids = |s: &str| s.split(',').map(|i| i.parse().map(NodeId)).collect::<Result<Vec<_>, _>>().ok();
    let words: Vec<&str> = line.split_whitespace().collect();
    match words[..] {
        ["PUT", k, v] => Some(Cmd::Write(Request::Put { key: k.into(), value: v.into(), prev_kv: false })),
        ["GET", k] => Some(Cmd::Read { range: RangeReq::key(k.as_bytes()), linearizable: true }),
        ["STALE", k] => Some(Cmd::Read { range: RangeReq::key(k.as_bytes()), linearizable: false }),
        ["STATS"] => Some(Cmd::Stats),
        ["RECONFIGURE", members] => Some(Cmd::Reconfigure(ids(members)?, Vec::new())),
        ["RECONFIGURE", members, "LEADERS", order] => Some(Cmd::Reconfigure(ids(members)?, ids(order)?)),
        ["LEADERS", order] => Some(Cmd::LeaderOrder(ids(order)?)),
        _ => None,
    }
}

/// Pipelined client connection: requests go to the node as they arrive, replies are
/// written in request order.
pub async fn serve_line(
    r: impl AsyncRead + Unpin,
    w: impl AsyncWrite + Unpin + Send + 'static,
    events: tmpsc::Sender<Ev>,
) {
    let (tx, mut replies) = tmpsc::channel::<oneshot::Receiver<Reply>>(MAX_PIPELINE);
    let writer = tokio::spawn(async move {
        // Replies already available are written together; the buffer is flushed before
        // waiting on one that is not.
        let mut w = BufWriter::new(w);
        while let Some(mut rx) = replies.recv().await {
            let reply_line = match rx.try_recv() {
                Ok(reply) => line(reply),
                Err(TryRecvError::Empty) => {
                    if w.flush().await.is_err() {
                        return;
                    }
                    rx.await.map_or_else(|_| "ERR node stopped".to_owned(), line)
                }
                Err(TryRecvError::Closed) => "ERR node stopped".to_owned(),
            };
            let written = w.write_all(reply_line.as_bytes()).await.and(w.write_all(b"\n").await);
            if written.is_err() || (replies.is_empty() && w.flush().await.is_err()) {
                return;
            }
        }
    });
    let mut r = BufReader::new(r);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        if !matches!((&mut r).take(MAX_LINE as u64 + 1).read_until(b'\n', &mut buf).await, Ok(1..)) {
            break;
        }
        let (reply, rx) = oneshot::channel();
        if buf.len() > MAX_LINE && buf.last() != Some(&b'\n') {
            let _ = reply.send(Reply::Text(format!("ERR line longer than {MAX_LINE} bytes")));
            let _ = tx.send(rx).await;
            drop(tx);
            // The writer closes its side once the error is out; the rest of the input is
            // read and dropped meanwhile, as closing with unread input would reset the
            // connection (macOS, Windows) and could discard the error.
            let mut sink = tokio::io::sink();
            let drain = tokio::io::copy(&mut r, &mut sink);
            let _ = tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(writer, drain) }).await;
            return;
        }
        let text = buf.strip_suffix(b"\n").map_or(&buf[..], |l| l.strip_suffix(b"\r").unwrap_or(l));
        match std::str::from_utf8(text).ok().and_then(parse_cmd) {
            Some(cmd) => {
                if events.send(Ev::Client { cmd, reply }).await.is_err() {
                    break;
                }
            }
            None => {
                let _ = reply.send(Reply::Text(
                    "ERR expected PUT <k> <v> | GET <k> | STALE <k> | STATS | RECONFIGURE <ids> [LEADERS <ids>] | LEADERS <ids>"
                        .to_owned(),
                ));
            }
        }
        if tx.send(rx).await.is_err() {
            break;
        }
    }
    drop(tx);
    let _ = writer.await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::Response;

    fn put_result(revision: u64) -> Applied {
        Applied { revision, response: Response::Put { prev: None } }
    }

    fn waiting(p: &mut Pending, id: u64, payload: &[u8]) -> oneshot::Receiver<Reply> {
        let (tx, rx) = oneshot::channel();
        p.write(ProposalId(id), payload.to_vec(), tx);
        rx
    }

    #[test]
    fn a_committed_request_gets_the_result_of_its_own_slot() {
        let mut p = Pending::default();
        let mut rx = waiting(&mut p, 1, b"req");
        p.applied(7, ProposalId(1), b"req", put_result(3));
        p.committed(ProposalId(1), 7, 3);
        assert_eq!(rx.try_recv(), Ok(Reply::Done(put_result(3))));
    }

    #[test]
    fn a_late_entry_of_an_earlier_incarnation_does_not_answer_a_new_proposal() {
        let mut p = Pending::default();
        let mut rx = waiting(&mut p, 1, b"new");
        // The old incarnation's id 1 carried another request.
        p.applied(5, ProposalId(1), b"old", put_result(2));
        p.applied(6, ProposalId(1), b"new", put_result(3));
        p.committed(ProposalId(1), 6, 3);
        assert_eq!(rx.try_recv(), Ok(Reply::Done(put_result(3))));
    }

    #[test]
    fn a_proposal_resolved_by_a_snapshot_has_an_unknown_result() {
        let mut p = Pending::default();
        let mut rx = waiting(&mut p, 4, b"txn");
        p.committed(ProposalId(4), 90, 12);
        assert_eq!(rx.try_recv(), Ok(Reply::Unknown { revision: 12 }));
        let mut reconf = waiting(&mut p, 5, b"");
        p.committed(ProposalId(5), 91, 12);
        assert_eq!(reconf.try_recv(), Ok(Reply::Text("OK".to_owned())));
    }

    #[test]
    fn a_dropped_proposal_reports_an_unknown_outcome_and_leaves_nothing_behind() {
        let mut p = Pending::default();
        let mut rx = waiting(&mut p, 2, b"req");
        p.applied(3, ProposalId(2), b"req", put_result(1));
        p.dropped(ProposalId(2), DropReason::Fenced);
        assert_eq!(rx.try_recv(), Ok(Reply::Failed(Failure::OutcomeUnknown)));
        assert!(p.writes.is_empty() && p.results.is_empty());
    }

    #[test]
    fn an_ignored_change_reports_why() {
        let mut p = Pending::default();
        let mut superseded = waiting(&mut p, 2, b"");
        let mut unresolved = waiting(&mut p, 3, b"");
        p.dropped(ProposalId(2), DropReason::Superseded);
        p.dropped(ProposalId(3), DropReason::Unresolved);
        assert_eq!(superseded.try_recv(), Ok(Reply::Failed(Failure::Superseded)));
        assert_eq!(unresolved.try_recv(), Ok(Reply::Failed(Failure::Unresolved)));
    }

    #[test]
    fn lines_keep_the_old_protocol() {
        use crate::kv::Entry;
        let value = Entry { value: b"v".as_slice().into(), create: 1, modified: 1, version: 1 };
        let range = |kvs| {
            Reply::Done(Applied { revision: 1, response: Response::Range { kvs, more: false, count: 0 } })
        };
        assert_eq!(line(range(vec![(b"k".as_slice().into(), value)])), "VALUE v");
        assert_eq!(line(range(Vec::new())), "NONE");
        let two_lines = Entry { value: b"a\nOK".as_slice().into(), create: 1, modified: 1, version: 1 };
        assert!(line(range(vec![(b"k".as_slice().into(), two_lines)])).starts_with("ERR "));
        assert_eq!(line(Reply::Done(put_result(1))), "OK");
        assert_eq!(line(Reply::Unknown { revision: 1 }), "OK");
        assert_eq!(
            line(Reply::Failed(Failure::Refused(quepaxa::Error::Busy))),
            format!("ERR {}", quepaxa::Error::Busy)
        );
    }

    #[test]
    fn leader_orders_parse_alone_and_with_members() {
        let order = [NodeId(2), NodeId(0), NodeId(1)];
        assert!(matches!(parse_cmd("LEADERS 2,0,1"), Some(Cmd::LeaderOrder(o)) if o == order));
        assert!(matches!(
            parse_cmd("RECONFIGURE 0,1,2 LEADERS 2,0,1"),
            Some(Cmd::Reconfigure(m, o)) if m == [NodeId(0), NodeId(1), NodeId(2)] && o == order
        ));
        assert!(parse_cmd("LEADERS 2,x").is_none());
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod line_tests {
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    /// A client connection served by `serve_line`, with the node side of its events.
    async fn connect() -> (TcpStream, tmpsc::Receiver<Ev>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (events, rx) = tmpsc::channel(4 * MAX_PIPELINE);
        tokio::spawn(async move {
            let (r, w) = listener.accept().await.unwrap().0.into_split();
            serve_line(r, w, events).await
        });
        (TcpStream::connect(addr).await.unwrap(), rx)
    }

    #[tokio::test]
    async fn an_overlong_line_is_refused() {
        let (s, _events) = connect().await;
        let (r, mut w) = s.into_split();
        // More than the server reads before giving up: it must not reset the connection.
        tokio::spawn(async move { w.write_all(&vec![b'x'; 2 * MAX_LINE]).await });
        let mut reply = String::new();
        BufReader::new(r).read_to_string(&mut reply).await.unwrap();
        assert_eq!(reply, format!("ERR line longer than {MAX_LINE} bytes\n"), "then the connection closes");
    }

    #[tokio::test]
    async fn a_client_that_never_reads_cannot_queue_unbounded_requests() {
        let (s, mut events) = connect().await;
        let (_r, mut w) = s.into_split();
        // The node never answers: every request stays outstanding.
        tokio::spawn(async move {
            for _ in 0..3 * MAX_PIPELINE {
                if w.write_all(b"GET k\n").await.is_err() {
                    return;
                }
            }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let held: Vec<Ev> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        assert!(held.len() <= MAX_PIPELINE + 2, "{} requests taken in", held.len());
        assert!(held.len() >= MAX_PIPELINE, "{} requests taken in", held.len());
    }
}
