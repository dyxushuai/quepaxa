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
    let range =
        |kvs| Reply::Done(Applied { revision: 1, response: Response::Range { kvs, more: false, count: 0 } });
    assert_eq!(line(range(vec![(b"k".as_slice().into(), value)])), "VALUE v");
    assert_eq!(line(range(Vec::new())), "NONE");
    let two_lines = Entry { value: b"a\nOK".as_slice().into(), create: 1, modified: 1, version: 1 };
    assert!(line(range(vec![(b"k".as_slice().into(), two_lines)])).starts_with("ERR "));
    assert_eq!(line(Reply::Done(put_result(1))), "OK");
    assert_eq!(line(Reply::Unknown { revision: 1 }), "ERR outcome unknown (resolved by snapshot at rev 1)");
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

#[cfg(all(test, not(feature = "shuttle")))]
mod line_tests {
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    #[derive(Debug)]
    struct TestClientEv {
        #[expect(dead_code, reason = "tests inspect pipeline capacity; cmd/reply kept alive")]
        cmd: Cmd,
        #[expect(dead_code, reason = "tests inspect pipeline capacity; cmd/reply kept alive")]
        reply: oneshot::Sender<Reply>,
    }

    impl From<(Cmd, oneshot::Sender<Reply>)> for TestClientEv {
        fn from((cmd, reply): (Cmd, oneshot::Sender<Reply>)) -> Self {
            Self { cmd, reply }
        }
    }

    /// A client connection served by `serve_line`, with the node side of its events.
    async fn connect() -> (TcpStream, tmpsc::Receiver<TestClientEv>) {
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
        let held: Vec<TestClientEv> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        assert!(held.len() <= MAX_PIPELINE + 2, "{} requests taken in", held.len());
        assert!(held.len() >= MAX_PIPELINE, "{} requests taken in", held.len());
    }

    #[tokio::test]
    async fn failed_auth_closes_connection_after_five_consecutive_failures() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (events, _rx) = tmpsc::channel::<TestClientEv>(16);
        tokio::spawn(async move {
            let (r, w) = listener.accept().await.unwrap().0.into_split();
            serve_line_with_policy(r, w, events, AuthPolicy::admin(Some("secret".to_owned()))).await;
        });

        let mut s = TcpStream::connect(addr).await.unwrap();
        let (r, mut w) = s.split();
        let mut reader = BufReader::new(r);
        let started = std::time::Instant::now();
        for i in 0..5 {
            w.write_all(b"AUTH bad\n").await.unwrap();
            let mut line = String::new();
            let n = reader.read_line(&mut line).await.unwrap();
            assert!(n > 0, "expected error reply on attempt {i}");
            assert_eq!(line.trim(), "ERR unauthorized");
        }
        assert!(
            started.elapsed() >= Duration::from_millis(800),
            "expected auth failure backoff, elapsed={:?}",
            started.elapsed()
        );
        let mut eof = String::new();
        let n = reader.read_line(&mut eof).await.unwrap();
        assert_eq!(n, 0, "connection should close after 5 consecutive AUTH failures, got {eof:?}");
    }
}
