//! What clients ask the event loop for, what they get back, and how a committed request's
//! result finds the client waiting for it. Both front ends (lines and etcd gRPC) use these.

use std::collections::HashMap;
use std::time::Duration;

use quepaxa::{DropReason, NodeId, ProposalId};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::ops::{Applied, RangeReq, Request, Response};

/// Default idle timeout before closing an inactive client line connection (K15).
pub const CLIENT_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
/// Maximum time a socket write or flush on a client/admin line connection may stall before closing.
pub const CLIENT_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONSECUTIVE_AUTH_FAILURES: u8 = 5;
const AUTH_FAILURE_DELAY: Duration = Duration::from_millis(200);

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
    /// Multi-group online split (`SPLIT <parent> <child> <key> <members>`).
    Split { parent: u64, child: u64, key: Vec<u8>, members: Vec<NodeId> },
    /// Multi-group merge (`MERGE <source> <target>`).
    Merge { source: u64, target: u64 },
    /// Explicit group target prefix (`@<gid> <cmd>`).
    Scoped { group: u64, inner: Box<Cmd> },
}

impl Cmd {
    /// Whether this command is a cluster-control / topology admin command.
    #[must_use]
    pub fn is_admin(&self) -> bool {
        match self {
            Self::Reconfigure(..) | Self::LeaderOrder(_) | Self::Split { .. } | Self::Merge { .. } => true,
            Self::Scoped { inner, .. } => inner.is_admin(),
            Self::Write(_) | Self::Read { .. } | Self::Stats => false,
        }
    }
}

/// Access policy and idle timeout for a line-protocol listener.
#[derive(Clone, Debug)]
pub struct AuthPolicy {
    pub allow_admin: bool,
    pub admin_token: Option<String>,
    pub idle_timeout: Duration,
}

impl AuthPolicy {
    #[must_use]
    pub fn public_client(allow_token_auth: Option<String>) -> Self {
        let allow_admin = allow_token_auth.is_some();
        Self { allow_admin, admin_token: allow_token_auth, idle_timeout: CLIENT_IDLE_TIMEOUT }
    }

    #[must_use]
    pub fn admin(admin_token: Option<String>) -> Self {
        Self { allow_admin: true, admin_token, idle_timeout: CLIENT_IDLE_TIMEOUT }
    }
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
        Reply::Done(_) => "OK".to_owned(),
        Reply::Unknown { revision } => {
            format!("ERR outcome unknown (resolved by snapshot at rev {revision})")
        }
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
    results: HashMap<ProposalId, Vec<(u64, Reply)>>,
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
            self.results.entry(id).or_default().push((slot, Reply::Done(applied)));
        }
    }

    /// Records a local write that committed after its group's key range changed (K1).
    pub fn rejected(&mut self, slot: u64, id: ProposalId, payload: &[u8], reason: &'static str) {
        if self.writes.get(&id).is_some_and(|(p, _)| p == payload) {
            self.results
                .entry(id)
                .or_default()
                .push((slot, Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange(reason)))));
        }
    }

    /// `id` committed in `slot` (or, after a snapshot, at or before it): answers its client.
    pub fn committed(&mut self, id: ProposalId, slot: u64, revision: u64) {
        let found = self.results.remove(&id).and_then(|rs| rs.into_iter().find(|(s, _)| *s == slot));
        if let Some((payload, reply)) = self.writes.remove(&id) {
            let r = match found {
                Some((_, reply_val)) => reply_val,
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
    let words: Vec<&str> = line.split_whitespace().collect();
    if let Some(first) = words.first()
        && let Some(raw_gid) = first.strip_prefix('@')
    {
        let group = raw_gid.parse::<u64>().ok()?;
        let inner = parse_words(&words[1..])?;
        return Some(Cmd::Scoped { group, inner: Box::new(inner) });
    }
    parse_words(&words)
}

fn parse_words(words: &[&str]) -> Option<Cmd> {
    let ids = |s: &str| s.split(',').map(|i| i.parse().map(NodeId)).collect::<Result<Vec<_>, _>>().ok();
    match words {
        ["PUT", k, v] => {
            Some(Cmd::Write(Request::Put { key: (*k).into(), value: (*v).into(), prev_kv: false }))
        }
        ["GET", k] => Some(Cmd::Read { range: RangeReq::key(k.as_bytes()), linearizable: true }),
        ["STALE", k] => Some(Cmd::Read { range: RangeReq::key(k.as_bytes()), linearizable: false }),
        ["STATS"] => Some(Cmd::Stats),
        ["RECONFIGURE", members] => Some(Cmd::Reconfigure(ids(members)?, Vec::new())),
        ["RECONFIGURE", members, "LEADERS", order] => Some(Cmd::Reconfigure(ids(members)?, ids(order)?)),
        ["LEADERS", order] => Some(Cmd::LeaderOrder(ids(order)?)),
        ["SPLIT", parent, child, key, members] => Some(Cmd::Split {
            parent: parent.parse().ok()?,
            child: child.parse().ok()?,
            key: key.as_bytes().to_vec(),
            members: ids(members)?,
        }),
        ["MERGE", source, target] => {
            Some(Cmd::Merge { source: source.parse().ok()?, target: target.parse().ok()? })
        }
        _ => None,
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = (a.len() ^ b.len()) as u64;
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= u64::from(std::hint::black_box(x ^ y));
    }
    std::hint::black_box(diff) == 0
}

/// Pipelined client connection: requests go to the node as they arrive, replies are
/// written in request order.
#[cfg(all(test, not(feature = "shuttle")))]
pub async fn serve_line<E>(
    r: impl AsyncRead + Unpin,
    w: impl AsyncWrite + Unpin + Send + 'static,
    events: tmpsc::Sender<E>,
) where
    E: From<(Cmd, oneshot::Sender<Reply>)> + Send + 'static,
{
    serve_line_with_policy(r, w, events, AuthPolicy::public_client(None)).await;
}

/// Pipelined client/admin connection enforcing [`AuthPolicy`] and idle read timeout (K7, K15).
pub async fn serve_line_with_policy<E>(
    r: impl AsyncRead + Unpin,
    w: impl AsyncWrite + Unpin + Send + 'static,
    events: tmpsc::Sender<E>,
    policy: AuthPolicy,
) where
    E: From<(Cmd, oneshot::Sender<Reply>)> + Send + 'static,
{
    serve_line_with_timeouts(r, w, events, policy, CLIENT_WRITE_TIMEOUT).await;
}

pub(crate) async fn serve_line_with_timeouts<E>(
    r: impl AsyncRead + Unpin,
    w: impl AsyncWrite + Unpin + Send + 'static,
    events: tmpsc::Sender<E>,
    policy: AuthPolicy,
    write_timeout: Duration,
) where
    E: From<(Cmd, oneshot::Sender<Reply>)> + Send + 'static,
{
    let (tx, mut replies) = tmpsc::channel::<oneshot::Receiver<Reply>>(MAX_PIPELINE);
    let (writer_done_tx, mut writer_done_rx) = oneshot::channel::<()>();
    let mut writer = tokio::spawn(async move {
        let _done = writer_done_tx;
        // Replies already available are written together; the buffer is flushed before
        // waiting on one that is not.
        let mut w = BufWriter::new(w);
        while let Some(mut rx) = replies.recv().await {
            let reply_line = match rx.try_recv() {
                Ok(reply) => line(reply),
                Err(TryRecvError::Empty) => {
                    if !matches!(tokio::time::timeout(write_timeout, w.flush()).await, Ok(Ok(()))) {
                        return;
                    }
                    rx.await.map_or_else(|_| "ERR node stopped".to_owned(), line)
                }
                Err(TryRecvError::Closed) => "ERR node stopped".to_owned(),
            };
            let write_res = tokio::time::timeout(write_timeout, async {
                w.write_all(reply_line.as_bytes()).await?;
                w.write_all(b"\n").await
            })
            .await;
            if !matches!(write_res, Ok(Ok(()))) {
                return;
            }
            if replies.is_empty()
                && !matches!(tokio::time::timeout(write_timeout, w.flush()).await, Ok(Ok(())))
            {
                return;
            }
        }
    });
    let mut r = BufReader::new(r);
    let mut buf = Vec::new();
    let mut authed = policy.admin_token.is_none();
    let mut failed_auths: u8 = 0;
    loop {
        buf.clear();
        let mut line_reader = (&mut r).take(MAX_LINE as u64 + 1);
        let read_res = tokio::select! {
            biased;
            _ = &mut writer_done_rx => break,
            res = tokio::time::timeout(policy.idle_timeout, line_reader.read_until(b'\n', &mut buf)) => res,
        };
        if !matches!(read_res, Ok(Ok(1..))) {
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
            let wait_limit = write_timeout.min(Duration::from_secs(1));
            if tokio::time::timeout(wait_limit, async { tokio::join!(&mut writer, drain) }).await.is_err() {
                writer.abort();
            }
            return;
        }
        let text = buf.strip_suffix(b"\n").map_or(&buf[..], |l| l.strip_suffix(b"\r").unwrap_or(l));
        let line_str = std::str::from_utf8(text).ok();
        let mut close_after_reply = false;
        if let Some(s) = line_str
            && let Some(tok) = s.trim().strip_prefix("AUTH ")
        {
            match &policy.admin_token {
                Some(expected) if constant_time_eq(tok.trim().as_bytes(), expected.as_bytes()) => {
                    authed = true;
                    failed_auths = 0;
                    let _ = reply.send(Reply::Text("OK".to_owned()));
                }
                Some(_) => {
                    authed = false;
                    failed_auths = failed_auths.saturating_add(1);
                    tokio::time::sleep(AUTH_FAILURE_DELAY).await;
                    let _ = reply.send(Reply::Text("ERR unauthorized".to_owned()));
                    if failed_auths >= MAX_CONSECUTIVE_AUTH_FAILURES {
                        close_after_reply = true;
                    }
                }
                None => {
                    let _ = reply.send(Reply::Text("ERR AUTH not configured".to_owned()));
                }
            }
        } else {
            match line_str.and_then(parse_cmd) {
                Some(cmd) if cmd.is_admin() && (!policy.allow_admin || !authed) => {
                    let msg = if !policy.allow_admin {
                        "ERR admin commands disabled on client listener"
                    } else {
                        "ERR unauthorized (AUTH required)"
                    };
                    let _ = reply.send(Reply::Text(msg.to_owned()));
                }
                Some(cmd) => {
                    if events.send(E::from((cmd, reply))).await.is_err() {
                        break;
                    }
                }
                None => {
                    let _ = reply.send(Reply::Text(
                        "ERR expected AUTH | PUT <k> <v> | GET <k> | STALE <k> | STATS | RECONFIGURE <ids> [LEADERS <ids>] | LEADERS <ids> | SPLIT | MERGE | @<gid> <cmd>"
                            .to_owned(),
                    ));
                }
            }
        }
        if tx.send(rx).await.is_err() || close_after_reply {
            break;
        }
    }
    drop(tx);
    if tokio::time::timeout(write_timeout, &mut writer).await.is_err() {
        writer.abort();
    }
}

#[cfg(test)]
mod tests;
