//! etcd v3 KV gRPC front end (`EtcdKvService`) backed by [`NodeContext`].

use std::sync::atomic::Ordering;

use tonic::{Request, Response, Status};

use super::{NodeContext, PutOutcome};
use crate::etcd_proto::{key_value, key_values, op_response, parse_delete, parse_range, parse_txn};
use crate::state_machine::KvEntry;
use crate::types::pb::etcdserverpb::kv_server::Kv;
use crate::types::pb::etcdserverpb::{
    CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest, PutResponse,
    RangeRequest, RangeResponse, ResponseHeader, TxnRequest, TxnResponse,
};
use crate::types::{KvRequest, KvResponseKind, NodeId};

pub struct EtcdKvService {
    ctx: NodeContext,
}

impl EtcdKvService {
    pub fn new(ctx: NodeContext) -> Self {
        Self { ctx }
    }

    fn header(&self, revision: u64) -> Option<ResponseHeader> {
        let term = self.ctx.term.load(Ordering::Relaxed);
        Some(ResponseHeader {
            cluster_id: 1,
            member_id: self.ctx.id,
            revision: revision as i64,
            raft_term: term,
        })
    }
}

#[tonic::async_trait]
impl Kv for EtcdKvService {
    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let req = request.into_inner();
        if req.key.is_empty() {
            return Err(Status::invalid_argument("key is not provided"));
        }
        if req.lease != 0 || req.ignore_value || req.ignore_lease {
            return Err(Status::unimplemented("leases and ignore flags are not supported"));
        }
        if req.prev_kv {
            let resp =
                self.ctx.execute_kv(KvRequest::Put { key: req.key, value: req.value, prev_kv: true }).await?;
            let KvResponseKind::Put { prev } = resp.kind else {
                return Err(Status::internal("unexpected response kind"));
            };
            return Ok(Response::new(PutResponse {
                header: self.header(resp.revision),
                prev_kv: prev.map(|(k, e)| key_value(k, e)),
            }));
        }
        let mut target = self.ctx.current_leader();
        // Follow at most one clean ForwardToLeader redirect (never retry a lost proposal).
        for attempt in 0..2 {
            let Some(leader_id) = target else {
                return Err(Status::unavailable("no leader"));
            };
            if leader_id == self.ctx.id {
                match self.ctx.local_put(req.key.clone(), req.value.clone()).await {
                    Ok(revision) => {
                        return Ok(Response::new(PutResponse {
                            header: self.header(revision),
                            prev_kv: None,
                        }));
                    }
                    Err(PutOutcome::Redirect(next)) if next != Some(self.ctx.id) => {
                        target = next;
                        continue;
                    }
                    Err(PutOutcome::Redirect(_)) => return Err(Status::unavailable("no leader")),
                    Err(PutOutcome::Failed(s)) => return Err(s),
                }
            } else {
                let resp =
                    self.ctx.forward_put(leader_id, req.key.clone(), req.value.clone(), attempt > 0).await?;
                if resp.redirected && resp.leader_id != leader_id {
                    target = Some(resp.leader_id);
                    continue;
                }
                if resp.redirected {
                    return Err(Status::unavailable("no leader"));
                }
                return Ok(Response::new(PutResponse { header: self.header(resp.revision), prev_kv: None }));
            }
        }
        Err(Status::unavailable("too many leader redirects"))
    }

    async fn range(&self, request: Request<RangeRequest>) -> Result<Response<RangeResponse>, Status> {
        let req = request.into_inner();
        let query = parse_range(&req)?;
        if req.serializable {
            let (revision, list, more, count) = self.ctx.sm.range(&query);
            return Ok(Response::new(RangeResponse {
                header: self.header(revision),
                kvs: key_values(list),
                more,
                count: count as i64,
            }));
        }
        if !query.range_end.is_empty() || query.count_only || query.keys_only || query.limit != 0 {
            let leader_id = self.ctx.current_leader().ok_or_else(|| Status::unavailable("no leader"))?;
            if leader_id == self.ctx.id {
                let (revision, list, more, count) =
                    self.ctx.local_linearizable_range(&query).await.map_err(|o| match o {
                        PutOutcome::Redirect(_) => Status::unavailable("leader changed"),
                        PutOutcome::Failed(s) => s,
                    })?;
                return Ok(Response::new(RangeResponse {
                    header: self.header(revision),
                    kvs: key_values(list),
                    more,
                    count: count as i64,
                }));
            }
            let resp = self
                .ctx
                .execute_kv(KvRequest::Txn {
                    compares: Vec::new(),
                    success: vec![crate::types::TxnOp::Range(query)],
                    failure: Vec::new(),
                })
                .await?;
            let KvResponseKind::Txn { mut responses, .. } = resp.kind else {
                return Err(Status::internal("unexpected response kind"));
            };
            let Some(crate::types::KvOpResult::Range { kvs, more, count }) = responses.pop() else {
                return Err(Status::internal("missing range result"));
            };
            return Ok(Response::new(RangeResponse {
                header: self.header(resp.revision),
                kvs: key_values(kvs),
                more,
                count: count as i64,
            }));
        }
        let mut target = self.ctx.current_leader();
        let mut result = None;
        for attempt in 0..2 {
            let Some(leader_id) = target else {
                return Err(Status::unavailable("no leader"));
            };
            if leader_id == self.ctx.id {
                match self.ctx.local_linearizable_get(&req.key).await {
                    Ok(r) => {
                        result = Some(r);
                        break;
                    }
                    Err(PutOutcome::Redirect(next)) if next != Some(self.ctx.id) => {
                        target = next;
                        continue;
                    }
                    Err(PutOutcome::Redirect(_)) => return Err(Status::unavailable("no leader")),
                    Err(PutOutcome::Failed(s)) => return Err(s),
                }
            } else {
                let resp = self.ctx.forward_range(leader_id, req.key.clone(), attempt > 0).await?;
                if resp.redirected && resp.leader_id != leader_id {
                    target = Some(resp.leader_id);
                    continue;
                }
                if resp.redirected {
                    return Err(Status::unavailable("no leader"));
                }
                let entry = resp.found.then_some(KvEntry {
                    value: resp.value,
                    create_revision: resp.create_revision,
                    mod_revision: resp.mod_revision,
                    version: resp.version,
                });
                result = Some((resp.revision, entry));
                break;
            }
        }
        let (revision, val) = result.ok_or_else(|| Status::unavailable("too many leader redirects"))?;
        let kvs = val.map(|entry| vec![key_value(req.key, entry)]).unwrap_or_default();
        let count = kvs.len() as i64;
        Ok(Response::new(RangeResponse { header: self.header(revision), kvs, more: false, count }))
    }

    async fn delete_range(
        &self,
        request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        let req = parse_delete(&request.into_inner())?;
        let resp = self.ctx.execute_kv(req).await?;
        let KvResponseKind::Delete { deleted, prev } = resp.kind else {
            return Err(Status::internal("unexpected response kind"));
        };
        Ok(Response::new(DeleteRangeResponse {
            header: self.header(resp.revision),
            deleted: deleted as i64,
            prev_kvs: key_values(prev),
        }))
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let req = parse_txn(&request.into_inner())?;
        let resp = self.ctx.execute_kv(req).await?;
        let KvResponseKind::Txn { succeeded, responses } = resp.kind else {
            return Err(Status::internal("unexpected response kind"));
        };
        let header = self.header(resp.revision);
        let responses = responses.into_iter().map(|r| op_response(r, header)).collect();
        Ok(Response::new(TxnResponse { header, succeeded, responses }))
    }

    async fn compact(
        &self,
        _request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        Err(Status::unimplemented("compact is not supported"))
    }
}

/// Resolves once watched leadership moves away from `expected` (allowing stale initial
/// watcher state after following an explicit redirect until a newer leader or loss arrives).
pub(super) async fn wait_leader_lost(
    rx: &mut tokio::sync::watch::Receiver<Option<NodeId>>,
    expected: NodeId,
    allow_stale: bool,
) {
    let initial = *rx.borrow_and_update();
    let mut seen_expected = initial == Some(expected);
    if !seen_expected && !allow_stale {
        return;
    }
    while rx.changed().await.is_ok() {
        let cur = *rx.borrow_and_update();
        if cur == Some(expected) {
            seen_expected = true;
        } else if seen_expected || (cur.is_some() && cur != initial) {
            return;
        }
    }
    std::future::pending::<()>().await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::watch;

    use super::wait_leader_lost;

    #[tokio::test]
    async fn wait_leader_lost_returns_immediately_when_already_changed() {
        let (_tx, mut rx) = watch::channel(None);
        tokio::time::timeout(Duration::from_millis(50), wait_leader_lost(&mut rx, 1, false))
            .await
            .expect("must not block when current_leader is already != expected");
    }

    #[tokio::test]
    async fn wait_leader_lost_wakes_on_leader_transition() {
        let (tx, mut rx) = watch::channel(Some(1));
        let waiter = tokio::spawn(async move {
            wait_leader_lost(&mut rx, 1, false).await;
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "must wait while leader still matches");
        let _ = tx.send(Some(2));
        tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .expect("must wake on leader change")
            .expect("waiter task ok");
    }

    #[tokio::test]
    async fn wait_leader_lost_allows_stale_initial_watcher_on_redirect() {
        let (tx, mut rx) = watch::channel(Some(1));
        let waiter = tokio::spawn(async move {
            wait_leader_lost(&mut rx, 2, true).await;
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "redirect forward must not abort on stale initial leader");
        let _ = tx.send(None);
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "redirect forward tolerates brief None before new leader");
        let _ = tx.send(Some(2));
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "stays live once redirected leader becomes observed");
        let _ = tx.send(Some(3));
        tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .expect("must abort when observed redirected leader is lost")
            .expect("waiter task ok");
    }
}
