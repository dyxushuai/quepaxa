//! Peer snapshot chunking/reassembly and client command dispatch for [`ShardWorker`].

use bytes::Bytes;
use quepaxa::{NodeId, Slot, Timestamp};
use quepaxa_multi::{GroupId, MultiError, SnapshotPermit, SnapshotRequest};
use tokio::sync::oneshot;

use super::io_offload::IoJob;
use super::snapshot_coord::PermitReleaseGuard;
use super::worker::ShardWorker;
use crate::client::{Cmd, Failure, Reply};
use crate::multi_apply::decode_group_snapshot;
#[cfg(not(test))]
use crate::ops::Request;
use crate::peer_io::{MAX_FRAME, PeerFrame, SNAPSHOT_CHUNK_BYTES, SnapshotReassembler};
use crate::sync::Arc;

impl ShardWorker {
    pub(super) fn on_peer(&mut self, now: Timestamp, from: u32, frame: PeerFrame) {
        match frame {
            PeerFrame::Msg(f) => drop(self.shard.handle_message(now, f.into_bytes())),
            PeerFrame::GroupSnapshotRequest { cluster_id, .. } => {
                let Some(group) = self.group_from_cluster_id(cluster_id) else { return };
                let Some((through, data)) = self.own_snapshots.get(&group) else { return };
                let req = SnapshotRequest {
                    group,
                    peer: NodeId(from),
                    through: Slot(*through),
                    estimated_bytes: data.len() as u64,
                };
                if let Some(permit) = self.snap_coord.request(req) {
                    self.serve_snapshot_with_permit(permit);
                }
            }
            PeerFrame::GroupSnapshot { cluster_id, data } => {
                let group = self.group_from_cluster_id(cluster_id);
                self.accept_peer_snapshot_bytes(group, from, data);
            }
            PeerFrame::GroupSnapshotChunk { cluster_id, through, offset, total_len, data } => {
                let Some(group) = self.group_from_cluster_id(cluster_id) else { return };
                if !self.snap_fetches.get(&group).is_some_and(|&(peer, _)| peer == from)
                    || self.own_snapshots.get(&group).is_some_and(|&(t, _)| t >= through)
                {
                    return;
                }
                let mut slot = self.incoming_snap_chunks.remove(&group);
                let completed =
                    SnapshotReassembler::accept_chunk(&mut slot, through, offset, total_len, &data);
                if let Some(inc) = slot {
                    self.incoming_snap_chunks.insert(group, inc);
                }
                if let Some(full) = completed {
                    self.accept_peer_snapshot_bytes(Some(group), from, full);
                }
            }
            PeerFrame::SnapshotRequest | PeerFrame::Snapshot(_) => {}
        }
    }

    fn accept_peer_snapshot_bytes(&mut self, group: Option<GroupId>, from: u32, data: Bytes) {
        let Some(group) = group else { return };
        if !self.snap_fetches.get(&group).is_some_and(|&(peer, _)| peer == from) {
            return;
        }
        if self.snap_save_in_flight.contains(&group) {
            return;
        }
        let Some((snap, meta)) = decode_group_snapshot(&data) else { return };
        if self.own_snapshots.get(&group).is_some_and(|&(t, _)| t >= snap.through) {
            return;
        }
        if !matches!(self.shard.can_install_snapshot(group, Slot(snap.through), &snap.core), Ok(true)) {
            return;
        }
        self.snap_save_in_flight.insert(group);
        self.io_offload.submit(IoJob::SavePeerSnapshot {
            shard_id: self.shard_id.0 as usize,
            group,
            through: Slot(snap.through),
            core: snap.core,
            kv: snap.kv,
            meta,
            bytes: data,
        });
    }

    pub(super) fn serve_snapshot_with_permit(&mut self, permit: SnapshotPermit) {
        let Some(&(through, ref data)) = self.own_snapshots.get(&permit.group) else {
            self.snap_coord.release_and_notify(permit.id, &self.shard_txs);
            return;
        };
        if !self.snap_coord.revalidate_or_requeue(
            permit.id,
            Slot(through),
            data.len() as u64,
            &self.shard_txs,
        ) {
            return;
        }
        let guard: Arc<dyn Send + Sync> =
            Arc::new(PermitReleaseGuard::new(permit.id, self.snap_coord.clone(), self.shard_txs.clone()));
        let cid =
            self.shard.group_wire_cluster_id(permit.group).unwrap_or_else(|| permit.group.to_cluster_id());
        if data.len() + 17 <= MAX_FRAME && data.len() <= SNAPSHOT_CHUNK_BYTES {
            self.peers.send_bulk_tracked(
                permit.peer.0,
                PeerFrame::GroupSnapshot { cluster_id: cid, data: data.clone() },
                Some(guard),
            );
        } else {
            self.peers.send_bulk_chunks_tracked(
                permit.peer.0,
                cid,
                through,
                data.clone(),
                SNAPSHOT_CHUNK_BYTES,
                Some(guard),
            );
        }
    }

    fn group_from_cluster_id(&self, cluster_id: [u8; 16]) -> Option<GroupId> {
        match self.shard.route_cluster(cluster_id) {
            quepaxa_multi::RouteTarget::Known(g) => Some(g),
            _ => {
                let mut id = [0u8; 8];
                id.copy_from_slice(&cluster_id[..8]);
                let candidate = GroupId(u64::from_le_bytes(id));
                self.applier.contains_group(candidate).then_some(candidate)
            }
        }
    }

    #[cfg(not(test))]
    pub(super) fn dispatch_event_batch(&mut self, batch: &mut Vec<super::ShardEv>) {
        let now = self.now();
        let mut pending_writes = Vec::new();
        for ev in batch.drain(..) {
            match ev {
                super::ShardEv::Client { group, cmd: Cmd::Write(req), reply } => {
                    pending_writes.push((group, req, reply));
                }
                super::ShardEv::WalReady => {}
                other => {
                    if !pending_writes.is_empty() {
                        self.flush_client_writes(now, &mut pending_writes);
                    }
                    self.on_event(other);
                }
            }
        }
        if !pending_writes.is_empty() {
            self.flush_client_writes(now, &mut pending_writes);
        }
    }

    #[cfg(not(test))]
    fn flush_client_writes(
        &mut self,
        now: Timestamp,
        pending: &mut Vec<(GroupId, Request, oneshot::Sender<Reply>)>,
    ) {
        let mut valid_meta = Vec::with_capacity(pending.len());
        let mut propose_items = Vec::with_capacity(pending.len());
        for (group, req, reply) in pending.drain(..) {
            if self.applier.validate_write_range(group, &req) == Some(false) {
                let _ = reply.send(Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange(
                    "key outside group range",
                ))));
                continue;
            }
            let payload = req.encode();
            propose_items.push((group, Bytes::copy_from_slice(&payload)));
            valid_meta.push((group, payload, reply));
        }
        if propose_items.is_empty() {
            return;
        }
        let results = self.shard.propose_batch(now, propose_items);
        for ((group, payload, reply), res) in valid_meta.into_iter().zip(results) {
            match res {
                Ok(id) => self.applier.on_proposed(group, id, payload, reply),
                Err(e) => drop(reply.send(map_multi_err(e))),
            }
        }
    }

    pub(super) fn on_client(
        &mut self,
        now: Timestamp,
        group: GroupId,
        cmd: Cmd,
        reply: oneshot::Sender<Reply>,
    ) {
        match cmd {
            Cmd::Write(req) => {
                if self.applier.validate_write_range(group, &req) == Some(false) {
                    let _ = reply.send(Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange(
                        "key outside group range",
                    ))));
                    return;
                }
                let payload = req.encode();
                match self.shard.propose(now, group, Bytes::from(payload.clone())) {
                    Ok(id) => self.applier.on_proposed(group, id, payload, reply),
                    Err(e) => drop(reply.send(map_multi_err(e))),
                }
            }
            Cmd::Read { range, linearizable: false } => {
                let resp = self
                    .applier
                    .read(group, &range)
                    .unwrap_or(Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange("unknown group"))));
                let _ = reply.send(resp);
            }
            Cmd::Read { range, linearizable: true } => {
                if self.applier.validate_read_range(group, &range) == Some(false) {
                    let _ = reply.send(Reply::Failed(Failure::Refused(quepaxa::Error::OutOfRange(
                        "key outside group range",
                    ))));
                    return;
                }
                match self.shard.read_barrier(now, group) {
                    Ok(id) => drop(self.pending_reads.insert((group, id), (range, reply))),
                    Err(e) => drop(reply.send(map_multi_err(e))),
                }
            }
            Cmd::Stats => {
                let m = self.shard.metrics();
                let (groups, keys) = self.applier.counts();
                let _ = reply.send(Reply::Text(format!(
                    "SHARD {} GROUPS {} KEYS {} PERSISTS {} ACTIVE {} IDLE {}",
                    self.shard_id.0,
                    groups,
                    keys,
                    m.persist_batches,
                    m.active_groups,
                    self.shard.is_idle()
                )));
            }
            Cmd::Reconfigure(members, leaders) => {
                let me = self.base_cfg.id;
                if let Some(m) =
                    members.iter().chain(&leaders).find(|m| **m != me && !self.peers.contains(m.0))
                {
                    let _ =
                        reply.send(Reply::Text(format!("ERR unknown replica {} (add it to --peers)", m.0)));
                    return;
                }
                match self.shard.propose_reconfiguration(now, group, members, leaders) {
                    Ok(id) => self.applier.on_proposed(group, id, Vec::new(), reply),
                    Err(e) => drop(reply.send(map_multi_err(e))),
                }
            }
            Cmd::LeaderOrder(order) => match self.shard.propose_leader_order(now, group, order) {
                Ok(id) => self.applier.on_proposed(group, id, Vec::new(), reply),
                Err(e) => drop(reply.send(map_multi_err(e))),
            },
            Cmd::Scoped { group: gid, inner } => self.on_client(now, GroupId(gid), *inner, reply),
            Cmd::Split { .. } | Cmd::Merge { .. } => {
                let _ = reply.send(Reply::Text("ERR split/merge handled by coordinator".to_owned()));
            }
        }
    }
}

fn map_multi_err(err: MultiError) -> Reply {
    let qerr = match err {
        MultiError::Replica(e) => e,
        MultiError::GroupBusy(_) | MultiError::ShardBusy => quepaxa::Error::Busy,
        MultiError::Fenced => quepaxa::Error::Fenced,
        _ => quepaxa::Error::OutOfRange("multi-group error"),
    };
    Reply::Failed(Failure::Refused(qerr))
}
