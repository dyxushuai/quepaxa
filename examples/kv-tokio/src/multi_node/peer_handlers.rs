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
use crate::peer_io::{MAX_FRAME, PeerFrame, SNAPSHOT_CHUNK_BYTES};
use crate::sync::Arc;

const MAX_SNAPSHOT_REASSEMBLY_BYTES: usize = 512 << 20;

pub(super) struct IncomingSnapshot {
    total_len: usize,
    buf: Vec<u8>,
}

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
                if !self.snap_fetches.get(&group).is_some_and(|&(peer, _)| peer == from) {
                    return;
                }
                if self.own_snapshots.get(&group).is_some_and(|&(t, _)| t >= through) {
                    return;
                }
                let Ok(total) = usize::try_from(total_len) else { return };
                if total == 0 || total > MAX_SNAPSHOT_REASSEMBLY_BYTES || offset > total_len {
                    self.incoming_snap_chunks.remove(&(group, through));
                    return;
                }
                if offset == 0 {
                    self.incoming_snap_chunks.retain(|&(g, _), _| g != group);
                    self.incoming_snap_chunks.insert(
                        (group, through),
                        IncomingSnapshot { total_len: total, buf: Vec::with_capacity(total.min(4 << 20)) },
                    );
                }
                let Some(inc) = self.incoming_snap_chunks.get_mut(&(group, through)) else { return };
                if inc.total_len != total || inc.buf.len() as u64 != offset {
                    self.incoming_snap_chunks.remove(&(group, through));
                    return;
                }
                if inc.buf.len().saturating_add(data.len()) > total {
                    self.incoming_snap_chunks.remove(&(group, through));
                    return;
                }
                inc.buf.extend_from_slice(&data);
                if inc.buf.len() == inc.total_len {
                    let full = self.incoming_snap_chunks.remove(&(group, through)).expect("checked present");
                    self.accept_peer_snapshot_bytes(Some(group), from, Bytes::from(full.buf));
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
        let guard: Arc<dyn Send + Sync> =
            Arc::new(PermitReleaseGuard::new(permit.id, self.snap_coord.clone(), self.shard_txs.clone()));
        if let Some(&(through, ref data)) = self.own_snapshots.get(&permit.group) {
            let cid = self
                .shard
                .group_wire_cluster_id(permit.group)
                .unwrap_or_else(|| permit.group.to_cluster_id());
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
