//! Merge freeze, unfreeze, and chunked `AbsorbChunk` lifecycle handlers for [`ShardWorker`].

use std::collections::VecDeque;

use bytes::Bytes;
use quepaxa::{DropReason, ProposalId, Timestamp};
use quepaxa_multi::{GroupId, MultiError, ShardId, shard_for_group};
use tokio::sync::oneshot;

use super::ShardEv;
use super::worker::ShardWorker;
use crate::multi_apply::KeyRange;
use crate::ops::Request;

pub(super) struct PendingAbsorbStream {
    pub(super) ack_shard: ShardId,
    pub(super) source: GroupId,
    pub(super) source_start: Vec<u8>,
    pub(super) source_end: Option<Vec<u8>>,
    pub(super) next_part: u32,
    pub(super) remaining: VecDeque<Vec<(Vec<u8>, Vec<u8>)>>,
}

fn chunk_absorb_entries(
    source_start: &[u8],
    source_end: Option<&[u8]>,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    max_batch_bytes: u32,
) -> VecDeque<Vec<(Vec<u8>, Vec<u8>)>> {
    let budget = (max_batch_bytes as usize / 2).max(256);
    let header_bytes = 23 + source_start.len() + source_end.map_or(0, |e| 4 + e.len());
    let mut chunks = VecDeque::new();
    let mut cur = Vec::new();
    let mut cur_bytes = header_bytes;
    for (k, v) in entries {
        let entry_bytes = 8 + k.len() + v.len();
        if !cur.is_empty() && cur_bytes.saturating_add(entry_bytes) > budget {
            chunks.push_back(std::mem::take(&mut cur));
            cur_bytes = header_bytes;
        }
        cur_bytes = cur_bytes.saturating_add(entry_bytes);
        cur.push((k, v));
    }
    if cur.is_empty() && chunks.is_empty() {
        chunks.push_back(Vec::new());
    } else if !cur.is_empty() {
        chunks.push_back(cur);
    }
    chunks
}

impl ShardWorker {
    pub(super) fn set_group_frozen(&self, group: GroupId, frozen: bool) {
        if let Some(map) = &self.frozen_groups {
            let mut g = map.lock().expect("frozen groups lock poisoned");
            if frozen {
                g.insert(group);
            } else {
                g.remove(&group);
            }
        }
    }

    fn is_group_frozen(&self, group: GroupId) -> bool {
        if let Some(map) = &self.frozen_groups {
            map.lock().expect("frozen groups lock poisoned").contains(&group)
        } else {
            self.applier.frozen_merge_target(group).is_some()
        }
    }

    fn lookup_group_range(&self, group: GroupId) -> Option<KeyRange> {
        if let Some(map) = &self.group_ranges {
            map.lock().expect("group ranges lock poisoned").get(&group).cloned()
        } else {
            self.applier.group_range(group)
        }
    }

    pub(super) fn handle_merge_group(
        &mut self,
        now: Timestamp,
        source: GroupId,
        target: GroupId,
        reply: oneshot::Sender<Result<(), MultiError>>,
    ) {
        if source == target {
            let _ = reply.send(Err(MultiError::SelfMerge));
            return;
        }
        if self.pending_merge_freezes.contains_key(&source)
            || self.pending_merges.contains_key(&source)
            || self.pending_merge_unfreezes.contains_key(&source)
        {
            let _ = reply.send(Err(MultiError::LifecycleConflict(source)));
            return;
        }
        if !self.shard.contains_group(source) {
            let _ = reply.send(Err(MultiError::UnknownGroup(source)));
            return;
        }
        let Some(target_range) = self.lookup_group_range(target) else {
            let _ = reply.send(Err(MultiError::UnknownGroup(target)));
            return;
        };
        if self.is_group_frozen(target) {
            let _ = reply.send(Err(MultiError::GroupMerging(target)));
            return;
        }
        let source_range = self.applier.group_range(source).unwrap_or_default();
        if !source_range.is_adjacent_to(&target_range) {
            let _ = reply.send(Err(MultiError::Replica(quepaxa::Error::OutOfRange(
                "merge source and target ranges are not adjacent",
            ))));
            return;
        }
        if let Some(frozen_target) = self.applier.frozen_merge_target(source) {
            self.start_merge_drain_after_freeze(now, source, frozen_target, target, reply);
            return;
        }
        let payload = Bytes::from(
            Request::MergeFreeze {
                target: target.0,
                source_start: source_range.start,
                source_end: source_range.end,
            }
            .encode(),
        );
        match self.shard.propose(now, source, payload) {
            Ok(id) => drop(self.pending_merge_freezes.insert(source, (id, target, reply))),
            Err(e) => drop(reply.send(Err(e))),
        }
    }

    pub(super) fn start_merge_drain_after_freeze(
        &mut self,
        now: Timestamp,
        source: GroupId,
        frozen_target: GroupId,
        requested_target: GroupId,
        reply: oneshot::Sender<Result<(), MultiError>>,
    ) {
        if frozen_target != requested_target {
            let _ = reply.send(Err(MultiError::LifecycleConflict(source)));
            return;
        }
        match self.shard.begin_merge_drain(now, source, requested_target) {
            Ok(()) => drop(self.pending_merges.insert(source, reply)),
            Err(e) => {
                self.pending_merges.insert(source, reply);
                self.abort_merge(now, source, e);
            }
        }
    }

    pub(super) fn handle_merge_freeze_committed(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        if self.pending_merge_freezes.get(&group).is_some_and(|(fid, _, _)| *fid == id) {
            let (_, target, reply) = self.pending_merge_freezes.remove(&group).expect("checked present");
            match self.applier.frozen_merge_target(group) {
                Some(frozen) => self.start_merge_drain_after_freeze(now, group, frozen, target, reply),
                None => drop(reply.send(Err(MultiError::InvalidLifecycleState(group)))),
            }
        }
    }

    pub(super) fn handle_merge_freeze_dropped(&mut self, group: GroupId, id: ProposalId, reason: DropReason) {
        if self
            .pending_merge_freezes
            .get(&group)
            .is_some_and(|(fid, _, _)| *fid == id || reason == DropReason::Fenced)
        {
            let (_, _, reply) = self.pending_merge_freezes.remove(&group).expect("checked present");
            let err = if reason == DropReason::Fenced {
                MultiError::Fenced
            } else {
                MultiError::InvalidLifecycleState(group)
            };
            let _ = reply.send(Err(err));
        }
    }

    pub(super) fn handle_merge_unfreeze_committed(&mut self, group: GroupId, id: ProposalId) {
        if self.pending_merge_unfreezes.get(&group).is_some_and(|(uid, _, _)| *uid == id) {
            let (_, err, reply) = self.pending_merge_unfreezes.remove(&group).expect("checked present");
            if let Some(tx) = reply {
                let _ = tx.send(Err(err));
            }
        }
    }

    pub(super) fn handle_merge_unfreeze_dropped(
        &mut self,
        group: GroupId,
        id: ProposalId,
        reason: DropReason,
    ) {
        if self
            .pending_merge_unfreezes
            .get(&group)
            .is_some_and(|(uid, _, _)| *uid == id || reason == DropReason::Fenced)
        {
            let (_, err, reply) = self.pending_merge_unfreezes.remove(&group).expect("checked present");
            if let Some(tx) = reply {
                let _ = tx.send(Err(err));
            }
        }
    }

    pub(super) fn handle_retire_absorbed_source(&mut self, now: Timestamp, source: GroupId) {
        let freeze_reply = self.pending_merge_freezes.remove(&source).map(|(_, _, r)| r);
        let merge_reply = self.pending_merges.remove(&source);
        let had_group = self.shard.contains_group(source) || self.applier.contains_group(source);
        let res = if !had_group {
            Ok(())
        } else {
            let mut r = if merge_reply.is_some() {
                match self.shard.complete_merge_remove(source) {
                    Err(MultiError::InvalidLifecycleState(_)) => self.shard.remove_group(source),
                    other => other,
                }
            } else {
                self.shard.remove_group(source)
            };
            if !self.retire_local_group(now, source) && r.is_ok() {
                r = Err(MultiError::Fenced);
            }
            r
        };
        if let Some(tx) = merge_reply {
            let _ = tx.send(res);
        }
        if let Some(tx) = freeze_reply {
            let _ = tx.send(res);
        }
    }

    pub(super) fn notify_merge_abort(
        &mut self,
        now: Timestamp,
        ack_shard: ShardId,
        source: GroupId,
        err: MultiError,
    ) {
        if ack_shard == self.shard_id {
            self.abort_merge(now, source, err);
        } else {
            self.send_ctrl_or_tx(ack_shard.0 as usize, ShardEv::AbortMerge { source, err });
        }
    }

    pub(super) fn handle_merge_drain_ready(&mut self, now: Timestamp, source: GroupId, target: GroupId) {
        let entries = self.applier.export_kv_pairs(source);
        let source_range = self.applier.group_range(source).unwrap_or_default();
        let target_shard = shard_for_group(target, self.num_shards);
        if target_shard == self.shard_id.0 as usize {
            self.handle_propose_absorb(
                now,
                target,
                source,
                source_range.start,
                source_range.end,
                entries,
                self.shard_id,
            );
        } else {
            self.send_ctrl_or_tx(
                target_shard,
                ShardEv::ProposeAbsorb {
                    target,
                    source,
                    source_start: source_range.start,
                    source_end: source_range.end,
                    entries,
                    ack_shard: self.shard_id,
                },
            );
        }
    }

    #[expect(clippy::too_many_arguments, reason = "absorbs source range bounds alongside entries")]
    pub(super) fn handle_propose_absorb(
        &mut self,
        now: Timestamp,
        target: GroupId,
        source: GroupId,
        source_start: Vec<u8>,
        source_end: Option<Vec<u8>>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        ack_shard: ShardId,
    ) {
        if self.pending_absorbs.keys().any(|&(g, _)| g == target) {
            self.notify_merge_abort(now, ack_shard, source, MultiError::LifecycleConflict(target));
            return;
        }
        let mut chunks = chunk_absorb_entries(
            &source_start,
            source_end.as_deref(),
            entries,
            self.base_cfg.max_batch_bytes,
        );
        let first = chunks.pop_front().unwrap_or_default();
        let is_last = chunks.is_empty();
        let payload = Bytes::from(
            Request::AbsorbChunk {
                source: source.0,
                part: 0,
                is_last,
                source_start: source_start.clone(),
                source_end: source_end.clone(),
                entries: first,
            }
            .encode(),
        );
        match self.shard.propose(now, target, payload) {
            Ok(id) => drop(self.pending_absorbs.insert(
                (target, id),
                PendingAbsorbStream {
                    ack_shard,
                    source,
                    source_start,
                    source_end,
                    next_part: 0,
                    remaining: chunks,
                },
            )),
            Err(err) => self.notify_merge_abort(now, ack_shard, source, err),
        }
    }

    pub(super) fn handle_absorb_committed(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        let Some(mut stream) = self.pending_absorbs.remove(&(group, id)) else {
            return;
        };
        if self.applier.frozen_merge_target(group).is_some()
            && !self.applier.has_absorbed_source(group, stream.source)
        {
            self.notify_merge_abort(now, stream.ack_shard, stream.source, MultiError::GroupMerging(group));
            return;
        }
        if let Some(next_entries) = stream.remaining.pop_front() {
            stream.next_part += 1;
            let is_last = stream.remaining.is_empty();
            let payload = Bytes::from(
                Request::AbsorbChunk {
                    source: stream.source.0,
                    part: stream.next_part,
                    is_last,
                    source_start: stream.source_start.clone(),
                    source_end: stream.source_end.clone(),
                    entries: next_entries,
                }
                .encode(),
            );
            match self.shard.propose(now, group, payload) {
                Ok(next_id) => drop(self.pending_absorbs.insert((group, next_id), stream)),
                Err(err) => self.notify_merge_abort(now, stream.ack_shard, stream.source, err),
            }
            return;
        }
        if !self.applier.has_absorbed_source(group, stream.source) {
            self.notify_merge_abort(
                now,
                stream.ack_shard,
                stream.source,
                MultiError::InvalidLifecycleState(group),
            );
        } else if stream.ack_shard == self.shard_id {
            if self.pending_merges.contains_key(&stream.source) {
                self.complete_merge_remove(now, stream.source);
            }
        } else {
            self.send_ctrl_or_tx(
                stream.ack_shard.0 as usize,
                ShardEv::CompleteMergeRemove { source: stream.source },
            );
        }
    }

    pub(super) fn handle_absorb_dropped(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        if let Some(stream) = self.pending_absorbs.remove(&(group, id)) {
            self.notify_merge_abort(now, stream.ack_shard, stream.source, MultiError::Fenced);
        }
    }

    pub(super) fn complete_merge_remove(&mut self, now: Timestamp, source: GroupId) {
        let reply = self.pending_merges.remove(&source);
        let mut res = self.shard.complete_merge_remove(source);
        if res.is_ok() && !self.retire_local_group(now, source) {
            res = Err(MultiError::Fenced);
        }
        if let Some(reply) = reply {
            let _ = reply.send(res);
        }
    }

    pub(super) fn abort_merge(&mut self, now: Timestamp, source: GroupId, err: MultiError) {
        let _ = self.shard.cancel_merge(source);
        let reply = self.pending_merges.remove(&source);
        if let Some(target) = self.applier.frozen_merge_target(source) {
            let payload = Bytes::from(Request::MergeUnfreeze { target: target.0 }.encode());
            match self.shard.propose(now, source, payload) {
                Ok(id) => drop(self.pending_merge_unfreezes.insert(source, (id, err, reply))),
                Err(_) => {
                    if let Some(tx) = reply {
                        let _ = tx.send(Err(err));
                    }
                }
            }
        } else if let Some(tx) = reply {
            let _ = tx.send(Err(err));
        }
    }
}
