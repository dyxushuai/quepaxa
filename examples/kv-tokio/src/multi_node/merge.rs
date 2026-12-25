//! Merge freeze, replicated target-side abort, unfreeze, and chunked `AbsorbChunk` lifecycle
//! handlers for [`ShardWorker`].

use std::collections::VecDeque;

use bytes::Bytes;
use quepaxa::{DropReason, ProposalId, Timestamp};
use quepaxa_multi::{GroupId, MultiError, ShardId, shard_for_group};
use tokio::sync::oneshot;

use super::ShardEv;
use super::io_offload::IoJob;
use super::worker::ShardWorker;
use crate::multi_apply::KeyRange;
use crate::ops::Request;

pub(super) struct PendingAbsorbStream {
    pub(super) ack_shard: ShardId,
    pub(super) source: GroupId,
    pub(super) attempt: u64,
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
    let header_bytes = 31 + source_start.len() + source_end.map_or(0, |e| 4 + e.len());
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
            self.pending_merge_freezes.contains_key(&group)
                || self.applier.frozen_merge_target(group).is_some()
        }
    }

    fn try_reserve_pending_freeze(&self, source: GroupId, target: GroupId) -> bool {
        if let Some(map) = &self.frozen_groups {
            let mut g = map.lock().expect("frozen groups lock poisoned");
            if g.contains(&target) {
                return false;
            }
            g.insert(source);
            true
        } else {
            !self.pending_merge_freezes.contains_key(&target)
                && self.applier.frozen_merge_target(target).is_none()
        }
    }

    pub(super) fn release_pending_freeze(&self, group: GroupId) {
        if self.applier.frozen_merge_info(group).is_none() {
            self.set_group_frozen(group, false);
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
            || self.pending_merge_aborts.contains_key(&source)
            || self.pending_merge_unfreezes.contains_key(&source)
            || self.pending_splits.contains_key(&source)
            || self.in_flight_child_splits.iter().any(|&(p, _)| p == source)
        {
            let _ = reply.send(Err(MultiError::LifecycleConflict(source)));
            return;
        }
        if !self.shard.contains_group(source) {
            let _ = reply.send(Err(MultiError::UnknownGroup(source)));
            return;
        }
        if let Some((frozen_target, attempt)) = self.applier.frozen_merge_info(source) {
            self.start_merge_drain_after_freeze(now, source, frozen_target, attempt, target, reply);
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
        if !self.try_reserve_pending_freeze(source, target) {
            let _ = reply.send(Err(MultiError::GroupMerging(target)));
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
            Err(e) => {
                self.release_pending_freeze(source);
                let _ = reply.send(Err(e));
            }
        }
    }

    fn abort_merge_with_reply(
        &mut self,
        now: Timestamp,
        source: GroupId,
        err: MultiError,
        reply: oneshot::Sender<Result<(), MultiError>>,
    ) {
        self.pending_merges.insert(source, reply);
        self.abort_merge(now, source, err);
    }

    pub(super) fn start_merge_drain_after_freeze(
        &mut self,
        now: Timestamp,
        source: GroupId,
        frozen_target: GroupId,
        _attempt: u64,
        requested_target: GroupId,
        reply: oneshot::Sender<Result<(), MultiError>>,
    ) {
        if frozen_target != requested_target {
            self.abort_merge_with_reply(now, source, MultiError::LifecycleConflict(source), reply);
            return;
        }
        let Some(target_range) = self.lookup_group_range(requested_target) else {
            self.abort_merge_with_reply(now, source, MultiError::UnknownGroup(requested_target), reply);
            return;
        };
        if self.is_group_frozen(requested_target) {
            self.abort_merge_with_reply(now, source, MultiError::GroupMerging(requested_target), reply);
            return;
        }
        let source_range = self.applier.group_range(source).unwrap_or_default();
        if !source_range.is_adjacent_to(&target_range) {
            let err = MultiError::Replica(quepaxa::Error::OutOfRange(
                "merge source and target ranges are not adjacent",
            ));
            self.abort_merge_with_reply(now, source, err, reply);
            return;
        }
        match self.shard.begin_merge_drain(now, source, requested_target) {
            Ok(()) => drop(self.pending_merges.insert(source, reply)),
            Err(e) => self.abort_merge_with_reply(now, source, e, reply),
        }
    }

    pub(super) fn handle_merge_freeze_committed(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        if self.pending_merge_freezes.get(&group).is_some_and(|(fid, _, _)| *fid == id) {
            let (_, target, reply) = self.pending_merge_freezes.remove(&group).expect("checked present");
            match self.applier.frozen_merge_info(group) {
                Some((frozen, attempt)) => {
                    self.start_merge_drain_after_freeze(now, group, frozen, attempt, target, reply);
                }
                None => {
                    self.release_pending_freeze(group);
                    let _ = reply.send(Err(MultiError::InvalidLifecycleState(group)));
                }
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
            self.release_pending_freeze(group);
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
        let abort_reply = self.pending_merge_aborts.remove(&source).and_then(|(_, r)| r);
        self.insert_known_group(source);
        let had_group = self.shard.contains_group(source) || self.applier.contains_group(source);
        let res = if !had_group {
            self.set_group_frozen(source, false);
            self.shard.tombstone_group(source);
            if self.wal.mark_group_removed(source).is_err() {
                self.shard.fence_all(now);
                Err(MultiError::Fenced)
            } else {
                self.io_offload.submit(IoJob::RemoveGroupFiles { group: source });
                Ok(())
            }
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
        for tx in [merge_reply, freeze_reply, abort_reply].into_iter().flatten() {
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
        let Some((frozen_target, attempt)) = self.applier.frozen_merge_info(source) else {
            self.abort_merge(now, source, MultiError::InvalidLifecycleState(source));
            return;
        };
        if frozen_target != target {
            self.abort_merge(now, source, MultiError::LifecycleConflict(source));
            return;
        }
        let entries = self.applier.export_kv_pairs(source);
        let source_range = self.applier.group_range(source).unwrap_or_default();
        let target_shard = shard_for_group(target, self.num_shards);
        if target_shard == self.shard_id.0 as usize {
            self.handle_propose_absorb(
                now,
                target,
                source,
                attempt,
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
                    attempt,
                    source_start: source_range.start,
                    source_end: source_range.end,
                    entries,
                    ack_shard: self.shard_id,
                },
            );
        }
    }

    fn propose_next_absorb_chunk(
        &mut self,
        now: Timestamp,
        target: GroupId,
        stream: PendingAbsorbStream,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    ) {
        let is_last = stream.remaining.is_empty();
        let payload = Bytes::from(
            Request::AbsorbChunk {
                source: stream.source.0,
                attempt: stream.attempt,
                part: stream.next_part,
                is_last,
                source_start: stream.source_start.clone(),
                source_end: stream.source_end.clone(),
                entries,
            }
            .encode(),
        );
        match self.shard.propose(now, target, payload) {
            Ok(id) => drop(self.pending_absorbs.insert((target, id), stream)),
            Err(err) => self.notify_merge_abort(now, stream.ack_shard, stream.source, err),
        }
    }

    #[expect(clippy::too_many_arguments, reason = "absorbs source range bounds alongside entries")]
    pub(super) fn handle_propose_absorb(
        &mut self,
        now: Timestamp,
        target: GroupId,
        source: GroupId,
        attempt: u64,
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
        let stream = PendingAbsorbStream {
            ack_shard,
            source,
            attempt,
            source_start,
            source_end,
            next_part: 0,
            remaining: chunks,
        };
        self.propose_next_absorb_chunk(now, target, stream, first);
    }

    pub(super) fn handle_absorb_committed(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        let Some(mut stream) = self.pending_absorbs.remove(&(group, id)) else {
            return;
        };
        if self.applier.has_absorbed_source(group, stream.source) {
            if stream.ack_shard == self.shard_id {
                if self.pending_merges.contains_key(&stream.source) {
                    self.complete_merge_remove(now, stream.source);
                }
            } else {
                self.send_ctrl_or_tx(
                    stream.ack_shard.0 as usize,
                    ShardEv::CompleteMergeRemove { source: stream.source },
                );
            }
            return;
        }
        if self.applier.is_merge_aborted(group, stream.source, stream.attempt) {
            self.notify_merge_abort(
                now,
                stream.ack_shard,
                stream.source,
                MultiError::InvalidLifecycleState(group),
            );
            return;
        }
        if self.applier.frozen_merge_target(group).is_some() {
            self.notify_merge_abort(now, stream.ack_shard, stream.source, MultiError::GroupMerging(group));
            return;
        }
        if let Some(next_entries) = stream.remaining.pop_front() {
            stream.next_part += 1;
            self.propose_next_absorb_chunk(now, group, stream, next_entries);
            return;
        }
        self.notify_merge_abort(
            now,
            stream.ack_shard,
            stream.source,
            MultiError::InvalidLifecycleState(group),
        );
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
}

impl Drop for ShardWorker {
    fn drop(&mut self) {
        if let Some(map) = &self.frozen_groups {
            let mut g = map.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for &group in self.pending_merge_freezes.keys() {
                if self.applier.frozen_merge_info(group).is_none() {
                    g.remove(&group);
                }
            }
        }
    }
}
