//! Two-phase replicated merge abort barrier (`Request::MergeAbort` on target before
//! `Request::MergeUnfreeze` on source) for [`ShardWorker`].

use bytes::Bytes;
use quepaxa::{ProposalId, Timestamp};
use quepaxa_multi::{GroupId, MultiError, ShardId, shard_for_group};

use super::ShardEv;
use super::worker::ShardWorker;
use crate::ops::Request;

pub(super) struct PendingTargetAbort {
    pub(super) ack_shard: ShardId,
    pub(super) source: GroupId,
    pub(super) target: GroupId,
    pub(super) attempt: u64,
    pub(super) err: MultiError,
}

impl ShardWorker {
    pub(super) fn abort_merge(&mut self, now: Timestamp, source: GroupId, err: MultiError) {
        let _ = self.shard.cancel_merge(source);
        let reply = self.pending_merges.remove(&source);
        let Some((target, attempt)) = self.applier.frozen_merge_info(source) else {
            if let Some(tx) = reply {
                let _ = tx.send(Err(err));
            }
            return;
        };
        if self.pending_merge_aborts.contains_key(&source) {
            if let Some(tx) = reply {
                let _ = tx.send(Err(err));
            }
            return;
        }
        self.pending_merge_aborts.insert(source, (attempt, reply));
        let target_shard = shard_for_group(target, self.num_shards);
        if target_shard == self.shard_id.0 as usize {
            self.handle_propose_merge_abort(now, target, source, attempt, err, self.shard_id);
        } else {
            self.send_ctrl_or_tx(
                target_shard,
                ShardEv::ProposeMergeAbort { target, source, attempt, err, ack_shard: self.shard_id },
            );
        }
    }

    pub(super) fn handle_propose_merge_abort(
        &mut self,
        now: Timestamp,
        target: GroupId,
        source: GroupId,
        attempt: u64,
        err: MultiError,
        ack_shard: ShardId,
    ) {
        let pa = PendingTargetAbort { ack_shard, source, target, attempt, err };
        if self.applier.has_absorbed_source(target, source) {
            self.deliver_merge_abort_decided(now, pa, false, true);
            return;
        }
        if self.applier.is_merge_aborted(target, source, attempt) {
            self.deliver_merge_abort_decided(now, pa, true, false);
            return;
        }
        if self.shard.is_group_tombstoned(target)
            && !self.pending_absorbs.keys().any(|&(g, _)| g == target)
            && !self.applier.contains_group(target)
        {
            self.deliver_merge_abort_decided(now, pa, true, false);
            return;
        }
        let payload = Bytes::from(Request::MergeAbort { source: source.0, attempt }.encode());
        match self.shard.propose_during_merge(now, target, payload) {
            Ok(id) => drop(self.pending_target_aborts.insert((target, id), pa)),
            Err(MultiError::Tombstoned(_)) => self.deliver_merge_abort_decided(now, pa, true, false),
            Err(MultiError::UnknownGroup(_)) => {
                let aborted = !self.pending_absorbs.keys().any(|&(g, _)| g == target)
                    && !self.applier.contains_group(target)
                    && self.shard.is_group_tombstoned(target);
                self.deliver_merge_abort_decided(now, pa, aborted, false);
            }
            Err(_) => self.deliver_merge_abort_decided(now, pa, false, false),
        }
    }

    pub(super) fn handle_target_abort_committed(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        let Some(pa) = self.pending_target_aborts.remove(&(group, id)) else { return };
        let absorbed = self.applier.has_absorbed_source(group, pa.source);
        let aborted = !absorbed && self.applier.is_merge_aborted(group, pa.source, pa.attempt);
        self.deliver_merge_abort_decided(now, pa, aborted, absorbed);
    }

    pub(super) fn handle_target_abort_dropped(&mut self, now: Timestamp, group: GroupId, id: ProposalId) {
        if let Some(pa) = self.pending_target_aborts.remove(&(group, id)) {
            self.deliver_merge_abort_decided(now, pa, false, false);
        }
    }

    pub(super) fn deliver_merge_abort_decided(
        &mut self,
        now: Timestamp,
        pa: PendingTargetAbort,
        aborted: bool,
        absorbed: bool,
    ) {
        if pa.ack_shard == self.shard_id {
            self.handle_merge_abort_decided(now, pa.source, pa.target, pa.attempt, pa.err, aborted, absorbed);
        } else {
            self.send_ctrl_or_tx(
                pa.ack_shard.0 as usize,
                ShardEv::MergeAbortDecided {
                    source: pa.source,
                    target: pa.target,
                    attempt: pa.attempt,
                    err: pa.err,
                    aborted,
                    absorbed,
                },
            );
        }
    }

    #[expect(clippy::too_many_arguments, reason = "applies target abort barrier decision on source")]
    pub(super) fn handle_merge_abort_decided(
        &mut self,
        now: Timestamp,
        source: GroupId,
        target: GroupId,
        attempt: u64,
        err: MultiError,
        aborted: bool,
        absorbed: bool,
    ) {
        let reply = self.pending_merge_aborts.remove(&source).and_then(|(_, r)| r);
        if absorbed {
            if let Some(tx) = reply {
                self.pending_merges.insert(source, tx);
            }
            self.handle_retire_absorbed_source(now, source);
            return;
        }
        if !aborted {
            // Target could not commit Request::MergeAbort (e.g. fenced/unreachable): keep source
            // safely frozen so a concurrent coordinator cannot split-brain writes against absorb.
            if let Some(tx) = reply {
                let _ = tx.send(Err(err));
            }
            return;
        }
        let payload = Bytes::from(Request::MergeUnfreeze { target: target.0, attempt }.encode());
        match self.shard.propose(now, source, payload) {
            Ok(id) => drop(self.pending_merge_unfreezes.insert(source, (id, err, reply))),
            Err(_) => {
                if let Some(tx) = reply {
                    let _ = tx.send(Err(err));
                }
            }
        }
    }
}
