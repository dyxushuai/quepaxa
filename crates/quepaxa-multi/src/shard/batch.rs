//! Batched proposal admission and per-group pump helpers for [`MultiShard`].

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;
use quepaxa::{ProposalId, Timestamp};

use super::MultiShard;
use super::ops::Gate;
use crate::metrics::MultiMetrics;
use crate::types::{GroupId, GroupPriority, MultiError};

impl MultiShard {
    /// Submits a batch of `(GroupId, Bytes)` proposals (`FR-M13`), grouping writes per group so
    /// each group pumps, flushes, and drains actions once per batch instead of once per entry.
    pub fn propose_batch(
        &mut self,
        now: Timestamp,
        items: impl IntoIterator<Item = (GroupId, Bytes)>,
    ) -> Vec<Result<ProposalId, MultiError>> {
        let items: Vec<(GroupId, Bytes)> = items.into_iter().collect();
        if items.len() <= 1 {
            return items.into_iter().map(|(g, p)| self.propose(now, g, p)).collect();
        }
        let mut results: Vec<Result<ProposalId, MultiError>> =
            alloc::vec![Err(MultiError::Fenced); items.len()];
        let mut by_group: BTreeMap<GroupId, Vec<(usize, Bytes)>> = BTreeMap::new();
        for (idx, (group, payload)) in items.into_iter().enumerate() {
            by_group.entry(group).or_default().push((idx, payload));
        }
        for (group, group_items) in by_group {
            self.propose_group_batch(now, group, group_items, &mut results);
        }
        results
    }

    fn propose_group_batch(
        &mut self,
        now: Timestamp,
        group: GroupId,
        mut pending: Vec<(usize, Bytes)>,
        results: &mut [Result<ProposalId, MultiError>],
    ) {
        let check_shard = match self.admit(now, group, Gate::NotMerging) {
            Ok(s) => s.priority == GroupPriority::Normal,
            Err(e) => {
                pending.into_iter().for_each(|(idx, _)| results[idx] = Err(e));
                return;
            }
        };
        while !pending.is_empty() {
            let Some(slot) = self.slots.get(&group) else { return };
            let (mut g_props, mut g_bytes) = (slot.in_flight_props.len(), slot.outstanding_bytes);
            let (mut s_props, mut s_bytes) = (self.shard_outstanding_proposals, self.shard_outstanding_bytes);
            let n = pending.len();
            let (mut idxs, mut payloads, mut lens) =
                (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
            let mut deferred = Vec::new();
            for (idx, payload) in pending {
                let plen = payload.len();
                if g_props >= self.cfg.max_group_outstanding_proposals
                    || g_bytes.saturating_add(plen as u64) > self.cfg.max_group_outstanding_bytes
                {
                    deferred.push((idx, payload, MultiError::GroupBusy(group)));
                } else if check_shard
                    && (s_props >= self.cfg.max_shard_outstanding_proposals
                        || s_bytes.saturating_add(plen as u64) > self.cfg.max_shard_outstanding_bytes)
                {
                    deferred.push((idx, payload, MultiError::ShardBusy));
                } else {
                    (g_props, g_bytes) = (g_props + 1, g_bytes.saturating_add(plen as u64));
                    (s_props, s_bytes) = (s_props + 1, s_bytes.saturating_add(plen as u64));
                    idxs.push(idx);
                    lens.push(plen);
                    payloads.push(payload);
                }
            }
            if payloads.is_empty() {
                reject_deferred(&mut self.metrics, deferred, results);
                return;
            }
            let Some(slot) = self.slots.get_mut(&group) else { return };
            let batch_res = match slot.replica.propose_batch(now, payloads) {
                Ok(res) => res,
                Err(e) => {
                    idxs.into_iter().for_each(|idx| results[idx] = Err(MultiError::Replica(e)));
                    return;
                }
            };
            let (mut acc_p, mut acc_b, mut had_err) = (0usize, 0u64, false);
            for ((idx, plen), res) in idxs.into_iter().zip(lens).zip(batch_res) {
                results[idx] = match res {
                    Ok(id) => {
                        slot.in_flight_props.insert(id, plen);
                        slot.outstanding_bytes = slot.outstanding_bytes.saturating_add(plen as u64);
                        acc_p += 1;
                        acc_b = acc_b.saturating_add(plen as u64);
                        Ok(id)
                    }
                    Err(e) => {
                        had_err = true;
                        Err(MultiError::Replica(e))
                    }
                };
            }
            self.shard_outstanding_proposals += acc_p;
            self.shard_outstanding_bytes = self.shard_outstanding_bytes.saturating_add(acc_b);
            self.settle(group);
            if !had_err || deferred.is_empty() {
                reject_deferred(&mut self.metrics, deferred, results);
                return;
            }
            pending = deferred.into_iter().map(|(idx, p, _)| (idx, p)).collect();
        }
    }
}

fn reject_deferred(
    metrics: &mut MultiMetrics,
    deferred: Vec<(usize, Bytes, MultiError)>,
    results: &mut [Result<ProposalId, MultiError>],
) {
    for (idx, _, err) in deferred {
        if matches!(err, MultiError::GroupBusy(_)) {
            metrics.group_busy_rejects += 1;
        } else {
            metrics.shard_busy_rejects += 1;
        }
        results[idx] = Err(err);
    }
}
