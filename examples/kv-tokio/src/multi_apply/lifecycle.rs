//! Deterministic apply-site Split, MergeFreeze, MergeUnfreeze, MergeAbort, and AbsorbChunk
//! transitions for [`super::MultiApplier`].

use std::collections::BTreeMap;

use quepaxa::{Entry, NodeId};
use quepaxa_multi::GroupId;

use super::meta::{
    CompletedSplit, GroupMeta, KeyRange, StagedAbsorb, split_kv_state, widen_range_for_absorb,
};
use super::{
    CommitLifecycleEvent, GroupApply, ReadySplitSeed, record_lifecycle_applied, resolve_local_write,
};
use crate::ops::{self, Request};

pub(super) fn apply_lifecycle_request(
    group: GroupId,
    slot: u64,
    e: &Entry,
    req: &Request,
    g: &mut GroupApply,
    ready_splits: &mut BTreeMap<(GroupId, GroupId), ReadySplitSeed>,
    events: &mut Vec<CommitLifecycleEvent>,
) -> bool {
    match req {
        Request::MergeFreeze { target, source_start, source_end } => {
            apply_merge_freeze(group, slot, e, *target, source_start, source_end, g, events);
            true
        }
        Request::MergeUnfreeze { target, attempt } => {
            apply_merge_unfreeze(group, slot, e, *target, *attempt, g, events);
            true
        }
        Request::MergeAbort { source, attempt } => {
            apply_merge_abort(slot, e, *source, *attempt, g);
            true
        }
        Request::Split { key, child, members } => {
            apply_split(group, slot, e, key, *child, members, g, ready_splits, events);
            true
        }
        Request::AbsorbChunk { source, attempt, part, is_last, source_start, source_end, entries } => {
            apply_absorb_chunk(
                group,
                slot,
                e,
                req,
                *source,
                *attempt,
                *part,
                *is_last,
                source_start,
                source_end,
                entries,
                g,
                events,
            );
            true
        }
        _ => false,
    }
}

#[expect(clippy::too_many_arguments, reason = "applies MergeFreeze against group state")]
fn apply_merge_freeze(
    group: GroupId,
    slot: u64,
    e: &Entry,
    target: u64,
    source_start: &[u8],
    source_end: &Option<Vec<u8>>,
    g: &mut GroupApply,
    events: &mut Vec<CommitLifecycleEvent>,
) {
    if g.meta.range.start != source_start || g.meta.range.end != *source_end {
        if g.pending.has_writes() {
            resolve_local_write(g, slot, e, Err("source range changed"));
        }
        return;
    }
    match g.meta.frozen_for_merge {
        None => {
            g.meta.frozen_for_merge = Some((target, slot));
            events.push(CommitLifecycleEvent::MergeFrozen {
                source: group,
                target: GroupId(target),
                attempt: slot,
            });
            record_lifecycle_applied(g, slot, e, ops::Response::MergeFreeze);
        }
        Some((prev, _)) if prev == target => {
            record_lifecycle_applied(g, slot, e, ops::Response::MergeFreeze);
        }
        Some(_) => {
            if g.pending.has_writes() {
                resolve_local_write(g, slot, e, Err("group frozen for merge"));
            }
        }
    }
}

fn apply_merge_unfreeze(
    group: GroupId,
    slot: u64,
    e: &Entry,
    target: u64,
    attempt: u64,
    g: &mut GroupApply,
    events: &mut Vec<CommitLifecycleEvent>,
) {
    match g.meta.frozen_for_merge {
        Some((prev_target, prev_attempt)) if prev_target == target && prev_attempt == attempt => {
            g.meta.frozen_for_merge = None;
            events.push(CommitLifecycleEvent::MergeUnfrozen { source: group });
            record_lifecycle_applied(g, slot, e, ops::Response::MergeUnfreeze);
        }
        None => record_lifecycle_applied(g, slot, e, ops::Response::MergeUnfreeze),
        Some(_) => {
            if g.pending.has_writes() {
                resolve_local_write(g, slot, e, Err("merge freeze target or attempt mismatch"));
            }
        }
    }
}

fn apply_merge_abort(slot: u64, e: &Entry, source: u64, attempt: u64, g: &mut GroupApply) {
    if g.meta.absorbed_sources.contains_key(&source) {
        if g.pending.has_writes() {
            resolve_local_write(g, slot, e, Err("source already absorbed"));
        }
        return;
    }
    if g.meta.staged_absorbs.get(&source).is_some_and(|st| st.attempt == attempt) {
        g.meta.staged_absorbs.remove(&source);
    }
    g.meta.aborted_merges.insert((source, attempt));
    record_lifecycle_applied(g, slot, e, ops::Response::MergeAbort);
}

#[expect(clippy::too_many_arguments, reason = "applies replicated Split and emits ReadySplitSeed")]
fn apply_split(
    group: GroupId,
    slot: u64,
    e: &Entry,
    key: &[u8],
    child: u64,
    members: &[u32],
    g: &mut GroupApply,
    ready_splits: &mut BTreeMap<(GroupId, GroupId), ReadySplitSeed>,
    events: &mut Vec<CommitLifecycleEvent>,
) {
    let bad = g
        .meta
        .frozen_for_merge
        .map(|_| "group frozen for merge")
        .or_else(|| (!g.meta.range.can_split_at(key)).then_some("split key outside parent range"));
    if let Some(reason) = bad {
        if g.pending.has_writes() {
            resolve_local_write(g, slot, e, Err(reason));
        }
        return;
    }
    let child_id = GroupId(child);
    if !g.meta.completed_splits.contains_key(&child) {
        g.meta.staged_absorbs.clear();
        let child_kv = split_kv_state(&mut g.kv, key);
        let (child_start, child_end) = if key.is_empty() {
            (g.meta.range.start.clone(), g.meta.range.end.clone())
        } else {
            let prev_end = g.meta.range.end.replace(key.to_vec());
            (key.to_vec(), prev_end)
        };
        let child_range = KeyRange { start: child_start, end: child_end };
        let child_members: Vec<NodeId> = members.iter().copied().map(NodeId).collect();
        let child_meta =
            GroupMeta { range: child_range.clone(), members: child_members.clone(), ..Default::default() };
        ready_splits.insert((group, child_id), ReadySplitSeed { kv: child_kv.clone(), meta: child_meta });
        g.meta.completed_splits.insert(
            child,
            CompletedSplit { slot, range: child_range, members: child_members, seed_kv: child_kv },
        );
        events.push(CommitLifecycleEvent::Split {
            parent: group,
            child: child_id,
            parent_meta: g.meta.clone(),
        });
    }
    record_lifecycle_applied(g, slot, e, ops::Response::Split);
}

#[expect(clippy::too_many_arguments, reason = "applies chunked AbsorbChunk with attempt fence")]
fn apply_absorb_chunk(
    group: GroupId,
    slot: u64,
    e: &Entry,
    req: &Request,
    source: u64,
    attempt: u64,
    part: u32,
    is_last: bool,
    source_start: &[u8],
    source_end: &Option<Vec<u8>>,
    entries: &[(Vec<u8>, Vec<u8>)],
    g: &mut GroupApply,
    events: &mut Vec<CommitLifecycleEvent>,
) {
    if g.meta.frozen_for_merge.is_some() {
        if g.pending.has_writes() {
            resolve_local_write(g, slot, e, Err("group frozen for merge"));
        }
        return;
    }
    if g.meta.absorbed_sources.contains_key(&source) {
        record_lifecycle_applied(g, slot, e, ops::Response::Absorb);
        return;
    }
    if g.meta.aborted_merges.contains(&(source, attempt)) {
        if g.pending.has_writes() {
            resolve_local_write(g, slot, e, Err("merge attempt aborted"));
        }
        return;
    }
    let src_range = KeyRange { start: source_start.to_vec(), end: source_end.clone() };
    if !g.meta.range.is_adjacent_to(&src_range) {
        if g.pending.has_writes() {
            resolve_local_write(g, slot, e, Err("non-adjacent merge range"));
        }
        return;
    }
    let final_entries = if part == 0 {
        g.meta.staged_absorbs.remove(&source);
        if is_last {
            None
        } else {
            g.meta.staged_absorbs.insert(
                source,
                StagedAbsorb {
                    attempt,
                    source_start: source_start.to_vec(),
                    source_end: source_end.clone(),
                    next_part: 1,
                    entries: entries.to_vec(),
                },
            );
            record_lifecycle_applied(g, slot, e, ops::Response::Absorb);
            return;
        }
    } else {
        let valid_cont = g.meta.staged_absorbs.get(&source).is_some_and(|st| {
            st.attempt == attempt
                && st.next_part == part
                && st.source_start == source_start
                && st.source_end == *source_end
        });
        if !valid_cont {
            if g.pending.has_writes() {
                resolve_local_write(g, slot, e, Err("out-of-order absorb chunk"));
            }
            return;
        }
        if !is_last {
            let st = g.meta.staged_absorbs.get_mut(&source).expect("checked present");
            st.next_part += 1;
            st.entries.extend(entries.iter().cloned());
            record_lifecycle_applied(g, slot, e, ops::Response::Absorb);
            return;
        }
        let mut st = g.meta.staged_absorbs.remove(&source).expect("checked present");
        st.entries.extend(entries.iter().cloned());
        Some(st.entries)
    };
    let applied = match final_entries {
        None => ops::apply(&mut g.kv, req),
        Some(all_entries) => {
            let merged = Request::AbsorbChunk {
                source,
                attempt,
                part: 0,
                is_last: true,
                source_start: source_start.to_vec(),
                source_end: source_end.clone(),
                entries: all_entries,
            };
            ops::apply(&mut g.kv, &merged)
        }
    };
    if widen_range_for_absorb(&mut g.meta, source_start, source_end.as_deref()) {
        g.meta.absorbed_sources.insert(source, slot);
        events.push(CommitLifecycleEvent::Absorb {
            target: group,
            source: GroupId(source),
            target_meta: g.meta.clone(),
        });
    }
    if g.pending.has_writes() {
        resolve_local_write(g, slot, e, Ok(applied));
    }
}
