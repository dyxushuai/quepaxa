//! Planted-deviation trace canaries proving TLC rejects invalid `Membership` and `Content` traces.

use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::vec::Vec;

use super::content::{ContentEvent, ContentTracker};
use super::entries::{EntriesTracker, TlaBatch};
use super::entries_render::EntriesEvent;
use super::membership::{DecidedRaw, MemEvent, MembershipTracker};
use super::reads::{ReadEvent, ReadsTracker};
use crate::schedule::LAG;
use crate::types::NodeId;

pub(super) fn canary_membership_non_member_decide() -> alloc::string::String {
    let mut t = MembershipTracker::new(4, alloc::vec![0, 1, 2]);
    t.push(MemEvent::Init);
    t.decided.insert(0, DecidedRaw { origin: NodeId(3), hedged: false, changes: Vec::new() });
    t.log[3].insert(0);
    t.push(MemEvent::Decide { r: 3, s: 0 });
    t.render()
}

pub(super) fn canary_membership_retire_without_majority() -> alloc::string::String {
    let mut t = MembershipTracker::new(4, alloc::vec![0, 1, 2]);
    t.push(MemEvent::Init);
    let new_m = alloc::vec![1, 2, 3];
    t.decided.insert(0, DecidedRaw { origin: NodeId(0), hedged: false, changes: alloc::vec![(0, new_m)] });
    t.log[0].insert(0);
    t.push(MemEvent::Decide { r: 0, s: 0 });
    for s in 1..LAG {
        t.decided.insert(s, DecidedRaw { origin: NodeId(0), hedged: false, changes: Vec::new() });
        t.log[0].insert(s);
        t.push(MemEvent::Decide { r: 0, s });
    }
    t.retired.insert(0);
    t.push(MemEvent::Retire { r: 0 });
    t.render()
}

pub(super) fn canary_membership_window_too_wide() -> alloc::string::String {
    let mut t = MembershipTracker::new(3, alloc::vec![0, 1, 2]);
    t.push(MemEvent::Init);
    t.decided.insert(LAG, DecidedRaw { origin: NodeId(0), hedged: false, changes: Vec::new() });
    t.log[0].insert(LAG);
    t.push(MemEvent::Decide { r: 0, s: LAG });
    t.render()
}

pub(super) fn canary_content_record_without_data() -> alloc::string::String {
    let mut t = ContentTracker::new(3);
    t.push(ContentEvent::Init);
    t.created.insert(1);
    t.batch_origins.push(1);
    t.data[0].insert(1);
    t.push(ContentEvent::Create { b: 1, to: BTreeSet::new() });
    t.prop[0].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Propose { p: 0, s: 0, v: [1].into_iter().collect() });
    t.ddata[1].insert(1);
    t.reg[1].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Record { r: 1, s: 0, v: [1].into_iter().collect() });
    t.render(1, 1)
}

pub(super) fn canary_content_data_after_register() -> alloc::string::String {
    let mut t = ContentTracker::new(3);
    t.push(ContentEvent::Init);
    t.created.insert(1);
    t.batch_origins.push(1);
    t.data[0].insert(1);
    t.push(ContentEvent::Create { b: 1, to: BTreeSet::new() });
    t.prop[0].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Propose { p: 0, s: 0, v: [1].into_iter().collect() });
    t.reg[0].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Record { r: 0, s: 0, v: [1].into_iter().collect() });
    t.render(1, 1)
}

pub(super) fn canary_content_evict_pinned() -> alloc::string::String {
    let mut t = ContentTracker::new(3);
    t.push(ContentEvent::Init);
    t.created.insert(1);
    t.batch_origins.push(1);
    t.data[0].insert(1);
    t.push(ContentEvent::Create { b: 1, to: BTreeSet::new() });
    t.data[0].remove(&1);
    t.push(ContentEvent::Evict { r: 0, b: 1 });
    t.render(1, 1)
}

pub(super) fn canary_content_propose_without_data() -> alloc::string::String {
    let mut t = ContentTracker::new(3);
    t.push(ContentEvent::Init);
    t.created.insert(1);
    t.batch_origins.push(1);
    t.data[0].insert(1);
    t.push(ContentEvent::Create { b: 1, to: BTreeSet::new() });
    // Node 1 proposes batch 1 WITHOUT holding it in data[1] (violates Rule P).
    t.prop[1].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Propose { p: 1, s: 0, v: [1].into_iter().collect() });
    t.render(1, 1)
}

pub(super) fn canary_content_checkpoint_drops_data() -> alloc::string::String {
    let mut t = ContentTracker::new(3);
    t.push(ContentEvent::Init);
    t.created.insert(1);
    t.batch_origins.push(1);
    t.data[0].insert(1);
    t.push(ContentEvent::Create { b: 1, to: BTreeSet::new() });
    t.data[1].insert(1);
    t.push(ContentEvent::Fetch { r: 1, q: 0, b: 1 });
    t.prop[0].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Propose { p: 0, s: 0, v: [1].into_iter().collect() });
    t.ddata[0].insert(1);
    t.reg[0].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Record { r: 0, s: 0, v: [1].into_iter().collect() });
    t.ddata[1].insert(1);
    t.reg[1].insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Record { r: 1, s: 0, v: [1].into_iter().collect() });
    t.decided.insert(0, [1].into_iter().collect());
    t.push(ContentEvent::Decide { s: 0, v: [1].into_iter().collect() });
    t.known[0].insert(0);
    t.reg[0].remove(&0);
    t.prop[0].remove(&0);
    t.push(ContentEvent::Learn { r: 0, s: 0, wrote: BTreeSet::new() });
    // Checkpoint drops batch 1 while slot 0 (>= floor 0) still references it.
    t.ddata[0].clear();
    t.push(ContentEvent::Checkpoint { r: 0, ddata: BTreeSet::new() });
    t.render(1, 1)
}

pub(super) fn canary_reads_ready_before_k() -> String {
    let mut t = ReadsTracker::new(3, alloc::vec![0, 1, 2]);
    t.push(ReadEvent::Init);
    t.num_reads = 1;
    t.push(ReadEvent::Request { id: 1, r: 0 });
    // Read marked Ready with Prefix(log[0]) = 0 < K = 1.
    t.push(ReadEvent::Ready { id: 1 });
    t.render()
}

pub(super) fn canary_reads_ready_without_majority() -> String {
    let mut t = ReadsTracker::new(3, alloc::vec![0, 1, 2]);
    t.push(ReadEvent::Init);
    t.vreg[0].insert(0);
    t.push(ReadEvent::Record { r: 0, s: 0 });
    t.vreg[0].remove(&0);
    t.reg[0].insert(0);
    t.push(ReadEvent::PersistReg { r: 0, slots: [0].into_iter().collect() });
    t.vreg[1].insert(0);
    t.push(ReadEvent::Record { r: 1, s: 0 });
    t.vreg[1].remove(&0);
    t.reg[1].insert(0);
    t.push(ReadEvent::PersistReg { r: 1, slots: [0].into_iter().collect() });
    t.decided.insert(0, DecidedRaw { origin: NodeId(0), hedged: false, changes: Vec::new() });
    t.log[0].insert(0);
    t.push(ReadEvent::Decide { r: 0, s: 0 });
    t.num_reads = 1;
    t.push(ReadEvent::Request { id: 1, r: 0 });
    t.auto_accepted.insert(1);
    t.push(ReadEvent::Answer { id: 1, q: 0, cand_seq: 1 });
    // Only node 0 (1 of 3 members) answered before Ready.
    t.push(ReadEvent::Ready { id: 1 });
    t.render()
}

pub(super) fn canary_reads_observer_records() -> String {
    let mut t = ReadsTracker::new(4, alloc::vec![0, 1, 2]);
    t.push(ReadEvent::Init);
    // Node 3 is a permanent non-voting observer and must never record registers.
    t.vreg[3].insert(0);
    t.push(ReadEvent::Record { r: 3, s: 0 });
    t.render()
}

pub(super) fn canary_reads_drop_undurable_reg() -> String {
    let mut t = ReadsTracker::new(3, alloc::vec![0, 1, 2]);
    t.push(ReadEvent::Init);
    t.vreg[0].insert(0);
    t.push(ReadEvent::Record { r: 0, s: 0 });
    // Drops register for slot 0 before slot 0 is in dlog[0].
    t.vreg[0].remove(&0);
    t.push(ReadEvent::DropReg { r: 0, s: 0 });
    t.render()
}

pub(super) fn canary_entries_silent_loss() -> String {
    let mut t = EntriesTracker::new([1, 2, 0], [0, 1, 2]);
    t.push(EntriesEvent::Init);
    t.n_entries = 1;
    t.count = alloc::vec![0];
    t.submitted.insert(1);
    t.pending[0].insert(1);
    t.push(EntriesEvent::Submit { e: 1 });
    // Uncommitted entry disappears without forward/batch/dedup (violates NoSilentLoss).
    t.pending[0].remove(&1);
    t.push(EntriesEvent::Forward { r: 0, sent: BTreeSet::new() });
    t.render()
}

pub(super) fn canary_entries_double_apply() -> String {
    let mut t = EntriesTracker::new([1, 2, 0], [0, 1, 2]);
    t.push(EntriesEvent::Init);
    t.n_entries = 1;
    t.count = alloc::vec![0];
    t.submitted.insert(1);
    t.pending[0].insert(1);
    t.push(EntriesEvent::Submit { e: 1 });
    t.pending[0].clear();
    t.fwd.insert(1);
    t.msgs.insert((1, [1].into_iter().collect()));
    t.push(EntriesEvent::Forward { r: 0, sent: [1].into_iter().collect() });
    t.msgs.clear();
    t.pending[1].insert(1);
    t.push(EntriesEvent::Deliver { to: 1, ents: [1].into_iter().collect(), kept: [1].into_iter().collect() });
    t.pending[1].clear();
    t.batches[1].insert(0, TlaBatch { ents: [1].into_iter().collect(), slot: Some(0), handed: false });
    t.push(EntriesEvent::Drive { r: 1, s: 0, take: [1].into_iter().collect() });
    t.batches[1].remove(&0);
    t.dedup.insert(1);
    t.count[0] = 1;
    t.push(EntriesEvent::DecideWin { s: 0, w: 1, applied_here: true, resolve_fwd: false });
    // Re-applying entry 1 in slot 1 bumps count[1] to 2 (violates AtMostOnce).
    t.count[0] = 2;
    t.push(EntriesEvent::DecideWin { s: 1, w: 1, applied_here: true, resolve_fwd: false });
    t.render()
}

pub(super) fn canary_entries_dropped_downstream() -> String {
    let mut t = EntriesTracker::new([1, 2, 0], [0, 1, 2]);
    t.push(EntriesEvent::Init);
    t.n_entries = 1;
    t.count = alloc::vec![0];
    t.submitted.insert(1);
    t.pending[0].insert(1);
    t.push(EntriesEvent::Submit { e: 1 });
    t.pending[0].clear();
    t.fwd.insert(1);
    t.msgs.insert((1, [1].into_iter().collect()));
    t.push(EntriesEvent::Forward { r: 0, sent: [1].into_iter().collect() });
    // Forward removed from msgs without recording it in `lost` (violates HeldDownstream).
    t.msgs.clear();
    t.left_drop += 1;
    t.push(EntriesEvent::Drop { to: 1, ents: [1].into_iter().collect() });
    t.render()
}

pub(super) fn canary_entries_handed_requeue_foreign() -> String {
    let mut t = EntriesTracker::new([1, 2, 0], [0, 1, 2]);
    t.push(EntriesEvent::Init);
    t.n_entries = 1;
    t.count = alloc::vec![0];
    t.submitted.insert(1);
    t.pending[0].insert(1);
    t.push(EntriesEvent::Submit { e: 1 });
    t.pending[0].clear();
    t.fwd.insert(1);
    t.msgs.insert((1, [1].into_iter().collect()));
    t.push(EntriesEvent::Forward { r: 0, sent: [1].into_iter().collect() });
    t.msgs.clear();
    t.pending[1].insert(1);
    t.push(EntriesEvent::Deliver { to: 1, ents: [1].into_iter().collect(), kept: [1].into_iter().collect() });
    t.pending[1].clear();
    t.batches[1].insert(0, TlaBatch { ents: [1].into_iter().collect(), slot: Some(0), handed: false });
    t.push(EntriesEvent::Drive { r: 1, s: 0, take: [1].into_iter().collect() });
    t.aside[1] = true;
    t.left_aside += 1;
    t.pending[1].insert(1);
    t.batches[1].get_mut(&0).expect("b").handed = true;
    t.push(EntriesEvent::StepAside { r: 1, keep: [1].into_iter().collect() });
    t.batches[1].remove(&0);
    // Stepped-aside replica losing slot 0 must NOT re-queue foreign entry from a `handed` batch (D2).
    t.relayed[1].insert(1);
    t.push(EntriesEvent::LoseSlot { r: 1, s: 0, keep: [1].into_iter().collect(), dec_r: false });
    t.render()
}
