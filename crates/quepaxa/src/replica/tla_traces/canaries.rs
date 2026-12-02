//! Planted-deviation trace canaries proving TLC rejects invalid `Membership` and `Content` traces.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use super::content::{ContentEvent, ContentTracker};
use super::membership::{DecidedRaw, MemEvent, MembershipTracker};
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
