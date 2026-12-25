//! `(NodeId, OutboundClass)` zero-copy outbound aggregation and group priority ordering (`FR-M6`).
//!
//! This module is strictly timing-free (FR1–FR4 isolation).

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use quepaxa::{Frame, NodeId, Outbound, OutboundClass};

use crate::types::{GroupId, GroupPriority};

/// Coalesced outbound frames targeting one peer and traffic class at one priority tier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboundBatch {
    /// Destination replica.
    pub to: NodeId,
    /// Traffic class shared by every frame in `frames`.
    pub class: OutboundClass,
    /// `true` for [`GroupPriority::High`] groups, `false` for [`GroupPriority::Normal`].
    pub high_priority: bool,
    /// Zero-copy encoded frames ready to send in order.
    pub frames: Vec<Frame>,
}

#[cfg(quepaxa_model)]
impl core::hash::Hash for OutboundBatch {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.to.hash(state);
        ClassKey::from_class(self.class).hash(state);
        self.high_priority.hash(state);
        self.frames.hash(state);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(quepaxa_model, derive(Hash))]
enum ClassKey {
    Control = 0,
    Consensus = 1,
    Bulk = 2,
}

impl ClassKey {
    fn from_class(class: OutboundClass) -> Self {
        match class {
            OutboundClass::Control => Self::Control,
            OutboundClass::Consensus => Self::Consensus,
            OutboundClass::Bulk => Self::Bulk,
            _ => Self::Consensus,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(quepaxa_model, derive(Hash))]
struct BatchKey {
    /// `false` for `High` priority so high-priority batches drain before `Normal` (`true`).
    normal_tier: bool,
    to: NodeId,
    class_key: ClassKey,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TaggedBatch {
    to: NodeId,
    class: OutboundClass,
    high_priority: bool,
    frames: Vec<(GroupId, Frame)>,
}

#[cfg(quepaxa_model)]
impl core::hash::Hash for TaggedBatch {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.to.hash(state);
        ClassKey::from_class(self.class).hash(state);
        self.high_priority.hash(state);
        self.frames.hash(state);
    }
}

/// Priority-ordered staging queue aggregating outbound frames by `(priority, to, class)`.
#[derive(Clone, Debug, Default)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct OutboundQueue {
    batches: BTreeMap<BatchKey, TaggedBatch>,
}

impl OutboundQueue {
    pub(crate) fn push(&mut self, group: GroupId, out: Outbound, priority: GroupPriority) {
        let class = out.class();
        let high_priority = priority == GroupPriority::High;
        let key =
            BatchKey { normal_tier: !high_priority, to: out.to, class_key: ClassKey::from_class(class) };
        let entry = self.batches.entry(key).or_insert_with(|| TaggedBatch {
            to: out.to,
            class,
            high_priority,
            frames: Vec::new(),
        });
        entry.frames.push((group, out.frame));
    }

    pub(crate) fn extend(
        &mut self,
        group: GroupId,
        items: impl IntoIterator<Item = Outbound>,
        priority: GroupPriority,
    ) {
        for out in items {
            self.push(group, out, priority);
        }
    }

    pub(crate) fn remove_group(&mut self, group: GroupId) {
        self.batches.retain(|_, batch| {
            batch.frames.retain(|(g, _)| *g != group);
            !batch.frames.is_empty()
        });
    }

    pub(crate) fn drain(&mut self) -> impl Iterator<Item = OutboundBatch> + '_ {
        let map = core::mem::take(&mut self.batches);
        map.into_values().map(|batch| OutboundBatch {
            to: batch.to,
            class: batch.class,
            high_priority: batch.high_priority,
            frames: batch.frames.into_iter().map(|(_, f)| f).collect(),
        })
    }

    pub(crate) fn clear(&mut self) {
        self.batches.clear();
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }
}
