//! Zero-copy shard routing and tombstone protection against zombie group resurrection (`FR-M1`).
//!
//! This module is strictly timing-free (FR1–FR4 isolation).

use alloc::collections::{BTreeMap, BTreeSet};

use crate::types::GroupId;

/// Deterministic shard index for `cluster_id` across `num_shards`, hashing only `cluster_id[0..8]`.
///
/// Because [`quepaxa::Config`] mixes custom `leader_order` hashes only into `cluster_id[8..16]`,
/// every replica of a group maps to the same shard regardless of `leader_order` rotations.
#[must_use]
pub fn shard_for(cluster_id: [u8; 16], num_shards: usize) -> usize {
    if num_shards <= 1 {
        return 0;
    }
    let raw = u64::from_le_bytes([
        cluster_id[0],
        cluster_id[1],
        cluster_id[2],
        cluster_id[3],
        cluster_id[4],
        cluster_id[5],
        cluster_id[6],
        cluster_id[7],
    ]);
    // SplitMix64 finalizer spreads sequential group ids evenly across power-of-two shards.
    let mut z = raw.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    (z % (num_shards as u64)) as usize
}

/// Deterministic shard index for `group` across `num_shards`.
///
/// Guaranteed to equal `shard_for(group.to_cluster_id(), num_shards)` and
/// `shard_for(replica.wire_cluster_id(), num_shards)` for any valid group registration.
#[must_use]
pub fn shard_for_group(group: GroupId, num_shards: usize) -> usize {
    shard_for(group.to_cluster_id(), num_shards)
}

/// Classification of an incoming packet's `cluster_id` at a shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteTarget {
    /// Active group registered on this shard.
    Known(GroupId),
    /// Previously removed/retired group or wire cluster id; drop silently.
    Tombstone,
    /// Unknown non-tombstone cluster id.
    Unknown,
}

/// Per-shard routing table from `wire_cluster_id` to [`GroupId`], plus tombstones.
#[derive(Clone, Debug, Default)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub struct Router {
    wire_to_group: BTreeMap<[u8; 16], GroupId>,
    tombstone_clusters: BTreeSet<[u8; 16]>,
    tombstone_groups: BTreeSet<GroupId>,
}

impl Router {
    /// Creates an empty router.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns whether `group` or `wire_cluster_id` has been tombstoned.
    #[must_use]
    pub fn is_tombstoned(&self, group: GroupId, wire_cluster_id: [u8; 16]) -> bool {
        self.tombstone_groups.contains(&group) || self.tombstone_clusters.contains(&wire_cluster_id)
    }

    /// Registers an active `(group, wire_cluster_id)` mapping.
    pub fn register(&mut self, group: GroupId, wire_cluster_id: [u8; 16]) {
        self.wire_to_group.insert(wire_cluster_id, group);
    }

    /// Updates the active route for `group` when `new_wire_cluster_id != old_wire_cluster_id`.
    pub fn update_route(
        &mut self,
        group: GroupId,
        old_wire_cluster_id: [u8; 16],
        new_wire_cluster_id: [u8; 16],
    ) {
        if old_wire_cluster_id != new_wire_cluster_id {
            self.wire_to_group.remove(&old_wire_cluster_id);
            self.wire_to_group.insert(new_wire_cluster_id, group);
        }
    }

    /// Removes `group` and records tombstones for both `group` and `wire_cluster_id`.
    pub fn retire(&mut self, group: GroupId, wire_cluster_id: [u8; 16]) {
        self.wire_to_group.remove(&wire_cluster_id);
        self.tombstone_groups.insert(group);
        self.tombstone_clusters.insert(wire_cluster_id);
    }

    /// Looks up an incoming packet's `cluster_id`.
    #[must_use]
    pub fn lookup(&self, cluster_id: [u8; 16]) -> RouteTarget {
        if let Some(&group) = self.wire_to_group.get(&cluster_id) {
            return RouteTarget::Known(group);
        }
        let prefix_group = GroupId(u64::from_le_bytes([
            cluster_id[0],
            cluster_id[1],
            cluster_id[2],
            cluster_id[3],
            cluster_id[4],
            cluster_id[5],
            cluster_id[6],
            cluster_id[7],
        ]));
        if self.tombstone_clusters.contains(&cluster_id) || self.tombstone_groups.contains(&prefix_group) {
            return RouteTarget::Tombstone;
        }
        RouteTarget::Unknown
    }

    /// Number of active routes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.wire_to_group.len()
    }

    /// Whether there are no active routes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.wire_to_group.is_empty()
    }
}
