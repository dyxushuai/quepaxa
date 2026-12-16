//! Configuration and summary report types for [`crate::multi::MultiSim`].

use quepaxa_multi::{GroupId, SnapshotBudgetConfig};

/// Configuration for a multi-group deterministic simulation run (`MultiSim`).
#[derive(Clone, Debug)]
pub struct MultiSimConfig {
    /// Deterministic simulation seed.
    pub seed: u64,
    /// Number of physical nodes (`>= 1`).
    pub nodes: usize,
    /// Number of exclusive [`quepaxa_multi::MultiShard`] workers per physical node (`>= 1`).
    pub shards_per_node: usize,
    /// Initial number of consensus groups hosted across the cluster.
    pub groups: usize,
    /// Number of non-voting observer nodes added beyond `nodes`.
    pub observer_nodes: usize,
    /// Network packet drop probability per mille (`0..=1000`).
    pub drop_per_mille: u32,
    /// Network packet duplication probability per mille (`0..=1000`).
    pub dup_per_mille: u32,
    /// Network partition toggle probability per tick in per mille (`0..=1000`).
    pub partition_per_mille: u32,
    /// Node crash probability per tick in per mille (`0..=1000`).
    pub crash_per_mille: u32,
    /// Storage failure probability per `PersistBatch` in per mille (`0..=1000`).
    pub storage_fail_per_mille: u32,
    /// Probability of delaying a `PersistBatch` slightly to induce out-of-order `handle_persisted`.
    pub ooo_persist_per_mille: u32,
    /// Maximum virtual network latency in milliseconds.
    pub max_delay_ms: u64,
    /// Duration of the active fault + workload phase in milliseconds.
    pub fault_phase_ms: u64,
    /// Duration of the post-fault settle phase in milliseconds.
    pub settle_phase_ms: u64,
    /// Tick period for workload / fault generation in milliseconds.
    pub tick_ms: u64,
    /// Retained slot threshold triggering `RecommendCompact` (`straggler_retained_slots`).
    pub straggler_retained_slots: u64,
    /// Maximum staged actions drained per group per `poll_actions` turn.
    pub max_ops_per_group_turn: usize,
    /// Maximum idle observer polls per `handle_timeout` tick.
    pub max_observer_polls_per_tick: usize,
    /// Snapshot transfer concurrency/byte budget per node.
    pub snapshot_budget: SnapshotBudgetConfig,
    /// Optional hot group flooded on every tick to verify hot-group isolation.
    pub hot_group: Option<GroupId>,
    /// Whether to inject malformed/unknown/tombstone packets during the fault phase.
    pub inject_junk_packets: bool,
    /// Whether to periodically compact groups and serve neighbor snapshots.
    pub enable_compaction: bool,
    /// Whether to exercise online apply-site Split and 3-phase Merge inside [`crate::multi::MultiSim::run`].
    pub enable_split_merge: bool,
    /// Optional node held offline temporarily during fault phase to force snapshot catch-up.
    pub absent_node: Option<usize>,
    /// Whether to exercise `note_peer_rtt` and `rebalance_in_flight_slots`.
    pub enable_window_rebalance: bool,
    /// Optional `(from, to)` one-way packet loss probability per mille (`0..=1000`), overriding
    /// `drop_per_mille` for configured edges.
    pub drop_matrix: Option<Vec<Vec<u32>>>,
    /// Optional scheduled directed partitions `(from, to, at_ms, duration_ms)`.
    pub directed_cuts: Option<Vec<(usize, usize, u64, u64)>>,
    /// Probability per tick (per mille) of toggling a random `(from, to)` asymmetric partition.
    pub asymmetric_partition_per_mille: u32,
    /// Probability per tick (per mille) of a simultaneous cluster-wide / majority `blackout`.
    pub blackout_per_mille: u32,
    /// Scheduled simultaneous blackouts `(at_ms, targets)` (`targets` empty crashes all live
    /// nodes).
    pub blackouts: Vec<(u64, Vec<usize>)>,
    /// Probability (per mille) on crash of leaving a byte-level torn tail in a group's WAL.
    pub torn_tail_per_mille: u32,
}

impl MultiSimConfig {
    /// Fault-free multi-group baseline configuration.
    #[must_use]
    pub fn calm(seed: u64) -> Self {
        Self {
            seed,
            nodes: 3,
            shards_per_node: 2,
            groups: 6,
            observer_nodes: 0,
            drop_per_mille: 0,
            dup_per_mille: 0,
            partition_per_mille: 0,
            crash_per_mille: 0,
            storage_fail_per_mille: 0,
            ooo_persist_per_mille: 0,
            max_delay_ms: 8,
            fault_phase_ms: 1_500,
            settle_phase_ms: 2_500,
            tick_ms: 25,
            straggler_retained_slots: 12,
            max_ops_per_group_turn: 32,
            max_observer_polls_per_tick: 8,
            snapshot_budget: SnapshotBudgetConfig::new(2, 256 * 1024),
            hot_group: None,
            inject_junk_packets: false,
            enable_compaction: true,
            enable_split_merge: false,
            absent_node: None,
            enable_window_rebalance: true,
            drop_matrix: None,
            directed_cuts: None,
            asymmetric_partition_per_mille: 0,
            blackout_per_mille: 0,
            blackouts: Vec::new(),
            torn_tail_per_mille: 0,
        }
    }

    /// Hostile multi-group configuration with drops, dups, partitions, crashes, and OOO persists.
    #[must_use]
    pub fn hostile(seed: u64) -> Self {
        Self {
            drop_per_mille: 120,
            dup_per_mille: 60,
            partition_per_mille: 50,
            crash_per_mille: 25,
            storage_fail_per_mille: 0,
            ooo_persist_per_mille: 150,
            max_delay_ms: 25,
            fault_phase_ms: 2_500,
            settle_phase_ms: 5_000,
            inject_junk_packets: true,
            ..Self::calm(seed)
        }
    }
}

/// Summary metrics and deterministic fingerprints produced by [`crate::multi::MultiSim::run`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultiSimReport {
    /// Combined deterministic 64-bit fingerprint across all shards and metrics.
    pub fingerprint: u64,
    /// Per-(node, shard) `MultiShard::fingerprint()` values.
    pub shard_fingerprints: Vec<u64>,
    /// Per-(node, shard) `MultiMetrics::fingerprint()` values.
    pub metrics_fingerprints: Vec<u64>,
    /// Total committed slots across all groups.
    pub commits_total: u64,
    /// Total linearizable reads verified by the oracle.
    pub reads_total: usize,
    /// Total coalesced `PersistBatch`es emitted across all shards.
    pub persist_batches: u64,
    /// Total per-group entries carried inside coalesced `PersistBatch`es.
    pub persist_groups_coalesced: u64,
    /// Total malformed packets dropped across shards.
    pub malformed_dropped: u64,
    /// Total tombstoned packets dropped across shards.
    pub tombstone_drops: u64,
    /// Total unknown-group packets surfaced via `MultiAction::UnknownGroupMessage`.
    pub unknown_group_msgs: u64,
    /// Total `RecommendCompact` recommendations acted upon.
    pub compact_recommendations: u64,
    /// Total neighbor snapshots installed.
    pub snapshots_installed: u64,
    /// Total online splits completed.
    pub splits_completed: u64,
    /// Total merges completed.
    pub merges_completed: u64,
    /// Total `GroupRetired` notifications observed.
    pub groups_retired: u64,
    /// Total timer wakeups executed across all shards.
    pub timer_wakeups: u64,
    /// Total node crashes simulated.
    pub crashes: u64,
    /// Total simulated storage failures (`handle_storage_failed`).
    pub storage_failures: u64,
    /// Out-of-order completions probed under Scheme A (`MultiError::OutOfOrderPersist`).
    pub ooo_persist_probed: u64,
    /// Simultaneous cluster-wide or majority blackouts injected.
    pub blackouts: u64,
    /// Byte-level torn-tail group WALs verified and recovered cleanly.
    pub torn_tails_recovered: u64,
}
