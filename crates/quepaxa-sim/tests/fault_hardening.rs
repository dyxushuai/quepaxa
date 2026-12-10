//! Targeted M4 regression tests: Scheme A out-of-order persist probing, asymmetric `(from, to)`
//! partitions and one-way loss matrices, simultaneous `blackout` crash-restarts, and byte-level
//! torn-tail / mid-file corruption (`Durable` v4 and `CoreState` v7 checksums).

use bytes::Bytes;
use quepaxa::{Action, Config, Error, Frame, Input, NodeId, Replica, Slot, Timestamp};
use quepaxa_multi::{GroupId, GroupSpec, MultiError, MultiShard, MultiShardConfig, ShardId};
use quepaxa_sim::disk;
use quepaxa_sim::multi::{MultiSim, MultiSimConfig};
use quepaxa_sim::{Sim, SimConfig};

#[test]
fn scheme_a_ooo_persist_probed_and_delivered_fifo() {
    let mut cfg = MultiSimConfig::hostile(17);
    cfg.nodes = 3;
    cfg.shards_per_node = 2;
    cfg.groups = 4;
    cfg.ooo_persist_per_mille = 500;
    cfg.storage_fail_per_mille = 25;
    cfg.crash_per_mille = 40;
    cfg.fault_phase_ms = 2_000;
    cfg.settle_phase_ms = 4_000;
    let report = MultiSim::new(cfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(report.ooo_persist_probed > 0, "expected OutOfOrderPersist probes: {report:?}");
    assert!(report.storage_failures > 0, "expected storage failures: {report:?}");
    assert!(report.commits_total > 0, "expected committed slots: {report:?}");
}

#[test]
fn sim_asymmetric_directed_partitions_and_loss_matrix_converge() {
    let matrix = vec![vec![0, 500, 150], vec![50, 0, 400], vec![200, 50, 0]];
    let cfg = SimConfig {
        drop: 0,
        dup: 30,
        partition: 0,
        crash: 5,
        drop_matrix: Some(matrix),
        directed_cuts: Some(vec![(0, 1, 300, 800), (2, 0, 1_200, 800)]),
        asymmetric_partition: 20,
        fault_phase_ms: 3_000,
        heal_budget_ms: 20_000,
        ..SimConfig::hostile(3, 19)
    };
    let report = Sim::new(cfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(report.slots > 0 && report.reads > 0, "{report:?}");
}

#[test]
fn multi_sim_asymmetric_directed_partitions_and_loss_matrix_converge() {
    let matrix = vec![vec![0, 450, 100], vec![40, 0, 350], vec![250, 40, 0]];
    let mut cfg = MultiSimConfig::hostile(23);
    cfg.nodes = 3;
    cfg.shards_per_node = 2;
    cfg.groups = 4;
    cfg.drop_per_mille = 0;
    cfg.partition_per_mille = 0;
    cfg.drop_matrix = Some(matrix);
    cfg.directed_cuts = Some(vec![(0, 1, 200, 700), (1, 2, 1_000, 600)]);
    cfg.asymmetric_partition_per_mille = 150;
    cfg.fault_phase_ms = 2_500;
    cfg.settle_phase_ms = 5_000;
    let report = MultiSim::new(cfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(report.commits_total > 0 && report.reads_total > 0, "{report:?}");
}

#[test]
fn sim_majority_and_cluster_wide_blackout_crash_restart() {
    let cfg = SimConfig {
        drop: 50,
        crash: 10,
        blackout: 8,
        blackouts: vec![(600, Vec::new()), (1_400, vec![0, 1])],
        max_persist_ms: 25,
        compact_every: Some(8),
        fault_phase_ms: 3_000,
        heal_budget_ms: 30_000,
        ..SimConfig::hostile(3, 29)
    };
    let report = Sim::new(cfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(report.blackouts >= 2, "expected scheduled blackouts: {report:?}");
    assert!(report.crashes >= 5, "expected multiple node crashes: {report:?}");
    assert!(report.slots > 0 && report.reads > 0, "{report:?}");
}

#[test]
fn multi_sim_majority_and_cluster_wide_blackout_crash_restart() {
    let mut cfg = MultiSimConfig::hostile(37);
    cfg.nodes = 3;
    cfg.shards_per_node = 2;
    cfg.groups = 4;
    cfg.blackout_per_mille = 40;
    cfg.blackouts = vec![(400, Vec::new()), (1_000, vec![0, 1])];
    cfg.ooo_persist_per_mille = 150;
    cfg.fault_phase_ms = 2_000;
    cfg.settle_phase_ms = 5_000;
    let report = MultiSim::new(cfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(report.blackouts >= 2, "expected blackouts: {report:?}");
    assert!(report.crashes >= 5, "expected crashes: {report:?}");
    assert!(report.commits_total > 0 && report.reads_total > 0, "{report:?}");
}

#[test]
fn sim_and_multi_sim_torn_tail_crash_recovery() {
    let sim_cfg = SimConfig {
        crash: 40,
        torn_tail_per_mille: 800,
        max_persist_ms: 20,
        compact_every: Some(6),
        fault_phase_ms: 2_500,
        heal_budget_ms: 30_000,
        ..SimConfig::hostile(3, 41)
    };
    let sim_report = Sim::new(sim_cfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(sim_report.torn_tails_recovered > 0, "expected Sim torn tail recovery: {sim_report:?}");
    assert!(sim_report.slots > 0, "{sim_report:?}");

    let mut mcfg = MultiSimConfig::hostile(43);
    mcfg.nodes = 3;
    mcfg.shards_per_node = 2;
    mcfg.groups = 3;
    mcfg.crash_per_mille = 80;
    mcfg.torn_tail_per_mille = 800;
    mcfg.fault_phase_ms = 2_000;
    mcfg.settle_phase_ms = 5_000;
    let multi_report = MultiSim::new(mcfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(multi_report.torn_tails_recovered > 0, "expected MultiSim torn tail recovery: {multi_report:?}");
    assert!(multi_report.commits_total > 0, "{multi_report:?}");
}

#[test]
fn multi_sim_seed_406_blackout_torn_tail_compaction_ooo_recovers_cleanly() {
    let mut cfg = MultiSimConfig::hostile(406);
    cfg.nodes = 3;
    cfg.shards_per_node = 2;
    cfg.groups = 5;
    cfg.blackout_per_mille = 80;
    cfg.blackouts = vec![(350, Vec::new()), (900, vec![0, 2])];
    cfg.torn_tail_per_mille = 800;
    cfg.ooo_persist_per_mille = 300;
    cfg.enable_compaction = true;
    cfg.straggler_retained_slots = 4;
    cfg.fault_phase_ms = 2_000;
    cfg.settle_phase_ms = 5_000;
    let report = MultiSim::new(cfg).run().unwrap_or_else(|e| panic!("{e}"));
    assert!(report.blackouts >= 2, "{report:?}");
    assert!(report.torn_tails_recovered > 0, "{report:?}");
    assert!(report.commits_total > 0, "{report:?}");
}

fn drive_single_node_log() -> (Config, Vec<Bytes>, Bytes, Slot) {
    let gid = GroupId(77);
    let mut cfg = Config::new(gid.to_cluster_id(), NodeId(0), vec![NodeId(0)], [9; 32]);
    cfg.inline_batch_bytes = 64; // Force Data + Ref records alongside Decided/Recorder.
    let mut r = Replica::bootstrap(cfg.clone(), Timestamp(0)).unwrap();
    let mut disk_log = Vec::new();
    let mut actions = Vec::new();

    let flush = |r: &mut Replica, disk_log: &mut Vec<Bytes>, actions: &mut Vec<Action>, t: u64| {
        loop {
            actions.clear();
            r.poll_actions(actions);
            if actions.is_empty() {
                break;
            }
            for a in actions.drain(..) {
                if let Action::Persist { id, records, mode, .. } = a {
                    let bytes: Vec<Bytes> = records.into_iter().map(Frame::into_bytes).collect();
                    if mode.is_replace() {
                        *disk_log = bytes;
                    } else {
                        disk_log.extend(bytes);
                    }
                    r.handle(Timestamp(t), Input::Persisted(id)).unwrap();
                }
            }
        }
    };

    flush(&mut r, &mut disk_log, &mut actions, 0);
    for k in 0..4u64 {
        let mut raw = format!("payload-for-crc-testing-{k:02}-").into_bytes();
        raw.resize(96, b'x');
        let payload = Bytes::from(raw);
        let _ = r.propose(Timestamp(10 + k), payload).unwrap();
        flush(&mut r, &mut disk_log, &mut actions, 10 + k);
    }
    let through = Slot(r.emitted_index() - 1);
    let core_state = r.core_state();
    (cfg, disk_log, core_state, through)
}

#[test]
fn byte_level_torn_tail_recovers_prefix_and_mid_file_or_core_state_corruption_rejects() {
    let (cfg, disk_log, core_state, through) = drive_single_node_log();
    assert!(disk_log.len() >= 4, "expected multiple durable records, got {}", disk_log.len());

    let prefix = &disk_log[..disk_log.len() - 1];
    let tail = &disk_log[disk_log.len() - 1];

    // 1. Every byte-level truncation of the trailing record (including inside its 4-byte length
    // prefix and its QR v4 header/body) recovers cleanly to `prefix`.
    for cut in 1..(4 + tail.len()) {
        let stream = disk::encode_with_torn_tail(prefix, tail, cut);
        let recovered = disk::recover_byte_log(&cfg, &stream, Timestamp(100)).unwrap();
        assert_eq!(recovered, prefix, "torn tail cut={cut} altered recovered prefix");
    }

    // 2. Unstripped truncated or bit-flipped tail record MUST fail Replica::new with CorruptRecord.
    disk::assert_unstripped_tail_rejected(&cfg, prefix, tail.slice(..tail.len() / 2), Timestamp(100))
        .unwrap();
    let mut flipped_tail = tail.to_vec();
    let last_pos = flipped_tail.len() - 1;
    flipped_tail[last_pos] ^= 0x01;
    let flipped_tail = Bytes::from(flipped_tail);
    disk::assert_unstripped_tail_rejected(&cfg, prefix, flipped_tail.clone(), Timestamp(100)).unwrap();

    // Full-length corrupt tail in the byte WAL is stripped as a torn tail when nothing follows it.
    let tail_corrupt_stream = disk::encode_with_torn_tail(prefix, &flipped_tail, 4 + flipped_tail.len());
    let recovered = disk::recover_byte_log(&cfg, &tail_corrupt_stream, Timestamp(100)).unwrap();
    assert_eq!(recovered, prefix);

    // 3. Mid-file Durable v4 corruption (byte flipped in a non-tail record) MUST fail recovery
    // with `CorruptRecord` — never silently skipping or truncating subsequent committed records.
    for mid_idx in 0..(disk_log.len() - 1) {
        let mut bad_log = disk_log.clone();
        let mut bytes = bad_log[mid_idx].to_vec();
        let flip_at = if mid_idx == 0 { 0 } else { bytes.len() / 2 };
        bytes[flip_at] ^= 0x80;
        bad_log[mid_idx] = Bytes::from(bytes);

        let mid_stream = disk::encode_byte_log(&bad_log);
        assert_eq!(
            disk::recover_byte_log(&cfg, &mid_stream, Timestamp(100)).err(),
            Some(Error::CorruptRecord { index: mid_idx }),
            "mid-file byte flip at record {mid_idx} must fail recover_byte_log"
        );
        assert_eq!(
            Replica::new(cfg.clone(), bad_log.clone(), Timestamp(100)).err(),
            Some(Error::CorruptRecord { index: mid_idx }),
            "mid-file byte flip at record {mid_idx} must fail Replica::new"
        );

        let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
        let spec = GroupSpec::new(GroupId(77), cfg.clone());
        assert_eq!(
            shard.recover_group(Timestamp(100), spec, bad_log),
            Err(MultiError::Replica(Error::CorruptRecord { index: mid_idx })),
            "mid-file byte flip at record {mid_idx} must fail MultiShard::recover_group"
        );
    }

    // 4. CoreState v7 CRC-32C corruption in snapshot install and Compacted WAL record MUST fail
    // with `InvalidCoreState`.
    let mut bad_cs = core_state.to_vec();
    let cs_last = bad_cs.len() - 1;
    bad_cs[cs_last] ^= 0x40;
    let bad_cs = Bytes::from(bad_cs);

    let mut live = Replica::new(cfg.clone(), disk_log.clone(), Timestamp(100)).unwrap();
    live.poll_actions(&mut Vec::new());
    assert_eq!(live.install_snapshot(Timestamp(101), through, bad_cs.clone()), Err(Error::InvalidCoreState));

    let mut r_compact = Replica::new(cfg.clone(), disk_log, Timestamp(100)).unwrap();
    r_compact.poll_actions(&mut Vec::new());
    r_compact.compact(Timestamp(101), through, core_state).unwrap();
    let mut acts = Vec::new();
    r_compact.poll_actions(&mut acts);
    let compacted_records: Vec<Bytes> = acts
        .into_iter()
        .find_map(|a| match a {
            Action::Persist { records, mode, .. } if mode.is_replace() => {
                Some(records.into_iter().map(Frame::into_bytes).collect())
            }
            _ => None,
        })
        .expect("compaction must emit replace=true Persist");
    assert!(compacted_records.len() >= 2);
    // Corrupt the trailing CoreState bytes inside the Compacted record (while updating or corrupting
    // the outer record also proves rejection — here corrupting the record CRC gives CorruptRecord,
    // while snapshot install above tests CoreState v7 CRC directly).
    let mut bad_compact_rec = compacted_records.clone();
    let c_idx = bad_compact_rec.len() - 1;
    let mut c_bytes = bad_compact_rec[c_idx].to_vec();
    let c_pos = c_bytes.len() - 2;
    c_bytes[c_pos] ^= 0x11;
    bad_compact_rec[c_idx] = Bytes::from(c_bytes);
    assert_eq!(
        Replica::new(cfg.clone(), bad_compact_rec, Timestamp(102)).err(),
        Some(Error::CorruptRecord { index: c_idx })
    );

    let mut shard = MultiShard::new(MultiShardConfig::new(ShardId(0), 1)).unwrap();
    let spec = GroupSpec::new(GroupId(77), cfg);
    shard.recover_group(Timestamp(102), spec, compacted_records).unwrap();
    let mut drain = Vec::new();
    shard.poll_actions(&mut drain);
    assert_eq!(
        shard.install_snapshot(Timestamp(103), GroupId(77), through, bad_cs),
        Err(MultiError::Replica(Error::InvalidCoreState))
    );
}
