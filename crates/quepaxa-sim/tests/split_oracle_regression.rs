//! Regression test for `MultiGroupOracle::seed_split_child` missing write metadata on split children.

use bytes::Bytes;
use quepaxa::{Entry, NodeId, ProposalId, Slot};
use quepaxa_multi::GroupId;
use quepaxa_sim::multi::{MultiSim, MultiSimConfig};
use quepaxa_sim::multi_invariants::MultiGroupOracle;

#[test]
fn split_child_reads_seeded_parent_key_without_oracle_panic() {
    let mut oracle = MultiGroupOracle::new(3);
    let parent = GroupId(2);
    let child = GroupId(1000);
    let payload = Bytes::from_static(b"k0:1:0");

    oracle.write_invoked(parent, payload.clone());
    let entry = Entry::new(NodeId(0), 1, ProposalId(1), payload.clone());
    oracle.record_commit(parent, 0, Slot(0), &[entry]).unwrap();
    oracle.write_completed(parent, &payload);

    oracle.ensure_group(child);
    oracle.seed_split_child(parent, child, 0, Slot(0)).unwrap();

    oracle.read_invoked(child, 0, ProposalId(100), b'0');
    oracle.read_ready(child, 0, ProposalId(100));
    oracle.check_all().unwrap();
}

#[test]
fn hostile_multi_sim_seed_48_split_merge_converges_without_oracle_panic() {
    let mut cfg = MultiSimConfig::hostile(48);
    cfg.nodes = 3;
    cfg.shards_per_node = 3;
    cfg.groups = 6;
    cfg.observer_nodes = 1;
    cfg.enable_split_merge = true;
    let report = MultiSim::new(cfg).run().unwrap();
    assert!(report.commits_total > 0);
}

#[test]
fn hostile_multi_sim_seed_68_split_merge_stays_linearizable() {
    let mut cfg = MultiSimConfig::hostile(68);
    cfg.nodes = 3;
    cfg.shards_per_node = 2;
    cfg.groups = 6;
    cfg.observer_nodes = 1;
    cfg.enable_split_merge = true;
    let report = MultiSim::new(cfg).run().unwrap();
    assert!(report.commits_total > 0);
}

#[test]
fn calm_multi_sim_seed_92_absent_node_split_merge_stays_linearizable() {
    let mut cfg = MultiSimConfig::calm(92);
    cfg.nodes = 3;
    cfg.shards_per_node = 2;
    cfg.groups = 4;
    cfg.straggler_retained_slots = 4;
    cfg.hot_group = Some(GroupId(2));
    cfg.enable_split_merge = true;
    cfg.absent_node = Some(2);
    cfg.fault_phase_ms = 2_000;
    cfg.settle_phase_ms = 3_000;
    let report = MultiSim::new(cfg).run().unwrap();
    assert!(report.commits_total > 0);
}
