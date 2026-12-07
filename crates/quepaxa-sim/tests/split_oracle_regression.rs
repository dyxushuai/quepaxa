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
    let entry = Entry { origin: NodeId(0), incarnation: 1, id: ProposalId(1), payload: payload.clone() };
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
