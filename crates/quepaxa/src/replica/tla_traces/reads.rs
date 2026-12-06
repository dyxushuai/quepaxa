//! `Reads.tla` trace recorder and TLA+ rendering.

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use bytes::Bytes;

use super::membership::{DecidedRaw, MembershipTracker, raw_from_proposal};
use super::reads_scenarios::render_read_entry;
use super::{Cluster, TraceHook};
use crate::api::Action;
use crate::codec::Body;
use crate::durable::Record;
use crate::replica::Replica;
use crate::schedule::LAG;
use crate::types::{ProposalId, Slot};

#[derive(Clone, PartialEq, Eq)]
pub(super) enum RdSt {
    Idle,
    Open,
    Ready,
}

#[derive(Clone)]
pub(super) struct RdState {
    pub(super) st: RdSt,
    pub(super) at: Option<usize>,
    pub(super) before: BTreeSet<u64>,
    pub(super) who: BTreeSet<usize>,
    pub(super) k: u64,
    pub(super) applied: u64,
}

impl RdState {
    fn idle() -> Self {
        Self { st: RdSt::Idle, at: None, before: BTreeSet::new(), who: BTreeSet::new(), k: 1, applied: 0 }
    }
}

#[derive(Clone)]
pub(super) enum ReadEvent {
    Init,
    Decide { r: usize, s: u64 },
    Learn { r: usize, s: u64 },
    Persist { r: usize, slots: BTreeSet<u64> },
    Record { r: usize, s: u64 },
    PersistReg { r: usize, slots: BTreeSet<u64> },
    DropReg { r: usize, s: u64 },
    Compact { r: usize, k: u64 },
    Crash { r: usize },
    Retire { r: usize },
    Request { id: usize, r: usize },
    Answer { id: usize, q: usize, cand_seq: usize },
    Ready { id: usize },
}

#[derive(Clone)]
pub(super) struct ReadEntry {
    pub(super) event: ReadEvent,
    pub(super) decided_keys: BTreeSet<u64>,
    pub(super) log: Vec<BTreeSet<u64>>,
    pub(super) dlog: Vec<BTreeSet<u64>>,
    pub(super) retired: BTreeSet<usize>,
    pub(super) vreg: Vec<BTreeSet<u64>>,
    pub(super) reg: Vec<BTreeSet<u64>>,
    pub(super) floor: Vec<u64>,
    pub(super) answer_mark: u64,
}

pub(super) struct ReadsTracker {
    n_nodes: usize,
    init_members: Vec<usize>,
    pub(super) decided: BTreeMap<u64, DecidedRaw>,
    pub(super) log: Vec<BTreeSet<u64>>,
    pub(super) dlog: Vec<BTreeSet<u64>>,
    pub(super) retired: BTreeSet<usize>,
    pub(super) vreg: Vec<BTreeSet<u64>>,
    pub(super) reg: Vec<BTreeSet<u64>>,
    pub(super) floor: Vec<u64>,
    pub(super) num_reads: usize,
    open_reader: Vec<Option<(usize, u64, u64)>>,
    read_by_round: BTreeMap<(usize, u64, u64), usize>,
    pub(super) next_cand_seq: usize,
    cand_queues: BTreeMap<(usize, usize, u64), VecDeque<usize>>,
    accepted: BTreeMap<(usize, usize), (usize, u64)>,
    pub(super) auto_accepted: BTreeSet<usize>,
    pub(super) entries: Vec<ReadEntry>,
}

impl ReadsTracker {
    pub(super) fn new(n_nodes: usize, init_members: Vec<usize>) -> Self {
        Self {
            n_nodes,
            init_members,
            decided: BTreeMap::new(),
            log: alloc::vec![BTreeSet::new(); n_nodes],
            dlog: alloc::vec![BTreeSet::new(); n_nodes],
            retired: BTreeSet::new(),
            vreg: alloc::vec![BTreeSet::new(); n_nodes],
            reg: alloc::vec![BTreeSet::new(); n_nodes],
            floor: alloc::vec![0; n_nodes],
            num_reads: 0,
            open_reader: alloc::vec![None; n_nodes],
            read_by_round: BTreeMap::new(),
            next_cand_seq: 1,
            cand_queues: BTreeMap::new(),
            accepted: BTreeMap::new(),
            auto_accepted: BTreeSet::new(),
            entries: Vec::new(),
        }
    }

    pub(super) fn mark(&self, r: usize) -> u64 {
        let past = |s: Option<&u64>| s.map_or(0, |v| v + 1);
        past(self.vreg[r].last())
            .max(past(self.reg[r].last()))
            .max(self.log[r].iter().rfind(|&&t| t >= self.floor[r]).map_or(0, |t| t + 1))
            .max(self.floor[r])
    }

    pub(super) fn push(&mut self, event: ReadEvent) {
        self.push_with_mark(event, 0);
    }

    fn push_with_mark(&mut self, event: ReadEvent, answer_mark: u64) {
        self.entries.push(ReadEntry {
            event,
            decided_keys: self.decided.keys().copied().collect(),
            log: self.log.clone(),
            dlog: self.dlog.clone(),
            retired: self.retired.clone(),
            vreg: self.vreg.clone(),
            reg: self.reg.clone(),
            floor: self.floor.clone(),
            answer_mark,
        });
    }

    fn sync_registers(&mut self, node: usize, r: &Replica) {
        let cur = r.log_state.register_slots();
        let known_regs: BTreeSet<u64> = self.vreg[node].union(&self.reg[node]).copied().collect();
        let added: Vec<u64> = cur.difference(&known_regs).copied().collect();
        for s in added {
            self.vreg[node].insert(s);
            self.push(ReadEvent::Record { r: node, s });
        }
    }

    fn sync_log(&mut self, node: usize, r: &Replica) {
        let mut cur = r.log_state.log_slots();
        cur.extend(0..r.log_state.floor());
        let added: Vec<u64> = cur.difference(&self.log[node]).copied().collect();
        for s in added {
            let p = r.log_state.decision_proposal(Slot(s)).expect("decided slot");
            self.log[node].insert(s);
            if let alloc::collections::btree_map::Entry::Vacant(e) = self.decided.entry(s) {
                e.insert(raw_from_proposal(p));
                self.push(ReadEvent::Decide { r: node, s });
            } else {
                self.push(ReadEvent::Learn { r: node, s });
            }
        }
    }

    fn sync_drops(&mut self, node: usize, r: &Replica) {
        let cur = r.log_state.register_slots();
        let known_regs: BTreeSet<u64> = self.vreg[node].union(&self.reg[node]).copied().collect();
        let dropped: Vec<u64> = known_regs.difference(&cur).copied().collect();
        for s in dropped {
            self.vreg[node].remove(&s);
            self.reg[node].remove(&s);
            self.push(ReadEvent::DropReg { r: node, s });
        }
    }

    fn sync_disk(&mut self, node: usize, records: &[crate::frame::Frame], disk: &[Bytes]) {
        let mut added_regs = BTreeSet::new();
        for frame in records {
            if let Record::Recorder { slot, .. } =
                Record::decode(&frame.to_bytes()).expect("valid disk record")
                && self.vreg[node].remove(&slot.0)
            {
                self.reg[node].insert(slot.0);
                added_regs.insert(slot.0);
            }
        }
        if !added_regs.is_empty() {
            self.push(ReadEvent::PersistReg { r: node, slots: added_regs });
        }
        let cur = Cluster::disk_decided_slots(disk);
        if cur != self.dlog[node] {
            self.dlog[node] = cur.clone();
            self.push(ReadEvent::Persist { r: node, slots: cur });
        }
    }

    fn collect_replies_and_ready(
        &mut self,
        node: usize,
        actions: &[Action],
        replicas: &[Option<Replica>],
        before_ready: bool,
    ) {
        let Some(r) = replicas[node].as_ref() else { return };
        for a in actions {
            if before_ready
                && let Action::Send(out) = a
                && let Ok(pkt) = crate::codec::Packet::decode(&out.frame.to_bytes(), &r.wire)
            {
                for body in pkt.bodies {
                    let Body::ReadReply { incarnation, round, high } = body else { continue };
                    let reader = out.to.0 as usize;
                    if let Some(&read_id) = self.read_by_round.get(&(reader, incarnation, round)) {
                        assert_eq!(high.0, self.mark(node), "ReadReply mark mismatch on node {node}");
                        let cand_seq = self.next_cand_seq;
                        self.next_cand_seq += 1;
                        self.cand_queues.entry((read_id, node, high.0)).or_default().push_back(cand_seq);
                        self.push_with_mark(ReadEvent::Answer { id: read_id, q: node, cand_seq }, high.0);
                    }
                }
            }
            if !before_ready
                && matches!(a, Action::ReadReady { .. })
                && let Some((read_id, _, _)) = self.open_reader[node].take()
            {
                self.push(ReadEvent::Ready { id: read_id });
            }
        }
    }

    pub(super) fn render(&self) -> String {
        let mut chosen: BTreeSet<usize> = self.auto_accepted.clone();
        chosen.extend(self.accepted.values().map(|&(seq, _)| seq));
        let n_reads = self.num_reads.max(1);
        let mut cur_rd = alloc::vec![RdState::idle(); n_reads];
        let mut kept_entries = Vec::new();
        let mut rd_states = Vec::new();
        for entry in &self.entries {
            match &entry.event {
                ReadEvent::Answer { cand_seq, .. } if !chosen.contains(cand_seq) => continue,
                ReadEvent::Request { id, r } => {
                    cur_rd[*id - 1] = RdState {
                        st: RdSt::Open,
                        at: Some(*r),
                        before: entry.decided_keys.clone(),
                        who: BTreeSet::new(),
                        k: 1,
                        applied: 0,
                    };
                }
                ReadEvent::Answer { id, q, .. } => {
                    let st = &mut cur_rd[*id - 1];
                    st.who.insert(*q);
                    st.k = st.k.max(entry.answer_mark);
                }
                ReadEvent::Ready { id } => {
                    let st = &mut cur_rd[*id - 1];
                    let at = st.at.expect("open read");
                    st.st = RdSt::Ready;
                    st.applied = prefix(&entry.log[at]);
                }
                _ => {}
            }
            kept_entries.push(entry.clone());
            rd_states.push(cur_rd.clone());
        }
        let mut max_slot = self.decided.keys().copied().max().unwrap_or(0);
        for entry in &kept_entries {
            for s in entry.vreg.iter().chain(&entry.reg).chain(&entry.log) {
                if let Some(&m) = s.last() {
                    max_slot = max_slot.max(m);
                }
            }
            for &f in &entry.floor {
                if f > 0 {
                    max_slot = max_slot.max(f - 1);
                }
            }
        }
        let n_slots = max_slot + 1;
        let (slot_vals, changes) =
            MembershipTracker::classify_slots(&self.init_members, &self.decided, n_slots);
        let init_set: BTreeSet<usize> = self.init_members.iter().copied().collect();
        let changes_txt: Vec<String> = changes.iter().map(|s| Cluster::set_text(s, true)).collect();
        let lines: Vec<String> = kept_entries
            .iter()
            .zip(rd_states.iter())
            .map(|(e, rd)| render_read_entry(e, rd, &slot_vals))
            .collect();
        format!(
            "---- MODULE TraceData ----\n\
             \\* Generated by replica::tla_traces::reads; see ReadsTrace.tla.\n\
             EXTENDS Integers, FiniteSets, TLC\n\
             TReplicas == 1..{}\n\
             TInitMembers == {}\n\
             TChanges == {{{}}}\n\
             TN == {n_slots}\n\
             TLAG == {LAG}\n\
             TRotate == TRUE\n\
             TReadIds == 1..{n_reads}\n\
             VNone == [k |-> \"none\", m |-> {{}}, b |-> 0]\n\
             VWrite == [k |-> \"write\", m |-> {{}}, b |-> 0]\n\
             VMiss == [k |-> \"miss\", m |-> {{}}, b |-> 0]\n\
             VChange(m, b) == [k |-> \"change\", m |-> m, b |-> b]\n\
             Dec(f) == [s \\in 0..TN-1 |-> IF s \\in DOMAIN f THEN f[s] ELSE VNone]\n\
             Trace == <<\n  {}\n>>\n\
             ====\n",
            self.n_nodes,
            Cluster::set_text(&init_set, true),
            changes_txt.join(", "),
            lines.join(",\n  "),
        )
    }
}

fn prefix(log: &BTreeSet<u64>) -> u64 {
    (0..).find(|n| !log.contains(n)).unwrap_or(0)
}

impl TraceHook for ReadsTracker {
    fn on_init(&mut self, _replicas: &[Option<Replica>], _disks: &[Vec<Bytes>]) {
        self.push(ReadEvent::Init);
    }

    fn on_pre_deliver(&mut self, from: usize, to: usize, body: &Body, replicas: &[Option<Replica>]) {
        let Body::ReadReply { incarnation, round, high } = *body else { return };
        let Some(r) = replicas[to].as_ref() else { return };
        if self.retired.contains(&to) || incarnation != r.incarnation {
            return;
        }
        let Some((read_id, _, round_num)) = self.open_reader[to] else { return };
        if round != round_num {
            return;
        }
        let Some(cand_seq) = self.cand_queues.get_mut(&(read_id, from, high.0)).and_then(VecDeque::pop_front)
        else {
            return;
        };
        let replace = self.accepted.get(&(read_id, from)).is_none_or(|&(_, old)| high.0 > old);
        if replace {
            self.accepted.insert((read_id, from), (cand_seq, high.0));
        }
    }

    fn on_read_requested(&mut self, node: usize, _id: ProposalId, replicas: &[Option<Replica>]) {
        let Some(r) = replicas[node].as_ref() else { return };
        let (round_num, answers) = r.reads.round_info().expect("open read round");
        self.num_reads += 1;
        let read_id = self.num_reads;
        self.open_reader[node] = Some((read_id, r.incarnation, round_num));
        self.read_by_round.insert((node, r.incarnation, round_num), read_id);
        self.push(ReadEvent::Request { id: read_id, r: node });
        if let Some(&ans_mark) = answers.get(&r.me) {
            assert_eq!(ans_mark, self.mark(node), "local ReadReply mark mismatch on node {node}");
            let cand_seq = self.next_cand_seq;
            self.next_cand_seq += 1;
            self.auto_accepted.insert(cand_seq);
            self.push_with_mark(ReadEvent::Answer { id: read_id, q: node, cand_seq }, ans_mark);
        }
    }

    fn on_post_replica(
        &mut self,
        node: usize,
        actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        self.collect_replies_and_ready(node, actions, replicas, true);
        if let Some(r) = replicas[node].as_ref() {
            self.sync_registers(node, r);
            self.sync_log(node, r);
            self.sync_drops(node, r);
        }
        self.collect_replies_and_ready(node, actions, replicas, false);
    }

    fn on_pre_persist(
        &mut self,
        node: usize,
        records: &[crate::frame::Frame],
        _replace: bool,
        disk: &[Bytes],
        _replicas: &[Option<Replica>],
    ) {
        self.sync_disk(node, records, disk);
    }

    fn on_post_persist(
        &mut self,
        node: usize,
        actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        self.collect_replies_and_ready(node, actions, replicas, true);
        if let Some(r) = replicas[node].as_ref() {
            self.sync_registers(node, r);
            self.sync_log(node, r);
            self.sync_drops(node, r);
        }
        self.collect_replies_and_ready(node, actions, replicas, false);
    }

    fn on_crash(&mut self, node: usize, _torn: bool, disk: &[Bytes], _replicas: &[Option<Replica>]) {
        self.open_reader[node] = None;
        let frames: Vec<_> = disk.iter().cloned().map(crate::frame::Frame::from_bytes).collect();
        self.sync_disk(node, &frames, disk);
        if self.log[node] != self.dlog[node] || !self.vreg[node].is_empty() {
            self.log[node] = self.dlog[node].clone();
            self.vreg[node].clear();
            self.push(ReadEvent::Crash { r: node });
        }
    }

    fn on_restart(&mut self, node: usize, replicas: &[Option<Replica>], _disks: &[Vec<Bytes>]) {
        if let Some(r) = replicas[node].as_ref() {
            self.sync_drops(node, r);
        }
    }

    fn on_retire(&mut self, node: usize, _replicas: &[Option<Replica>]) {
        self.open_reader[node] = None;
        self.retired.insert(node);
        self.push(ReadEvent::Retire { r: node });
    }

    fn on_compact(
        &mut self,
        node: usize,
        k: u64,
        actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        if k > self.floor[node] {
            self.floor[node] = k;
            self.reg[node].retain(|&s| s >= k);
            self.vreg[node].retain(|&s| s >= k);
            self.push(ReadEvent::Compact { r: node, k });
        }
        self.collect_replies_and_ready(node, actions, replicas, false);
    }
}
