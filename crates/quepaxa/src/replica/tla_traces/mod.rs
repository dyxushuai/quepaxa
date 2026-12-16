//! Deterministic `Replica` cluster simulator and TLA+ trace exporters for
//! `Membership.tla`, `Content.tla` and `Reads.tla` (`verification/tla/traces.sh`).

extern crate std;

use alloc::collections::{BTreeSet, VecDeque};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use bytes::Bytes;

use crate::api::{Action, Config, Input, Outbound};
use crate::codec::{Body, Packet, WireCtx};
use crate::durable::Record;
use crate::frame::Frame;
use crate::replica::Replica;
use crate::rng::ChaCha20;
use crate::types::{NodeId, PersistId, ProposalId, Slot, Timestamp};

mod canaries;
mod content;
mod content_scenarios;
mod entries;
mod entries_render;
mod entries_scenarios;
mod entries_sync;
mod membership;
mod reads;
mod reads_scenarios;

pub(super) const MS: u64 = 1_000_000;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct NetFaults {
    /// Per-mille chance a sent non-`Data` message is dropped.
    pub drop: u32,
    /// Per-mille chance a sent message is duplicated.
    pub dup: u32,
    /// Drop all initial `Body::Data` messages to this replica (for fetch/compacted coverage).
    pub drop_data_to: Option<usize>,
}

#[derive(Clone)]
pub(super) struct PendingWrite {
    pub id: PersistId,
    pub records: Vec<Frame>,
    pub then: Vec<Outbound>,
    pub replace: bool,
}

#[derive(Clone)]
pub(super) struct PendingMsg {
    pub from: usize,
    pub to: usize,
    pub bytes: Bytes,
    pub body: Body,
}

#[derive(Clone)]
pub(super) struct SnapInfo {
    pub through: u64,
    pub core_state: Bytes,
}

pub(super) trait TraceHook {
    fn on_init(&mut self, _replicas: &[Option<Replica>], _disks: &[Vec<Bytes>]) {}
    fn on_pre_deliver(&mut self, _from: usize, _to: usize, _body: &Body, _replicas: &[Option<Replica>]) {}
    fn on_drop_net(&mut self, _from: usize, _to: usize, _body: &Body) {}
    fn on_read_requested(&mut self, _node: usize, _id: ProposalId, _replicas: &[Option<Replica>]) {}
    fn on_post_replica(&mut self, _n: usize, _a: &[Action], _r: &[Option<Replica>], _d: &[Vec<Bytes>]) {}
    fn on_pre_persist(
        &mut self,
        _n: usize,
        _rec: &[Frame],
        _rep: bool,
        _dk: &[Bytes],
        _r: &[Option<Replica>],
    ) {
    }
    fn on_post_persist(&mut self, _n: usize, _a: &[Action], _r: &[Option<Replica>], _d: &[Vec<Bytes>]) {}
    fn on_crash(&mut self, _node: usize, _torn: bool, _disk: &[Bytes], _replicas: &[Option<Replica>]) {}
    fn on_restart(&mut self, _node: usize, _replicas: &[Option<Replica>], _disks: &[Vec<Bytes>]) {}
    fn on_retire(&mut self, _node: usize, _replicas: &[Option<Replica>]) {}
    fn on_compact(&mut self, _n: usize, _k: u64, _a: &[Action], _r: &[Option<Replica>], _d: &[Vec<Bytes>]) {}
    fn on_compacted(
        &mut self,
        _n: usize,
        _f: usize,
        _t: u64,
        _a: &[Action],
        _r: &[Option<Replica>],
        _d: &[Vec<Bytes>],
    ) {
    }
}

pub(super) struct Cluster {
    pub rng: ChaCha20,
    pub wire: WireCtx,
    pub faults: NetFaults,
    pub cfgs: Vec<Config>,
    pub replicas: Vec<Option<Replica>>,
    pub disks: Vec<Vec<Bytes>>,
    pub pending: Vec<VecDeque<PendingWrite>>,
    pub net: Vec<PendingMsg>,
    pub cut: BTreeSet<usize>,
    pub retired: BTreeSet<usize>,
    pub retiring: Vec<bool>,
    pub snapshots: Vec<Option<SnapInfo>>,
    pub pending_snaps: VecDeque<(usize, usize, u64)>,
    pub auto_compact_every: Option<u64>,
    pub allow_retire: bool,
    pub now: u64,
    pub restart_seq: u8,
}

impl Cluster {
    pub fn new(cfgs: Vec<Config>, start_live: &[bool], seed: [u8; 32], faults: NetFaults) -> Self {
        let n = cfgs.len();
        let wire = WireCtx {
            cluster_id: cfgs[0].wire_cluster_id(),
            max_message_bytes: cfgs[0].max_message_bytes,
            max_value_bytes: cfgs[0].max_batch_bytes,
        };
        let mut replicas: Vec<Option<Replica>> = Vec::with_capacity(n);
        for (i, cfg) in cfgs.iter().enumerate() {
            if start_live[i] {
                replicas.push(Some(Replica::bootstrap(cfg.clone(), Timestamp(0)).expect("valid cfg")));
            } else {
                replicas.push(None);
            }
        }
        Self {
            rng: ChaCha20::new(seed),
            wire,
            faults,
            cfgs,
            replicas,
            disks: alloc::vec![Vec::new(); n],
            pending: alloc::vec![VecDeque::new(); n],
            net: Vec::new(),
            cut: BTreeSet::new(),
            retired: BTreeSet::new(),
            retiring: alloc::vec![false; n],
            snapshots: alloc::vec![None; n],
            pending_snaps: VecDeque::new(),
            auto_compact_every: None,
            allow_retire: true,
            now: 0,
            restart_seq: 1,
        }
    }

    pub fn chance(&mut self, per_mille: u32) -> bool {
        self.rng.next_u32() % 1000 < per_mille
    }

    pub fn pick(&mut self, n: usize) -> usize {
        (self.rng.next_u64() % n as u64) as usize
    }

    pub fn seed_bytes(&mut self) -> [u8; 32] {
        next_seed(self.rng.next_u64())
    }

    pub fn start_all(&mut self, hook: &mut dyn TraceHook) {
        hook.on_init(&self.replicas, &self.disks);
        for i in 0..self.replicas.len() {
            if self.replicas[i].is_some() {
                self.drain(i, hook);
            }
        }
    }

    fn enqueue_send(&mut self, from: usize, out: Outbound) {
        let to = out.to.0 as usize;
        if self.cut.contains(&from) != self.cut.contains(&to) {
            return;
        }
        let raw = out.frame.to_bytes();
        let pkt = Packet::decode(&raw, &self.wire).expect("replica sends valid packet");
        if pkt.bodies.len() == 1 {
            let body = pkt.bodies.into_iter().next().expect("1 body");
            if matches!(body, Body::Data { .. }) && self.faults.drop_data_to == Some(to) {
                return;
            }
            if self.chance(self.faults.drop) {
                return;
            }
            if self.chance(self.faults.dup) {
                self.net.push(PendingMsg { from, to, bytes: raw.clone(), body: body.clone() });
            }
            self.net.push(PendingMsg { from, to, bytes: raw, body });
            return;
        }
        for body in pkt.bodies {
            if matches!(body, Body::Data { .. }) && self.faults.drop_data_to == Some(to) {
                continue;
            }
            if self.chance(self.faults.drop) {
                continue;
            }
            let bytes = crate::codec::Message { env: pkt.env, body: body.clone() }.encode();
            if self.chance(self.faults.dup) {
                self.net.push(PendingMsg { from, to, bytes: bytes.clone(), body: body.clone() });
            }
            self.net.push(PendingMsg { from, to, bytes, body });
        }
    }

    fn collect_actions(&mut self, i: usize) -> Vec<Action> {
        let mut actions = Vec::new();
        if let Some(r) = self.replicas[i].as_mut() {
            r.poll_actions(&mut actions);
        }
        for a in &actions {
            match a {
                Action::Send(out) => self.enqueue_send(i, out.clone()),
                Action::Persist { id, records, then, mode } => {
                    self.pending[i].push_back(PendingWrite {
                        id: *id,
                        records: records.clone(),
                        then: then.clone(),
                        replace: mode.is_replace(),
                    });
                }
                Action::Retired { .. } => self.retiring[i] = true,
                Action::SnapshotNeeded { peer, through } => {
                    self.pending_snaps.push_back((i, peer.0 as usize, through.0));
                }
                _ => {}
            }
        }
        actions
    }

    pub fn drain(&mut self, i: usize, hook: &mut dyn TraceHook) {
        let actions = self.collect_actions(i);
        hook.on_post_replica(i, &actions, &self.replicas, &self.disks);
        self.maybe_retire(i, hook);
        self.maybe_compact(i, hook);
        self.process_snapshots(hook);
    }

    fn maybe_retire(&mut self, i: usize, hook: &mut dyn TraceHook) {
        if self.allow_retire && self.retiring[i] && self.pending[i].is_empty() && !self.retired.contains(&i) {
            hook.on_retire(i, &self.replicas);
            self.replicas[i] = None;
            self.retired.insert(i);
            self.retiring[i] = false;
        }
    }

    fn maybe_compact(&mut self, i: usize, hook: &mut dyn TraceHook) {
        let Some(every) = self.auto_compact_every else { return };
        if !self.pending[i].is_empty() {
            return;
        }
        let Some(r) = self.replicas[i].as_ref() else { return };
        let emitted = r.emitted_index();
        let last = self.snapshots[i].as_ref().map_or(0, |s| s.through + 1);
        if emitted < last + every {
            return;
        }
        let through = emitted - 1;
        let core_state = r.core_state();
        self.snapshots[i] = Some(SnapInfo { through, core_state: core_state.clone() });
        let r_mut = self.replicas[i].as_mut().expect("checked");
        r_mut.compact(Timestamp(self.now), Slot(through), core_state).expect("valid compact");
        let actions = self.collect_actions(i);
        hook.on_compact(i, emitted, &actions, &self.replicas, &self.disks);
    }

    fn process_snapshots(&mut self, hook: &mut dyn TraceHook) {
        while let Some((i, peer, through)) = self.pending_snaps.pop_front() {
            let Some(snap) = self.snapshots[peer].clone() else { continue };
            if snap.through < through {
                continue;
            }
            let Some(r) = self.replicas[i].as_mut() else { continue };
            if r.install_snapshot(Timestamp(self.now), Slot(snap.through), snap.core_state.clone())
                .unwrap_or(false)
            {
                self.snapshots[i] = Some(snap);
                let actions = self.collect_actions(i);
                hook.on_compacted(i, peer, through, &actions, &self.replicas, &self.disks);
            }
        }
    }

    pub fn read_barrier(&mut self, i: usize, hook: &mut dyn TraceHook) -> Result<ProposalId, crate::Error> {
        let Some(r) = self.replicas[i].as_mut() else {
            return Err(crate::Error::Fenced);
        };
        let id = r.read_barrier(Timestamp(self.now))?;
        hook.on_read_requested(i, id, &self.replicas);
        self.drain(i, hook);
        Ok(id)
    }

    pub fn compact_to(&mut self, i: usize, through: u64, hook: &mut dyn TraceHook) {
        if !self.pending[i].is_empty() {
            return;
        }
        let Some(r) = self.replicas[i].as_ref() else { return };
        let next = through + 1;
        if through < r.log_state.floor() || next != r.emitted_index() {
            return;
        }
        let core_state = r.core_state();
        self.snapshots[i] = Some(SnapInfo { through, core_state: core_state.clone() });
        let r_mut = self.replicas[i].as_mut().expect("checked");
        r_mut.compact(Timestamp(self.now), Slot(through), core_state).expect("valid compact");
        let actions = self.collect_actions(i);
        hook.on_compact(i, next, &actions, &self.replicas, &self.disks);
    }

    pub fn propose(
        &mut self,
        i: usize,
        payload: Bytes,
        hook: &mut dyn TraceHook,
    ) -> Result<(), crate::Error> {
        let Some(r) = self.replicas[i].as_mut() else { return Ok(()) };
        r.propose(Timestamp(self.now), payload)?;
        self.drain(i, hook);
        Ok(())
    }

    pub fn propose_reconfiguration(
        &mut self,
        i: usize,
        members: Vec<NodeId>,
        order: Vec<NodeId>,
        hook: &mut dyn TraceHook,
    ) -> Result<(), crate::Error> {
        let Some(r) = self.replicas[i].as_mut() else { return Ok(()) };
        r.propose_reconfiguration(Timestamp(self.now), members, order)?;
        self.drain(i, hook);
        Ok(())
    }

    pub fn propose_leader_order(
        &mut self,
        i: usize,
        order: Vec<NodeId>,
        hook: &mut dyn TraceHook,
    ) -> Result<(), crate::Error> {
        let Some(r) = self.replicas[i].as_mut() else { return Ok(()) };
        r.propose_leader_order(Timestamp(self.now), order)?;
        self.drain(i, hook);
        Ok(())
    }

    pub fn drop_net_msg(&mut self, idx: usize, hook: &mut dyn TraceHook) {
        let msg = self.net.swap_remove(idx);
        hook.on_drop_net(msg.from, msg.to, &msg.body);
    }

    pub fn deliver_one(&mut self, idx: usize, hook: &mut dyn TraceHook) {
        let msg = self.net.swap_remove(idx);
        if self.replicas[msg.to].is_none() || self.retired.contains(&msg.to) {
            return;
        }
        hook.on_pre_deliver(msg.from, msg.to, &msg.body, &self.replicas);
        let r = self.replicas[msg.to].as_mut().expect("checked");
        r.handle(Timestamp(self.now), Input::Message(msg.bytes)).expect("handle message");
        self.drain(msg.to, hook);
    }

    pub fn persist_one(&mut self, i: usize, hook: &mut dyn TraceHook) {
        let Some(w) = self.pending[i].pop_front() else { return };
        if self.replicas[i].is_none() || self.retired.contains(&i) {
            return;
        }
        if w.replace {
            self.disks[i] = w.records.iter().map(Frame::to_bytes).collect();
        } else {
            self.disks[i].extend(w.records.iter().map(Frame::to_bytes));
        }
        hook.on_pre_persist(i, &w.records, w.replace, &self.disks[i], &self.replicas);
        for out in w.then {
            self.enqueue_send(i, out);
        }
        let r = self.replicas[i].as_mut().expect("checked");
        r.handle(Timestamp(self.now), Input::Persisted(w.id)).expect("handle persisted");
        let actions = self.collect_actions(i);
        hook.on_post_persist(i, &actions, &self.replicas, &self.disks);
        self.maybe_retire(i, hook);
        self.maybe_compact(i, hook);
        self.process_snapshots(hook);
    }

    pub fn tick_node(&mut self, i: usize, hook: &mut dyn TraceHook) {
        let Some(r) = self.replicas[i].as_mut() else { return };
        r.handle_timeout(Timestamp(self.now)).expect("handle timeout");
        self.drain(i, hook);
    }

    pub fn advance_time(&mut self, dt_ms: u64) {
        self.now += dt_ms * MS;
    }

    pub fn crash(&mut self, i: usize, allow_torn: bool, hook: &mut dyn TraceHook) {
        if self.replicas[i].is_none() || self.retired.contains(&i) {
            return;
        }
        self.replicas[i] = None;
        self.retiring[i] = false;
        let pending = core::mem::take(&mut self.pending[i]);
        let mut torn = false;
        if allow_torn && let Some(first) = pending.into_iter().next() {
            if first.replace {
                if self.chance(500) {
                    self.disks[i] = first.records.into_iter().map(Frame::into_bytes).collect();
                    torn = true;
                }
            } else {
                let keep = self.pick(first.records.len() + 1);
                if keep > 0 {
                    self.disks[i].extend(first.records.into_iter().take(keep).map(Frame::into_bytes));
                    torn = true;
                }
            }
        }
        hook.on_crash(i, torn, &self.disks[i], &self.replicas);
    }

    pub fn restart(&mut self, i: usize, hook: &mut dyn TraceHook) {
        if self.replicas[i].is_some() || self.retired.contains(&i) {
            return;
        }
        let mut cfg = self.cfgs[i].clone();
        cfg.seed = self.seed_bytes();
        self.restart_seq = self.restart_seq.wrapping_add(1);
        let r = Replica::new(cfg, self.disks[i].clone(), Timestamp(self.now)).expect("restart valid");
        self.replicas[i] = Some(r);
        hook.on_restart(i, &self.replicas, &self.disks);
        self.drain(i, hook);
    }

    pub fn disk_decided_slots(disk: &[Bytes]) -> BTreeSet<u64> {
        let mut out = BTreeSet::new();
        for b in disk {
            match Record::decode(b).expect("valid disk record") {
                Record::Decided { slot, .. } => {
                    out.insert(slot.0);
                }
                Record::Compacted { through, .. } => {
                    out.extend(0..=through.0);
                }
                _ => {}
            }
        }
        out
    }

    pub fn set_text_raw<T: core::fmt::Display>(s: &BTreeSet<T>) -> String {
        let items: Vec<String> = s.iter().map(|x| format!("{x}")).collect();
        format!("{{{}}}", items.join(", "))
    }

    pub fn set_text(s: &BTreeSet<usize>, one_based: bool) -> String {
        let items: Vec<String> =
            s.iter().map(|x| format!("{}", if one_based { x + 1 } else { *x })).collect();
        format!("{{{}}}", items.join(", "))
    }

    pub fn slot_set_text(s: &BTreeSet<u64>) -> String {
        Self::set_text_raw(s)
    }

    pub fn fun_text(items: Vec<String>, base: usize) -> String {
        items.iter().enumerate().map(|(i, x)| format!("{} :> {x}", i + base)).collect::<Vec<_>>().join(" @@ ")
    }
}

pub(super) fn sim_config(id: u32, members: &[u32], seed: [u8; 32]) -> Config {
    let m: Vec<NodeId> = members.iter().copied().map(NodeId).collect();
    let mut cfg = Config::new([7; 16], NodeId(id), m, seed);
    cfg.retransmit_interval = core::time::Duration::from_nanos(30 * MS);
    cfg.hedge_min = core::time::Duration::from_nanos(40 * MS);
    cfg.hedge_max = core::time::Duration::from_nanos(120 * MS);
    cfg
}

pub(super) fn next_seed(i: u64) -> [u8; 32] {
    let mut rng = ChaCha20::new([i as u8; 32]);
    let mut out = [0u8; 32];
    for c in 0..4 {
        out[c * 8..(c + 1) * 8].copy_from_slice(&rng.next_u64().to_le_bytes());
    }
    out
}
