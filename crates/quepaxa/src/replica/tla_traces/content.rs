//! `Content.tla` trace recorder and TLA+ rendering.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use bytes::Bytes;

use super::{Cluster, TraceHook};
use crate::api::Action;
use crate::batch::{self, DataId};
use crate::codec::Body;
use crate::durable::Record;
use crate::replica::Replica;

#[derive(Clone)]
pub(super) enum ContentEvent {
    Init,
    Create { b: usize, to: BTreeSet<usize> },
    Fetch { r: usize, q: usize, b: usize },
    Compacted { r: usize, q: usize, s: u64 },
    Propose { p: usize, s: u64, v: BTreeSet<usize> },
    Record { r: usize, s: u64, v: BTreeSet<usize> },
    Decide { s: u64, v: BTreeSet<usize> },
    Learn { r: usize, s: u64, wrote: BTreeSet<usize> },
    WakeData { r: usize, b: usize },
    Evict { r: usize, b: usize },
    Compact { r: usize, k: u64 },
    Checkpoint { r: usize, ddata: BTreeSet<usize> },
    Crash { r: usize },
    Stop { r: usize },
}

#[derive(Clone)]
pub(super) struct ContentEntry {
    event: ContentEvent,
    created: BTreeSet<usize>,
    data: Vec<BTreeSet<usize>>,
    ddata: Vec<BTreeSet<usize>>,
    prop: Vec<BTreeMap<u64, BTreeSet<usize>>>,
    reg: Vec<BTreeMap<u64, BTreeSet<usize>>>,
    decided: BTreeMap<u64, BTreeSet<usize>>,
    known: Vec<BTreeSet<u64>>,
    floor: Vec<u64>,
    down: BTreeSet<usize>,
    crashes: u64,
}

pub(super) struct ContentTracker {
    pub(super) n_nodes: usize,
    pub(super) batch_ids: BTreeMap<DataId, usize>,
    pub(super) batch_origins: Vec<usize>,
    pub(super) created: BTreeSet<usize>,
    pub(super) data: Vec<BTreeSet<usize>>,
    pub(super) ddata: Vec<BTreeSet<usize>>,
    pub(super) prop: Vec<BTreeMap<u64, BTreeSet<usize>>>,
    pub(super) reg: Vec<BTreeMap<u64, BTreeSet<usize>>>,
    pub(super) decided: BTreeMap<u64, BTreeSet<usize>>,
    pub(super) known: Vec<BTreeSet<u64>>,
    pub(super) floor: Vec<u64>,
    pub(super) down: BTreeSet<usize>,
    pub(super) crashes: u64,
    last_sender: Option<usize>,
    pub(super) entries: Vec<ContentEntry>,
}

impl ContentTracker {
    pub(super) fn new(n_nodes: usize) -> Self {
        Self {
            n_nodes,
            batch_ids: BTreeMap::new(),
            batch_origins: Vec::new(),
            created: BTreeSet::new(),
            data: alloc::vec![BTreeSet::new(); n_nodes],
            ddata: alloc::vec![BTreeSet::new(); n_nodes],
            prop: alloc::vec![BTreeMap::new(); n_nodes],
            reg: alloc::vec![BTreeMap::new(); n_nodes],
            decided: BTreeMap::new(),
            known: alloc::vec![BTreeSet::new(); n_nodes],
            floor: alloc::vec![0; n_nodes],
            down: BTreeSet::new(),
            crashes: 0,
            last_sender: None,
            entries: Vec::new(),
        }
    }

    fn intern(&mut self, id: DataId) -> usize {
        if let Some(&n) = self.batch_ids.get(&id) {
            return n;
        }
        let n = self.batch_origins.len() + 1;
        self.batch_ids.insert(id, n);
        self.batch_origins.push(id.origin.0 as usize + 1);
        n
    }

    fn refs_of(&mut self, value: &Bytes) -> BTreeSet<usize> {
        batch::refs(value).into_iter().map(|r| self.intern(r.id)).collect()
    }

    pub(super) fn push(&mut self, event: ContentEvent) {
        self.entries.push(ContentEntry {
            event,
            created: self.created.clone(),
            data: self.data.clone(),
            ddata: self.ddata.clone(),
            prop: self.prop.clone(),
            reg: self.reg.clone(),
            decided: self.decided.clone(),
            known: self.known.clone(),
            floor: self.floor.clone(),
            down: self.down.clone(),
            crashes: self.crashes,
        });
    }

    fn sync_replica_mem(&mut self, node: usize, r: &Replica) {
        let held: BTreeSet<usize> = r.custody.held_ids().map(|id| self.intern(id)).collect();
        let added: Vec<usize> = held.difference(&self.data[node]).copied().collect();
        for b in added {
            self.data[node].insert(b);
            if !self.created.contains(&b) && self.batch_origins[b - 1] == node + 1 {
                self.created.insert(b);
                self.push(ContentEvent::Create { b, to: BTreeSet::new() });
            } else {
                let q = self.last_sender.unwrap_or_else(|| self.batch_origins[b - 1] - 1);
                let q = if q == node { (node + 1) % self.n_nodes } else { q };
                self.push(ContentEvent::Fetch { r: node, q, b });
            }
        }
        let proposers: Vec<(u64, BTreeSet<usize>)> = r
            .proposers
            .iter()
            .filter(|(_, a)| !a.is_waiting_content())
            .map(|(s, a)| (s.0, self.refs_of(&a.prop.working().value)))
            .filter(|(_, v)| !v.is_empty())
            .collect();
        for (s, v) in proposers {
            if let alloc::collections::btree_map::Entry::Vacant(e) = self.prop[node].entry(s) {
                e.insert(v.clone());
                self.push(ContentEvent::Propose { p: node, s, v });
            }
        }
        let log_entries: Vec<(u64, BTreeSet<usize>)> = r
            .log_state
            .log_entries()
            .map(|(s, p)| (s.0, self.refs_of(&p.value)))
            .filter(|(_, v)| !v.is_empty())
            .collect();
        for (s, v) in log_entries {
            if let alloc::collections::btree_map::Entry::Vacant(e) = self.decided.entry(s) {
                e.insert(v.clone());
                self.push(ContentEvent::Decide { s, v });
            }
        }
        let evicted: Vec<usize> = self.data[node].difference(&held).copied().collect();
        for b in evicted {
            self.data[node].remove(&b);
            self.ddata[node].remove(&b);
            self.push(ContentEvent::Evict { r: node, b });
        }
    }

    fn apply_records(&mut self, node: usize, records: &[crate::frame::Frame], replace: bool, disk: &[Bytes]) {
        if replace {
            let mut new_ddata = BTreeSet::new();
            for bytes in disk {
                if let Ok(Record::Data { id, .. }) = Record::decode(bytes) {
                    new_ddata.insert(self.intern(id));
                }
            }
            if new_ddata != self.ddata[node] {
                self.ddata[node] = new_ddata.clone();
                self.push(ContentEvent::Checkpoint { r: node, ddata: new_ddata });
            }
            return;
        }
        let mut staged_data = BTreeSet::new();
        for frame in records {
            let Ok(rec) = Record::decode(&frame.to_bytes()) else { continue };
            match rec {
                Record::Data { id, .. } => {
                    staged_data.insert(self.intern(id));
                }
                Record::Recorder { slot, reg } => {
                    let mut v = BTreeSet::new();
                    for p in [&reg.first, &reg.agg, &reg.prev_agg].into_iter().flatten() {
                        v.extend(self.refs_of(&p.value));
                    }
                    if v.is_empty() || self.reg[node].contains_key(&slot.0) {
                        continue;
                    }
                    let mut ready = BTreeSet::new();
                    for &b in &v {
                        if staged_data.remove(&b) || self.ddata[node].contains(&b) {
                            ready.insert(b);
                        }
                    }
                    self.ddata[node].extend(&ready);
                    self.reg[node].insert(slot.0, v.clone());
                    self.push(ContentEvent::Record { r: node, s: slot.0, v });
                }
                Record::Decided { slot, proposal } => {
                    let v = self.refs_of(&proposal.value);
                    let mut wrote = BTreeSet::new();
                    for b in &v {
                        if staged_data.remove(b) && !self.ddata[node].contains(b) {
                            wrote.insert(*b);
                        }
                    }
                    if !self.known[node].contains(&slot.0) {
                        self.known[node].insert(slot.0);
                        self.reg[node].remove(&slot.0);
                        self.prop[node].remove(&slot.0);
                        self.ddata[node].extend(&wrote);
                        self.push(ContentEvent::Learn { r: node, s: slot.0, wrote });
                    }
                }
                _ => {}
            }
        }
        for b in staged_data {
            if !self.ddata[node].contains(&b) {
                self.ddata[node].insert(b);
                self.push(ContentEvent::WakeData { r: node, b });
            }
        }
    }

    pub(super) fn render(&self, max_crash: u64, max_stop: u64) -> String {
        let n_batches = self.batch_origins.len().max(1);
        let mut max_slot = self.decided.keys().copied().max().unwrap_or(0);
        for e in &self.entries {
            max_slot = max_slot.max(e.decided.keys().copied().max().unwrap_or(0));
            for m in e.prop.iter().chain(e.reg.iter()) {
                max_slot = max_slot.max(m.keys().copied().max().unwrap_or(0));
            }
            for k in &e.known {
                max_slot = max_slot.max(k.iter().copied().max().unwrap_or(0));
            }
            for &f in &e.floor {
                if f > 0 {
                    max_slot = max_slot.max(f - 1);
                }
            }
        }
        let n_slots = max_slot + 1;
        let mut slot_vals: Vec<BTreeSet<BTreeSet<usize>>> = alloc::vec![BTreeSet::new(); n_slots as usize];
        for entry in &self.entries {
            for (s, v) in &entry.decided {
                if !v.is_empty() {
                    slot_vals[*s as usize].insert(v.clone());
                }
            }
            for pmap in &entry.prop {
                for (s, v) in pmap {
                    if !v.is_empty() {
                        slot_vals[*s as usize].insert(v.clone());
                    }
                }
            }
        }
        let origins: Vec<String> = if self.batch_origins.is_empty() {
            alloc::vec![String::from("1")]
        } else {
            self.batch_origins.iter().map(|o| format!("{o}")).collect()
        };
        let vals_items: Vec<String> = slot_vals
            .iter()
            .map(|vs| {
                if vs.is_empty() {
                    String::from("{{1}}")
                } else {
                    let s: Vec<String> = vs.iter().map(Cluster::set_text_raw).collect();
                    format!("{{{}}}", s.join(", "))
                }
            })
            .collect();
        let lines: Vec<String> = self.entries.iter().map(render_entry).collect();
        format!(
            "---- MODULE TraceData ----\n\
             \\* Generated by replica::tla_traces::content; see ContentTrace.tla.\n\
             EXTENDS Integers, FiniteSets, TLC\n\
             TReplicas == 1..{}\n\
             TBatches == 1..{n_batches}\n\
             TOriginOf == ({})\n\
             TProposers == 1..{}\n\
             TNS == {n_slots}\n\
             TVals == ({})\n\
             TMaxCrash == {max_crash}\n\
             TMaxStop == {max_stop}\n\
             SMap(f, d) == [s \\in 0..TNS-1 |-> IF s \\in DOMAIN f THEN f[s] ELSE d]\n\
             Trace == <<\n  {}\n>>\n\
             ====\n",
            self.n_nodes,
            Cluster::fun_text(origins, 1),
            self.n_nodes,
            Cluster::fun_text(vals_items, 0),
            lines.join(",\n  "),
        )
    }
}

fn render_slot_map(m: &BTreeMap<u64, BTreeSet<usize>>) -> String {
    if m.is_empty() {
        String::from("SMap([x \\in {} |-> 0], {})")
    } else {
        let items: Vec<String> =
            m.iter().map(|(s, v)| format!("{s} :> {}", Cluster::set_text_raw(v))).collect();
        format!("SMap(({}), {{}})", items.join(" @@ "))
    }
}

fn render_entry(e: &ContentEntry) -> String {
    let ev = match &e.event {
        ContentEvent::Init => String::from("[kind |-> \"init\"]"),
        ContentEvent::Create { b, to } => {
            format!("[kind |-> \"create\", b |-> {b}, to |-> {}]", Cluster::set_text(to, true))
        }
        ContentEvent::Fetch { r, q, b } => {
            format!("[kind |-> \"fetch\", r |-> {}, q |-> {}, b |-> {b}]", r + 1, q + 1)
        }
        ContentEvent::Compacted { r, q, s } => {
            format!("[kind |-> \"compacted\", r |-> {}, q |-> {}, s |-> {s}]", r + 1, q + 1)
        }
        ContentEvent::Propose { p, s, v } => {
            format!("[kind |-> \"propose\", p |-> {}, s |-> {s}, v |-> {}]", p + 1, Cluster::set_text_raw(v))
        }
        ContentEvent::Record { r, s, v } => {
            format!("[kind |-> \"record\", r |-> {}, s |-> {s}, v |-> {}]", r + 1, Cluster::set_text_raw(v))
        }
        ContentEvent::Decide { s, v } => {
            format!("[kind |-> \"decide\", s |-> {s}, v |-> {}]", Cluster::set_text_raw(v))
        }
        ContentEvent::Learn { r, s, wrote } => format!(
            "[kind |-> \"learn\", r |-> {}, s |-> {s}, wrote |-> {}]",
            r + 1,
            Cluster::set_text_raw(wrote)
        ),
        ContentEvent::WakeData { r, b } => format!("[kind |-> \"wake_data\", r |-> {}, b |-> {b}]", r + 1),
        ContentEvent::Evict { r, b } => format!("[kind |-> \"evict\", r |-> {}, b |-> {b}]", r + 1),
        ContentEvent::Compact { r, k } => format!("[kind |-> \"compact\", r |-> {}, k |-> {k}]", r + 1),
        ContentEvent::Checkpoint { r, ddata } => {
            format!("[kind |-> \"checkpoint\", r |-> {}, ddata |-> {}]", r + 1, Cluster::set_text_raw(ddata))
        }
        ContentEvent::Crash { r } => format!("[kind |-> \"crash\", r |-> {}]", r + 1),
        ContentEvent::Stop { r } => format!("[kind |-> \"stop\", r |-> {}]", r + 1),
    };
    let data: Vec<String> = e.data.iter().map(Cluster::set_text_raw).collect();
    let ddata: Vec<String> = e.ddata.iter().map(Cluster::set_text_raw).collect();
    let prop: Vec<String> = e.prop.iter().map(render_slot_map).collect();
    let reg: Vec<String> = e.reg.iter().map(render_slot_map).collect();
    let known: Vec<String> = e.known.iter().map(Cluster::slot_set_text).collect();
    let floor: Vec<String> = e.floor.iter().map(|f| format!("{f}")).collect();
    format!(
        "[event |-> {ev}, state |-> [created |-> {}, data |-> ({}), ddata |-> ({}), prop |-> ({}), reg |-> ({}), decided |-> {}, known |-> ({}), floor |-> ({}), down |-> {}, crashes |-> {}]]",
        Cluster::set_text_raw(&e.created),
        Cluster::fun_text(data, 1),
        Cluster::fun_text(ddata, 1),
        Cluster::fun_text(prop, 1),
        Cluster::fun_text(reg, 1),
        render_slot_map(&e.decided),
        Cluster::fun_text(known, 1),
        Cluster::fun_text(floor, 1),
        Cluster::set_text(&e.down, true),
        e.crashes,
    )
}

impl TraceHook for ContentTracker {
    fn on_init(&mut self, _replicas: &[Option<Replica>], _disks: &[Vec<Bytes>]) {
        self.push(ContentEvent::Init);
    }

    fn on_pre_deliver(&mut self, from: usize, _to: usize, body: &Body, _replicas: &[Option<Replica>]) {
        self.last_sender =
            if matches!(body, Body::Data { .. } | Body::Entries { .. }) { Some(from) } else { None };
    }

    fn on_post_replica(
        &mut self,
        node: usize,
        _actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        if let Some(r) = replicas[node].as_ref() {
            self.sync_replica_mem(node, r);
        }
        self.last_sender = None;
    }

    fn on_pre_persist(
        &mut self,
        node: usize,
        records: &[crate::frame::Frame],
        replace: bool,
        disk: &[Bytes],
        _replicas: &[Option<Replica>],
    ) {
        self.apply_records(node, records, replace, disk);
    }

    fn on_post_persist(
        &mut self,
        node: usize,
        _actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        if let Some(r) = replicas[node].as_ref() {
            self.sync_replica_mem(node, r);
        }
    }

    fn on_compact(
        &mut self,
        node: usize,
        k: u64,
        _actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        if k > self.floor[node] {
            self.floor[node] = k;
            self.reg[node].retain(|&s, _| s >= k);
            self.push(ContentEvent::Compact { r: node, k });
        }
        if let Some(r) = replicas[node].as_ref() {
            self.sync_replica_mem(node, r);
        }
    }

    fn on_compacted(
        &mut self,
        node: usize,
        from: usize,
        _through: u64,
        _actions: &[Action],
        replicas: &[Option<Replica>],
        _disks: &[Vec<Bytes>],
    ) {
        let Some(r) = replicas[node].as_ref() else { return };
        let new_floor = r.log_state.floor();
        if new_floor <= self.floor[node] {
            return;
        }
        let s = self.known[node]
            .iter()
            .copied()
            .find(|&s| {
                s >= self.floor[node]
                    && s < new_floor
                    && self.decided.get(&s).is_some_and(|v| !v.is_subset(&self.data[node]))
            })
            .expect("compacted slot missing content");
        self.floor[node] = new_floor;
        self.reg[node].retain(|&t, _| t >= new_floor);
        self.prop[node].retain(|&t, _| t >= new_floor);
        self.push(ContentEvent::Compacted { r: node, q: from, s });
        self.sync_replica_mem(node, r);
    }

    fn on_crash(&mut self, node: usize, _torn: bool, _disk: &[Bytes], _replicas: &[Option<Replica>]) {
        self.crashes += 1;
        self.data[node] = self.ddata[node].clone();
        self.prop[node].clear();
        self.push(ContentEvent::Crash { r: node });
    }

    fn on_restart(&mut self, node: usize, replicas: &[Option<Replica>], _disks: &[Vec<Bytes>]) {
        if let Some(r) = replicas[node].as_ref() {
            self.sync_replica_mem(node, r);
        }
    }
}
