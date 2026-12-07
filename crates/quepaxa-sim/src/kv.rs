//! A toy key-value store over the log, and a linearizability oracle for it.
//!
//! Every invocation and completion gets the next value of one counter as it happens, so
//! real-time order is exact even when several events share a virtual timestamp.
//!
//! Writes carry unique values (`k<key>:<tag>`), so the log gives every write a position
//! and the store at any slot is fully determined. A read (via a read barrier) is
//! linearizable iff the write it returns:
//! 1. was invoked before the read completed,
//! 2. is not older (in log order) than any write to that key completed before the read
//!    was invoked, and
//! 3. is not older than what any read of that key completed before this read was invoked
//!    returned.

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;
use quepaxa::ProposalId;

/// Number of keys; few keys mean much contention.
pub(crate) const KEYS: u64 = 3;

pub(crate) fn key_of(payload: &[u8]) -> u8 {
    payload.get(1).copied().unwrap_or(b'0')
}

pub(crate) fn write_payload(key: u64, tag: &str, min_bytes: usize) -> Bytes {
    let mut out = format!("k{key}:{tag}").into_bytes();
    if min_bytes > out.len() {
        out.resize(min_bytes, b'x');
    }
    Bytes::from(out)
}

struct WriteOp {
    invoked: u64,
    completed: Option<u64>,
}

struct ReadOp {
    key: u8,
    invoked: u64,
    completed: u64,
    value: Option<Bytes>,
}

/// One replica's applied store.
pub(crate) type State = BTreeMap<u8, Bytes>;

#[derive(Default)]
pub(crate) struct Kv {
    writes: HashMap<Bytes, WriteOp>,
    /// Log position (slot, index) of every committed write.
    positions: HashMap<Bytes, (u64, usize)>,
    reads: Vec<ReadOp>,
    /// Per node: barrier id → (key, invoked).
    pending_reads: Vec<HashMap<ProposalId, (u8, u64)>>,
    /// Per node: applied state.
    state: Vec<State>,
    /// Event ordinal: real-time order of invocations and completions.
    clock: u64,
}

impl Kv {
    pub fn new(nodes: usize) -> Self {
        Self {
            pending_reads: vec![HashMap::new(); nodes],
            state: vec![BTreeMap::new(); nodes],
            ..Self::default()
        }
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    pub fn write_invoked(&mut self, payload: Bytes) {
        let at = self.tick();
        self.writes.insert(payload, WriteOp { invoked: at, completed: None });
    }

    pub fn write_completed(&mut self, payload: &Bytes) {
        let at = self.tick();
        if let Some(w) = self.writes.get_mut(payload) {
            w.completed.get_or_insert(at);
        }
    }

    pub fn read_invoked(&mut self, node: usize, id: ProposalId, key: u8) {
        let at = self.tick();
        self.pending_reads[node].insert(id, (key, at));
    }

    pub fn no_pending_reads_on(&self, nodes: impl IntoIterator<Item = usize>) -> bool {
        nodes.into_iter().all(|i| self.pending_reads[i].is_empty())
    }

    /// The node applied every commit up to the barrier's slot: read its state now.
    pub fn read_ready(&mut self, node: usize, id: ProposalId) {
        let now = self.tick();
        if let Some((key, invoked)) = self.pending_reads[node].remove(&id) {
            let value = self.state[node].get(&key).cloned();
            self.reads.push(ReadOp { key, invoked, completed: now, value });
        }
    }

    pub fn read_dropped(&mut self, node: usize, id: ProposalId) {
        self.pending_reads[node].remove(&id);
    }

    /// The node left the cluster: reads pending there will not be answered.
    pub fn abandon_reads(&mut self, node: usize) {
        self.pending_reads[node].clear();
    }

    /// The node restarted: its pending reads are gone and it replays its state.
    pub fn restarted(&mut self, node: usize) {
        self.pending_reads[node].clear();
        self.state[node].clear();
    }

    pub fn first_commit(&mut self, slot: u64, payloads: &[Bytes]) {
        for (i, p) in payloads.iter().enumerate() {
            self.positions.insert(p.clone(), (slot, i));
        }
    }

    pub fn apply(&mut self, node: usize, payloads: &[Bytes]) {
        for p in payloads {
            self.state[node].insert(key_of(p), p.clone());
        }
    }

    pub fn state(&self, node: usize) -> State {
        self.state[node].clone()
    }

    pub fn set_state(&mut self, node: usize, state: State) {
        self.state[node] = state;
    }

    /// Seeds pre-log baseline KV state on `node` (e.g. from a parent group at split time)
    /// and idempotently registers baseline payloads in `writes`/`positions` before `Slot(0)`.
    pub(crate) fn seed_baseline(&mut self, node: usize, state: State) {
        for val in state.values() {
            self.writes.entry(val.clone()).or_insert(WriteOp { invoked: 0, completed: Some(0) });
            self.positions.entry(val.clone()).or_insert((0, 0));
        }
        self.state[node] = state;
    }

    pub fn reads(&self) -> usize {
        self.reads.len()
    }

    fn pos(&self, v: &Option<Bytes>) -> Option<(u64, usize)> {
        v.as_ref().and_then(|v| self.positions.get(v).copied())
    }

    /// Checks every completed read; returns a description of the first violation.
    pub fn check(&self) -> Result<(), String> {
        type Pos = Option<(u64, usize)>;
        type WriteMap<'a> = HashMap<u8, Vec<(u64, Pos, &'a Bytes)>>;
        type ReadMap<'a> = HashMap<u8, Vec<(u64, Pos, &'a Option<Bytes>)>>;
        let mut writes_by_key: WriteMap<'_> = HashMap::new();
        for (p, w) in &self.writes {
            if let Some(c) = w.completed {
                writes_by_key.entry(key_of(p)).or_default().push((c, self.positions.get(p).copied(), p));
            }
        }
        let mut write_max: WriteMap<'_> = HashMap::new();
        for (k, mut list) in writes_by_key {
            list.sort_unstable_by_key(|w| w.0);
            let mut best: Option<(Pos, &Bytes)> = None;
            let mut prefix = Vec::with_capacity(list.len());
            for (c, pos, p) in list {
                if best.as_ref().is_none_or(|(bp, _)| pos > *bp) {
                    best = Some((pos, p));
                }
                let (mp, mp_p) = best.expect("just set");
                prefix.push((c, mp, mp_p));
            }
            write_max.insert(k, prefix);
        }

        let mut reads_by_key: ReadMap<'_> = HashMap::new();
        for r in &self.reads {
            reads_by_key.entry(r.key).or_default().push((r.completed, self.pos(&r.value), &r.value));
        }
        let mut read_max: ReadMap<'_> = HashMap::new();
        for (k, mut list) in reads_by_key {
            list.sort_unstable_by_key(|r| r.0);
            let mut best: Option<(Pos, &Option<Bytes>)> = None;
            let mut prefix = Vec::with_capacity(list.len());
            for (c, pos, v) in list {
                if best.as_ref().is_none_or(|(bp, _)| pos > *bp) {
                    best = Some((pos, v));
                }
                let (mp, mv) = best.expect("just set");
                prefix.push((c, mp, mv));
            }
            read_max.insert(k, prefix);
        }

        for r in &self.reads {
            let seen = self.pos(&r.value);
            if let Some(v) = &r.value {
                let w = &self.writes[v];
                if w.invoked > r.completed {
                    return Err(format!("read of {v:?} completed before the write was invoked"));
                }
            }
            if let Some(ws) = write_max.get(&r.key) {
                let idx = ws.partition_point(|w| w.0 < r.invoked);
                if idx > 0 && ws[idx - 1].1 > seen {
                    let p = ws[idx - 1].2;
                    return Err(format!(
                        "stale read: {:?} returned although {p:?} completed before it",
                        r.value
                    ));
                }
            }
            if let Some(rs) = read_max.get(&r.key) {
                let idx = rs.partition_point(|e| e.0 < r.invoked);
                if idx > 0 && rs[idx - 1].1 > seen {
                    let earlier_val = rs[idx - 1].2;
                    return Err(format!("read went backwards: {:?} after {:?}", r.value, earlier_val));
                }
            }
        }
        Ok(())
    }
}
