use std::collections::{BTreeSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use bytes::Bytes;
use quepaxa::inspect::FastHasher;
use quepaxa::{NodeId, ProposalId, Replica, Timestamp};

use super::{Event, MNode, config};

#[derive(Clone)]
pub(super) struct State {
    pub(super) nodes: Vec<Arc<MNode>>,
    pub(super) touched: u64,
    pub(super) events: VecDeque<Event>,
    pub(super) deviations: u32,
    pub(super) crashes: u32,
    pub(super) isolated: Option<usize>,
    pub(super) directed_cuts: BTreeSet<(usize, usize)>,
    pub(super) asymmetric_partitions: bool,
    pub(super) down: Option<usize>,
    pub(super) inline_batch_bytes: u32,
    pub(super) drop_data_to: Option<usize>,
    pub(super) crash_after_warmup: Option<usize>,
    pub(super) crash_on_parked: Option<usize>,
    pub(super) compact_on_commit: bool,
    pub(super) history: Arc<crate::invariants::History>,
    pub(super) custody: Arc<crate::custody::Custody>,
    pub(super) ledger: Arc<crate::invariants::Ledger>,
    /// Payloads that must eventually commit: client writes, minus those whose replica
    /// crashed before committing them (the client retries those as new payloads).
    pub(super) required: Arc<Vec<Bytes>>,
    /// Replicas still to request a read once a write is acknowledged.
    pub(super) read_at: Vec<usize>,
    pub(super) depth: usize,
    pub(super) slow_disk: Option<usize>,
    pub(super) slow_net: Option<usize>,
    pub(super) later: Vec<usize>,
    pub(super) silenced: Option<usize>,
    pub(super) link_delay: u64,
    /// Writes in `proposals` not yet acknowledged; `later` and `silenced` wait for them.
    pub(super) warmup: BTreeSet<Bytes>,
    /// An entry committed in a deputy's batch (not part of the fingerprint: coverage only).
    pub(super) deputy: bool,
    /// The members of epoch 0 (the other replicas are spares) and every applied epoch.
    pub(super) epochs: crate::invariants::Epochs,
    /// The membership change to make (its members), and the proposal awaiting `Committed`
    /// and where (it is in no `Commit`).
    pub(super) reconfigure: Option<Vec<NodeId>>,
    pub(super) change: Option<(usize, ProposalId)>,
    /// A competing membership change on the same base.
    pub(super) rival: Option<Vec<NodeId>>,
    pub(super) rival_change: Option<(usize, ProposalId)>,
}

impl State {
    pub(super) fn node_mut(&mut self, i: usize) -> &mut MNode {
        debug_assert!(i < 64, "model checker touched bitmask requires < 64 nodes");
        self.touched |= 1u64 << i;
        Arc::make_mut(&mut self.nodes[i])
    }

    pub(super) fn fingerprint(&self) -> u64 {
        debug_assert_eq!(self.touched, 0, "fingerprint read with stale node cache");
        let mut h = FastHasher::default();
        for n in &self.nodes {
            n.node_fp.hash(&mut h);
        }
        (
            &self.events,
            self.slow_disk,
            self.slow_net,
            &self.later,
            self.silenced,
            (self.down, self.crash_on_parked, &self.warmup, &self.epochs, self.change, self.rival_change),
            self.deviations,
            self.crashes,
            (self.isolated, &self.directed_cuts),
            (&*self.ledger, &*self.history, &*self.custody, &*self.required, &self.read_at),
        )
            .hash(&mut h);
        h.finish()
    }

    pub(super) fn isolate(&mut self, node: usize) {
        self.isolated = Some(node);
        self.events.retain(|e| !matches!(e, Event::Deliver { from, to, .. } if *from == node || *to == node));
    }

    pub(super) fn cut_link(&mut self, from_node: usize, to_node: usize) {
        self.directed_cuts.insert((from_node, to_node));
        self.events.retain(
            |e| !matches!(e, Event::Deliver { from, to, .. } if *from == from_node && *to == to_node),
        );
    }

    pub(super) fn kill_node(&mut self, node: usize) {
        self.isolated = None;
        self.down = Some(node);
        Arc::make_mut(&mut self.history).forget(&self.epochs, node);
        self.events.retain(|e| {
            !matches!(e, Event::Deliver { from, to, .. } if *from == node || *to == node)
                && !matches!(e, Event::Persisted { node: n, .. } if *n == node)
        });
    }

    pub(super) fn pad_payload(&self, mut payload: Bytes) -> Bytes {
        if self.inline_batch_bytes < u32::MAX {
            let min = self.inline_batch_bytes as usize + 64;
            if payload.len() < min {
                let mut v = payload.to_vec();
                v.resize(min, b'x');
                payload = Bytes::from(v);
            }
        }
        payload
    }

    /// Proposes a client write at `i`.
    pub(super) fn propose(&mut self, i: usize, payload: Bytes) -> Result<(), String> {
        let payload = self.pad_payload(payload);
        let n = self.node_mut(i);
        let id = n.replica.propose(Timestamp(n.now), payload.clone()).map_err(|e| e.to_string())?;
        n.proposed.insert(id, payload.clone());
        Arc::make_mut(&mut self.ledger).proposed(payload.clone());
        Arc::make_mut(&mut self.required).push(payload);
        self.drain(i)
    }

    pub(super) fn crash(&mut self, node: usize, keep: usize) -> Result<(), String> {
        self.crashes -= 1;
        Arc::make_mut(&mut self.history).forget(&self.epochs, node);
        let mut first = true;
        let mut kept = Vec::new();
        let mut replaced = None;
        self.events.retain(|e| match e {
            Event::Persisted { node: n, data, .. } if *n == node => {
                if first {
                    first = false;
                    if data.replace {
                        replaced = (keep == 1).then(|| data.records.clone());
                    } else {
                        kept = data.records[..keep].to_vec();
                    }
                }
                false
            }
            _ => true,
        });
        let total = self.epochs.initial.len();
        let durable = {
            let n = self.node_mut(node);
            if let Some(records) = replaced {
                n.durable = records;
                n.sync_durable_fp(None);
                (true, n.durable.clone())
            } else {
                let prev = n.durable.len();
                n.durable.extend(kept);
                n.sync_durable_fp(Some(prev));
                (false, n.durable[prev..].to_vec())
            }
        };
        if durable.0 {
            Arc::make_mut(&mut self.custody).on_replace(node, &durable.1)?;
        } else {
            Arc::make_mut(&mut self.custody).on_append(node, &durable.1)?;
        }
        let inline_batch_bytes = self.inline_batch_bytes;
        let rechange = self.change.take_if(|(at, _)| *at == node).is_some();
        self.rival_change.take_if(|(at, _)| *at == node);
        let (starts, lost) = {
            let n = self.node_mut(node);
            n.starts += 1;
            n.next_commit = 0;
            // Its clients' reads are lost with it.
            n.reads.clear();
            // The client retries exactly the writes it never saw acknowledged.
            let acked = std::mem::take(&mut n.acked);
            let lost: Vec<Bytes> = std::mem::take(&mut n.proposed)
                .into_iter()
                .filter(|(id, _)| !acked.contains(id))
                .map(|(_, p)| p)
                .collect();
            let rcfg = config(total, node, n.starts, inline_batch_bytes);
            n.replica = if n.durable.is_empty() {
                Replica::bootstrap(rcfg, Timestamp(n.now))
            } else {
                Replica::new(rcfg, n.durable.clone(), Timestamp(n.now))
            }
            .map_err(|e| e.to_string())?;
            (n.starts, lost)
        };
        self.drain(node)?;
        // The operator proposes the change again unless the replica still has it pending.
        if rechange {
            let members = self.reconfigure.clone().expect("a change was proposed");
            let n = self.node_mut(node);
            match n.replica.propose_reconfiguration(Timestamp(n.now), members.clone(), members) {
                Ok(id) => self.change = Some((node, id)),
                Err(quepaxa::Error::ReconfigurationPending) => {}
                Err(e) => return Err(e.to_string()),
            }
            self.drain(node)?;
        }
        // The client retries writes whose outcome it never learned, as new payloads.
        for p in lost {
            Arc::make_mut(&mut self.required).retain(|r| *r != p);
            let retry = Bytes::from(format!("{}/retry{starts}", String::from_utf8_lossy(&p)));
            if self.warmup.remove(&p) {
                self.warmup.insert(retry.clone());
            }
            self.propose(node, retry)?;
        }
        Ok(())
    }

    /// Checks protocol invariants on touched replicas, refreshes cached fingerprints,
    /// and verifies content custody.
    pub(super) fn observe(&mut self) -> Result<(), String> {
        let mut mask = core::mem::take(&mut self.touched);
        while mask != 0 {
            let i = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            Arc::make_mut(&mut self.nodes[i]).refresh_fp();
            if self.down != Some(i) {
                let n = &self.nodes[i];
                crate::invariants::check_replica(&n.replica)?;
                crate::invariants::History::observe_replica_cow(
                    &mut self.history,
                    &self.epochs,
                    i,
                    &n.replica,
                    || {
                        self.nodes
                            .iter()
                            .enumerate()
                            .filter(|(j, _)| self.down != Some(*j))
                            .map(|(j, m)| (j, &m.replica))
                            .collect()
                    },
                )?;
            }
        }
        if self.custody.needs_check(&self.epochs, self.history.decided()) {
            Arc::make_mut(&mut self.custody).check_decided(&self.epochs, self.history.decided())?;
        }
        Ok(())
    }

    pub(super) fn refresh_all_fps(&mut self) {
        let mut mask = core::mem::take(&mut self.touched);
        while mask != 0 {
            let i = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            Arc::make_mut(&mut self.nodes[i]).refresh_fp();
        }
    }

    /// Every client write committed somewhere and acknowledged to its client, every read
    /// issued and finished, and the membership change in effect and acknowledged, with
    /// every live replica's emitted prefix caught up to its decided prefix.
    pub(super) fn served(&self) -> bool {
        self.required.iter().all(|p| self.ledger.is_committed(p))
            && self.later.is_empty()
            && self.read_at.is_empty()
            && self.nodes.iter().enumerate().filter(|(i, _)| self.down != Some(*i)).all(|(_, n)| {
                n.reads.is_empty()
                    && n.proposed.keys().all(|id| n.acked.contains(id))
                    && n.replica.emitted_index() == n.replica.commit_index()
            })
            && self.change.is_none()
            && self.rival_change.is_none()
            && (self.reconfigure.is_none() || !self.epochs.applied.is_empty())
    }

    /// The members of the latest applied epoch (none before the first change).
    pub(super) fn in_force(&self) -> Vec<usize> {
        self.epochs.applied.values().next_back().map(|(_, m)| m.clone()).unwrap_or_default()
    }

    pub(super) fn complete(&self) -> bool {
        self.served()
            && self
                .nodes
                .iter()
                .enumerate()
                .filter(|(i, _)| self.down != Some(*i))
                .all(|(_, n)| n.next_commit as usize == self.ledger.slots())
    }
}

/// Test-only probe over internal [`State`] for fingerprint sensitivity checks.
#[doc(hidden)]
pub struct ModelProbe(State);

impl std::fmt::Debug for ModelProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelProbe").field("depth", &self.0.depth).finish_non_exhaustive()
    }
}

#[doc(hidden)]
impl ModelProbe {
    /// Initializes a probe state from `cfg`.
    ///
    /// # Errors
    ///
    /// Returns an error if initial replica setup fails.
    pub fn new(cfg: &super::ModelConfig) -> Result<Self, String> {
        super::initial(cfg).map(Self)
    }

    /// Current state fingerprint.
    #[must_use]
    pub fn fingerprint(&self) -> u64 {
        self.0.fingerprint()
    }

    /// Updates `node`'s cached snapshot metadata and refreshes its fingerprint.
    pub fn set_snapshot(&mut self, node: usize, snap: Option<(u64, Bytes)>) {
        self.0.node_mut(node).snapshot = snap;
        self.0.refresh_all_fps();
    }

    /// Updates `node`'s `installed_snapshot` flag and refreshes its fingerprint.
    pub fn set_installed_snapshot(&mut self, node: usize, installed: bool) {
        self.0.node_mut(node).installed_snapshot = installed;
        self.0.refresh_all_fps();
    }

    /// Applies the first queued `Persisted` record batch directly to `custody` without mutating
    /// replica state or the event queue.
    ///
    /// # Errors
    ///
    /// Returns an error if G6a custody fails on the queued records.
    pub fn apply_queued_persist_to_custody(&mut self) -> Result<bool, String> {
        let Some((node, records)) = self.0.events.iter().find_map(|e| match e {
            Event::Persisted { node, data, .. } if !data.records.is_empty() => {
                Some((*node, data.records.clone()))
            }
            _ => None,
        }) else {
            return Ok(false);
        };
        Arc::make_mut(&mut self.0.custody).on_append(node, &records)?;
        Ok(true)
    }

    /// Appends a required client payload without modifying nodes or ledger.
    pub fn push_required(&mut self, payload: Bytes) {
        Arc::make_mut(&mut self.0.required).push(payload);
    }
}
