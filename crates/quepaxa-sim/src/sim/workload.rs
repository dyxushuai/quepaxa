use quepaxa::{NodeId, Timestamp};

use super::{Event, SimState};
use crate::kv;
use crate::sim_core::{Clock, MS};

impl SimState {
    /// A random member of the latest membership.
    pub(super) fn member(&mut self) -> usize {
        self.members[self.rng.below(self.members.len() as u64) as usize]
    }

    pub(super) fn track_leader(&mut self, now: u64) {
        let leader = self
            .members
            .iter()
            .find_map(|&m| self.nodes[m].replica.as_ref())
            .map(|r| r.members()[0].id.0 as usize);
        let Some(leader) = leader else { return };
        if self.report.leader_timeline.last().is_none_or(|&(_, l)| l != leader) {
            self.report.leader_timeline.push((now / MS, leader));
        }
    }

    /// Where a client writes: a random member, weighted by `write_weights` when set.
    pub(super) fn writer(&mut self, now: u64) -> usize {
        let Some(steps) = &self.cfg.write_weights else { return self.member() };
        let weights = match steps.iter().rev().find(|(at, _)| now >= at * MS) {
            Some((_, w)) => w.clone(),
            None => return self.member(),
        };
        let live: Vec<(usize, u64)> = self
            .members
            .iter()
            .map(|&m| (m, u64::from(weights.get(m).copied().unwrap_or(0))))
            .filter(|(_, w)| *w > 0)
            .collect();
        let total: u64 = live.iter().map(|(_, w)| w).sum();
        if total == 0 {
            return self.member();
        }
        let mut pick = self.rng.below(total);
        for (m, w) in live {
            if pick < w {
                return m;
            }
            pick -= w;
        }
        unreachable!("pick < total")
    }

    /// Where a client reads: usually a member, sometimes any live replica.
    pub(super) fn reader(&mut self) -> usize {
        if self.rng.below(4) > 0 {
            return self.member();
        }
        let live: Vec<usize> = (0..self.nodes.len()).filter(|&i| self.nodes[i].replica.is_some()).collect();
        if live.is_empty() {
            return self.member();
        }
        live[self.rng.below(live.len() as u64) as usize]
    }

    /// Proposes replicas drawn from everyone, or a new leader order for the members in force.
    pub(super) fn reconfigure(&mut self, clock: &mut Clock<Event>) -> Result<(), String> {
        if self.rng.below(3) == 0 {
            return self.shuffle_order(clock);
        }
        let mut pool: Vec<usize> = (0..self.cfg.nodes + self.cfg.spares).collect();
        for k in (1..pool.len()).rev() {
            pool.swap(k, self.rng.below(k as u64 + 1) as usize);
        }
        pool.truncate(1 + self.rng.below(pool.len() as u64) as usize);
        let i = self.member();
        let Some(r) = self.nodes[i].replica.as_mut() else { return Ok(()) };
        let members = pool.iter().map(|&m| NodeId(m as u32)).collect();
        match r.propose_reconfiguration(Timestamp(clock.now), members, Vec::new()) {
            Ok(id) => {
                self.nodes[i].inc.changes.insert(id);
                self.trace.line(format!("{} n{i} proposes members {pool:?}", clock.now));
            }
            Err(e) if e.is_retryable() => {}
            Err(e) => return Err(format!("propose_reconfiguration failed: {e}")),
        }
        self.drain(clock, i);
        Ok(())
    }

    /// Proposes the members in force in a random order.
    fn shuffle_order(&mut self, clock: &mut Clock<Event>) -> Result<(), String> {
        let mut order = self.members.clone();
        for k in (1..order.len()).rev() {
            order.swap(k, self.rng.below(k as u64 + 1) as usize);
        }
        let i = self.member();
        let Some(r) = self.nodes[i].replica.as_mut() else { return Ok(()) };
        let ids = order.iter().map(|&m| NodeId(m as u32)).collect();
        match r.propose_leader_order(Timestamp(clock.now), ids) {
            Ok(id) => {
                self.nodes[i].inc.changes.insert(id);
                self.trace.line(format!("{} n{i} proposes order {order:?}", clock.now));
            }
            Err(
                quepaxa::Error::ReconfigurationPending
                | quepaxa::Error::Busy
                | quepaxa::Error::InvalidConfig(_),
            ) => {}
            Err(e) => return Err(format!("propose_leader_order failed: {e}")),
        }
        self.drain(clock, i);
        Ok(())
    }

    pub(super) fn propose(&mut self, clock: &mut Clock<Event>, i: usize) -> Result<(), String> {
        let n = self.ledger.proposals();
        let min_bytes = match self.cfg.payload_bytes {
            Some((lo, hi)) if hi > lo => lo + self.rng.below((hi - lo + 1) as u64) as usize,
            Some((lo, _)) => lo,
            None => 0,
        };
        let payload = kv::write_payload(n as u64 % kv::KEYS, &format!("n{i}-p{n}"), min_bytes);
        let Some(r) = self.nodes[i].replica.as_mut() else {
            return Ok(());
        };
        match r.propose(Timestamp(clock.now), payload.clone()) {
            Ok(id) => {
                self.ledger.proposed(payload.clone());
                self.kv.write_invoked(payload.clone());
                self.nodes[i].inc.outstanding.insert(id, payload.clone());
                self.nodes[i].inc.payloads.insert(id, payload);
                self.nodes[i].inc.proposed_at.insert(id, clock.now);
            }
            Err(quepaxa::Error::Busy) => {}
            Err(e) => return Err(format!("propose failed: {e}")),
        }
        self.drain(clock, i);
        Ok(())
    }

    pub(super) fn read(&mut self, clock: &mut Clock<Event>, i: usize) -> Result<(), String> {
        let key = b'0' + self.rng.below(kv::KEYS) as u8;
        let Some(r) = self.nodes[i].replica.as_mut() else { return Ok(()) };
        match r.read_barrier(Timestamp(clock.now)) {
            Ok(id) => self.kv.read_invoked(i, id, key),
            Err(quepaxa::Error::Busy) => {}
            Err(e) => return Err(format!("read_barrier failed: {e}")),
        }
        self.drain(clock, i);
        Ok(())
    }
}
