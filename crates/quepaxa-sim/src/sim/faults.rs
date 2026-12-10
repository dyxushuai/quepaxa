use std::collections::BTreeSet;

use quepaxa::{NodeId, Timestamp};

use super::{Event, SimState};
use crate::sim_core::{Clock, Faults, MS, chance};

impl SimState {
    /// Proposes the configured leader order for the members in force.
    pub(super) fn reorder(&mut self, clock: &mut Clock<Event>) -> Result<(), String> {
        let (i, _, order) = self.cfg.reorder.clone().expect("scheduled only when configured");
        let members = self.members.iter().map(|&m| NodeId(m as u32)).collect();
        let ids = order.iter().map(|&m| NodeId(m as u32)).collect();
        let Some(r) = self.nodes[i].replica.as_mut() else {
            return Err(format!("n{i} is down when the reorder is due"));
        };
        match r.propose_reconfiguration(Timestamp(clock.now), members, ids) {
            Ok(id) => {
                self.nodes[i].inc.changes.insert(id);
                self.trace.line(format!("{} n{i} proposes order {order:?}", clock.now));
            }
            Err(e) => return Err(format!("reorder failed: {e}")),
        }
        self.drain(clock, i);
        Ok(())
    }

    pub(super) fn inject_faults(&mut self, clock: &mut Clock<Event>) -> Result<(), String> {
        let n = self.members.len();
        let cut_members = self.members.iter().filter(|m| self.faults.cut.contains(m)).count();
        if let Some((x, at, ms)) = self.cfg.isolate {
            let on = (at * MS..(at + ms) * MS).contains(&clock.now);
            if on != self.faults.cut.contains(&x) {
                self.faults.cut = if on { BTreeSet::from([x]) } else { BTreeSet::new() };
                self.trace.line(format!("{} isolate {:?}", clock.now, self.faults.cut));
            }
        } else if cut_members > (n - 1) / 2 {
            self.faults.cut.clear();
            self.trace.line(format!("{} heal-partition", clock.now));
        } else if self.faults.cut.is_empty() && n > 2 && chance(&mut self.rng, self.cfg.partition) {
            while self.faults.cut.len() < (n - 1) / 2 {
                let x = self.member();
                self.faults.cut.insert(x);
            }
            self.trace.line(format!("{} partition {:?}", clock.now, self.faults.cut));
        } else if !self.faults.cut.is_empty() && chance(&mut self.rng, 20) {
            self.faults.cut.clear();
            self.trace.line(format!("{} heal-partition", clock.now));
        }
        if self.cfg.asymmetric_partition > 0 && n > 2 {
            if self.faults.directed_cut.is_empty() && chance(&mut self.rng, self.cfg.asymmetric_partition) {
                let from = self.member();
                let mut to = self.member();
                while to == from {
                    to = self.member();
                }
                self.faults.directed_cut.insert((from, to));
                self.trace.line(format!("{} directed-cut {from}->{to}", clock.now));
            } else if !self.faults.directed_cut.is_empty() && chance(&mut self.rng, 40) {
                self.faults.directed_cut.clear();
                self.trace.line(format!("{} heal-directed-cut", clock.now));
            }
        }
        if chance(&mut self.rng, self.cfg.blackout) {
            let targets = Faults::pick_blackout_targets(&mut self.rng, self.members.clone());
            self.blackout(clock, &targets)?;
        } else {
            // Keep a majority up so the fault phase still makes progress.
            let down = self.members.iter().filter(|&&m| self.nodes[m].replica.is_none()).count();
            if down < (n - 1) / 2 && chance(&mut self.rng, self.cfg.crash) {
                let i = self.member();
                self.crash(clock, i)?;
            }
        }
        Ok(())
    }
}
