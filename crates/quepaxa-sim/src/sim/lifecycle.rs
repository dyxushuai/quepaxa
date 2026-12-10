use quepaxa::{Frame, Replica, Slot, Timestamp};

use super::{Event, Incarnation, SimState};
use crate::disk;
use crate::sim_core::{Clock, Faults, MS, chance};

impl SimState {
    pub(super) fn heal(&mut self, clock: &mut Clock<Event>) {
        self.faults.heal();
        self.progress.clear();
        self.trace.line(format!("{} heal", clock.now));
        for (i, n) in self.nodes.iter().enumerate() {
            if n.replica.is_none() {
                clock.push(clock.now, Event::Restart { node: i });
            }
        }
    }

    pub(super) fn start(&mut self, clock: &mut Clock<Event>, i: usize) {
        let cfg = self.config(i);
        if let Some(torn) = self.nodes[i].torn_tail.take() {
            if let Err(e) = torn.verify(&cfg, &self.nodes[i].durable, Timestamp(clock.now)) {
                panic!("{}", self.fail(&e));
            }
            self.report.torn_tails_recovered += 1;
        }
        let records = self.nodes[i].durable.clone();
        let replica = if !self.nodes[i].has_persisted && records.is_empty() {
            Replica::bootstrap(cfg, Timestamp(clock.now)).expect("fresh bootstrap must succeed")
        } else {
            assert!(!records.is_empty(), "{}", self.fail(&format!("amnesia on n{i}: durable records empty")));
            Replica::new(cfg, records, Timestamp(clock.now)).expect("durable records must recover")
        };
        let node = &mut self.nodes[i];
        node.replica = Some(replica);
        node.generation += 1;
        self.kv.restarted(i);
        let next_commit = match &node.snapshot {
            Some(snap) => {
                self.kv.set_state(i, snap.state.clone());
                snap.through + 1
            }
            None => 0,
        };
        node.inc = Incarnation { next_commit, ..Incarnation::default() };
        self.trace.line(format!("{} start n{i} g{}", clock.now, node.generation));
        self.drain(clock, i);
        // The application's snapshot may be newer than the replica's last durable compaction.
        if let Some(snap) = self.nodes[i].snapshot.clone()
            && let Some(r) = self.nodes[i].replica.as_mut()
        {
            r.install_snapshot(Timestamp(clock.now), Slot(snap.through), snap.core)
                .expect("own snapshot is valid");
            self.drain(clock, i);
        }
    }

    pub(super) fn crash(&mut self, clock: &mut Clock<Event>, i: usize) -> Result<(), String> {
        let Some(r) = self.nodes[i].replica.take() else { return Ok(()) };
        self.report.entry_probes += r.inspect().entries;
        self.history.forget(&self.epochs, i);
        // A prefix of queued writes may finish before the write in progress tears.
        let pending = std::mem::take(&mut self.nodes[i].pending);
        if !pending.is_empty() {
            let tear_at = if pending.len() == 1 { 0 } else { self.rng.below(pending.len() as u64) as usize };
            for (idx, batch) in pending.into_iter().enumerate() {
                if idx < tear_at {
                    self.nodes[i].land(
                        i,
                        &mut self.custody,
                        batch.records.into_iter().map(Frame::into_bytes),
                        batch.replace,
                    )?;
                    continue;
                }
                if idx == tear_at {
                    if batch.replace {
                        // Replacement is atomic (write-new-then-rename): all or nothing.
                        if self.rng.below(2) == 0 {
                            self.nodes[i].land(
                                i,
                                &mut self.custody,
                                batch.records.into_iter().map(Frame::into_bytes),
                                true,
                            )?;
                        }
                    } else {
                        let keep = self.rng.below(batch.records.len() as u64 + 1) as usize;
                        let torn_candidate = (keep < batch.records.len()
                            && chance(&mut self.rng, self.cfg.torn_tail_per_mille))
                        .then(|| batch.records[keep].to_bytes());
                        self.nodes[i].land(
                            i,
                            &mut self.custody,
                            batch.records.into_iter().take(keep).map(Frame::into_bytes),
                            false,
                        )?;
                        if let Some(torn_bytes) = torn_candidate {
                            self.nodes[i].torn_tail =
                                Some(disk::tear(&mut self.rng, &self.nodes[i].durable, &torn_bytes));
                        }
                    }
                    break;
                }
            }
        }
        let node = &mut self.nodes[i];
        node.generation += 1;
        node.disk_busy_until = clock.now;
        node.disk_next_group = None;
        node.inc = Incarnation::default();
        self.report.crashes += 1;
        self.trace.line(format!("{} crash n{i}", clock.now));
        let down = 50 * MS + self.rng.below(500 * MS);
        clock.push(clock.now + down, Event::Restart { node: i });
        Ok(())
    }

    pub(super) fn blackout(&mut self, clock: &mut Clock<Event>, targets: &[usize]) -> Result<(), String> {
        let now = clock.now;
        let victims = Faults::blackout_victims(self.nodes.len(), targets, |i| {
            self.nodes[i].replica.is_some()
                && !self.nodes[i].retired
                && self.cfg.kill.is_none_or(|(k, at)| !(k == i && now >= at * MS))
        });
        if victims.is_empty() {
            return Ok(());
        }
        self.trace.line(format!("{now} blackout {victims:?}"));
        self.report.blackouts += 1;
        for i in victims {
            self.crash(clock, i)?;
        }
        Ok(())
    }
}
