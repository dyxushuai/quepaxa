use quepaxa::{Frame, Input, PersistId, Timestamp};

use super::{Event, SimState};
use crate::sim_core::{Clock, MS, chance};

impl SimState {
    pub(super) fn dispatch(&mut self, clock: &mut Clock<Event>, ev: Event) -> Result<(), String> {
        match ev {
            Event::Tick => self.on_tick(clock)?,
            Event::Restart { node } => {
                let killed =
                    self.faults.on && self.cfg.kill.is_some_and(|(k, at)| k == node && clock.now >= at * MS);
                if self.nodes[node].replica.is_none() && !killed && !self.nodes[node].retired {
                    self.start(clock, node);
                }
            }
            Event::Kill { node } => self.crash(clock, node)?,
            Event::Blackout { targets } => {
                if self.faults.on {
                    self.blackout(clock, &targets)?;
                }
            }
            Event::Reorder => self.reorder(clock)?,
            Event::Deliver { to, bytes } if self.cpu_cost(to).is_some() => {
                let cost = self.cpu_cost(to).expect("checked by the guard");
                let n = &mut self.nodes[to];
                let done = n.cpu_busy_until.max(clock.now) + cost;
                n.cpu_busy_until = done;
                clock.push(done, Event::Handle { to, bytes });
            }
            Event::Deliver { to, bytes } | Event::Handle { to, bytes } => {
                let Some(r) = self.nodes[to].replica.as_mut() else {
                    return Ok(());
                };
                r.handle(Timestamp(clock.now), Input::Message(bytes)).map_err(|e| e.to_string())?;
                self.drain(clock, to);
            }
            Event::PersistDone { node, generation, id } => {
                if self.nodes[node].generation != generation {
                    return Ok(());
                }
                let n = &mut self.nodes[node];
                let pos = n.pending.iter().position(|p| p.id == id).expect("persist completes once");
                let p = n.pending.remove(pos);
                let records = p.records.into_iter().map(Frame::into_bytes);
                n.land(node, &mut self.custody, records, p.replace)?;
                for out in p.then {
                    self.net_send(clock, node, &out);
                }
                let r = self.nodes[node].replica.as_mut().expect("live generation");
                r.handle(Timestamp(clock.now), Input::Persisted(PersistId(id))).map_err(|e| e.to_string())?;
                self.drain(clock, node);
            }
            Event::Timer { node, generation, at } => {
                let n = &mut self.nodes[node];
                if n.generation != generation || n.inc.timer_at != Some(at) {
                    return Ok(());
                }
                n.inc.timer_at = None;
                let r = n.replica.as_mut().expect("live generation");
                r.handle_timeout(Timestamp(clock.now)).map_err(|e| e.to_string())?;
                self.drain(clock, node);
                self.check_timer_storm(clock.now, node)?;
            }
        }
        self.check_internal()
    }

    fn on_tick(&mut self, clock: &mut Clock<Event>) -> Result<(), String> {
        if self.faults.on {
            self.inject_faults(clock)?;
            self.check_progress(clock.now)?;
        }
        if self.faults.on {
            let rate = self
                .cfg
                .propose_schedule
                .as_ref()
                .and_then(|steps| steps.iter().rev().find(|(at, _)| clock.now >= *at * MS).map(|&(_, r)| r))
                .unwrap_or(self.cfg.propose);
            if rate <= 1_000 {
                if chance(&mut self.rng, rate) {
                    let i = self.writer(clock.now);
                    self.propose(clock, i)?;
                }
            } else {
                for _ in 0..(rate / 1_000) {
                    let i = self.writer(clock.now);
                    self.propose(clock, i)?;
                }
                let rem = rate % 1_000;
                if chance(&mut self.rng, rem) {
                    let i = self.writer(clock.now);
                    self.propose(clock, i)?;
                }
            }
        }
        if self.faults.on && chance(&mut self.rng, self.cfg.read) {
            let i = self.reader();
            self.read(clock, i)?;
        }
        if self.faults.on && chance(&mut self.rng, self.cfg.reconfigure) {
            self.reconfigure(clock)?;
        }
        if self.faults.on && self.cfg.track_leader {
            self.track_leader(clock.now);
        }
        if self.faults.on {
            clock.push(clock.now + MS, Event::Tick);
        }
        Ok(())
    }
}
