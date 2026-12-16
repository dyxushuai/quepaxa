//! Carrying out a replica's actions: the network, the disks, the application and the
//! oracles that check every commit.

use std::collections::BTreeSet;

use bytes::Bytes;
use quepaxa::{Action, Entry, NodeId, Outbound, Replica, Slot, Timestamp};

use super::{Event, PendingPersist, SimState, Snapshot};
use crate::invariants;
use crate::sim_core::{Clock, MS, chance};

impl SimState {
    fn has_directed_cut_with_members(&self, now: u64, node: usize) -> bool {
        self.members.iter().any(|&m| {
            m != node
                && !self.faults.cut.contains(&m)
                && (self.faults.is_directed_cut(now, node, m) || self.faults.is_directed_cut(now, m, node))
        })
    }

    pub(super) fn net_send(&mut self, clock: &mut Clock<Event>, from: usize, out: &Outbound) {
        self.report.bytes_sent[from] += out.frame.len() as u64;
        let to = out.to.0 as usize;
        let drop_rate = self
            .cfg
            .drop_matrix
            .as_ref()
            .and_then(|m| m.get(from))
            .and_then(|row| row.get(to))
            .copied()
            .unwrap_or(self.cfg.drop);
        if !self.faults.link_open(clock.now, from, to) || (self.faults.on && chance(&mut self.rng, drop_rate))
        {
            return;
        }
        let copies = if self.faults.on && chance(&mut self.rng, self.cfg.dup) { 2 } else { 1 };
        for _ in 0..copies {
            let base = self.cfg.links_ms.as_ref().map_or(0, |l| l[from][to] * MS);
            let at = clock.now + 1 + base + self.rng.below(self.cfg.max_latency_ms * MS);
            clock.push(at, Event::Deliver { to, bytes: out.frame.to_bytes() });
        }
    }

    pub(super) fn drain(&mut self, clock: &mut Clock<Event>, i: usize) {
        if i < 64 {
            self.touched_nodes |= 1u64 << i;
        }
        let mut actions = Vec::new();
        let Some(r) = self.nodes[i].replica.as_mut() else {
            return;
        };
        r.poll_actions(&mut actions);
        for a in actions {
            self.on_action(clock, i, a);
        }
        // An operator shuts a removed replica down once it reports `Retired` (the new members
        // no longer need it) and nothing is being written here.
        let n = &mut self.nodes[i];
        if n.retiring && n.pending.is_empty() {
            if let Some(r) = n.replica.take() {
                self.report.entry_probes += r.inspect().entries;
            }
            n.retired = true;
            n.retiring = false;
            n.generation += 1;
            // Clients reading there get no answer, as from any replica that shuts down.
            self.kv.abandon_reads(i);
            self.trace.line(format!("{} n{i} retires", clock.now));
            return;
        }
        if let Some(r) = self.nodes[i].replica.as_ref() {
            self.report.max_retained_slots = self.report.max_retained_slots.max(r.metrics().retained_slots);
        }
        self.maybe_compact(clock, i);
        self.install_snapshots(clock);
        let Some(r) = self.nodes[i].replica.as_mut() else { return };
        let deadline = r.next_deadline();
        let n = &mut self.nodes[i];
        if let Some(Timestamp(at)) = deadline {
            let at = at.max(clock.now);
            if n.inc.timer_at != Some(at) {
                n.inc.timer_at = Some(at);
                let generation = n.generation;
                clock.push(at, Event::Timer { node: i, generation, at });
            }
        }
    }

    /// When a disk fault on `i` in force now ends.
    pub(super) fn during(&self, now: u64, fault: &Option<(Vec<usize>, u64, u64)>, i: usize) -> Option<u64> {
        match fault {
            Some((nodes, at, ms)) if nodes.contains(&i) && (at * MS..(at + ms) * MS).contains(&now) => {
                Some((at + ms) * MS)
            }
            _ => None,
        }
    }

    /// How long `i` takes to handle one message, in virtual ns, if it runs on a slow machine.
    pub(super) fn cpu_cost(&self, i: usize) -> Option<u64> {
        let (nodes, us) = self.cfg.slow_cpu.as_ref()?;
        nodes.contains(&i).then_some(us * 1_000)
    }

    fn on_action(&mut self, clock: &mut Clock<Event>, i: usize, a: Action) {
        let now = clock.now;
        match a {
            Action::Send(out) => self.net_send(clock, i, &out),
            Action::Persist { id, records, then, mode } => {
                let replace = mode.is_replace();
                // Group commit: writes issued while an fsync runs share the next one.
                let max_ms = if self.during(now, &self.cfg.disk_slow, i).is_some() {
                    self.cfg.slow_persist_ms
                } else {
                    self.cfg.max_persist_ms
                };
                let lat = 1 + self.rng.below(max_ms * MS);
                let stall = self.during(now, &self.cfg.disk_stall, i).unwrap_or(0);
                let n = &mut self.nodes[i];
                if n.disk_next_group.is_some_and(|g| g <= now) || now >= n.disk_busy_until {
                    n.disk_busy_until = n.disk_busy_until.max(n.disk_next_group.unwrap_or(0));
                    n.disk_next_group = None;
                }
                let done = if now >= n.disk_busy_until {
                    n.disk_busy_until = now.max(stall) + lat;
                    n.disk_busy_until
                } else {
                    match n.disk_next_group {
                        // A group the stall does not hold back takes no new writes; they start
                        // a later one, after both.
                        Some(g) if g < stall => {
                            let later = g.max(stall) + lat;
                            n.disk_busy_until = n.disk_busy_until.max(g);
                            n.disk_next_group = Some(later);
                            later
                        }
                        _ => *n.disk_next_group.get_or_insert(n.disk_busy_until.max(stall) + lat),
                    }
                };
                n.pending.push(PendingPersist { id: id.0, records, then, replace });
                let generation = n.generation;
                clock.push(done, Event::PersistDone { node: i, generation, id: id.0 });
            }
            Action::Commit { slot, entries } => self.on_commit(now, i, slot, &entries),
            Action::Committed { id, .. } if self.nodes[i].inc.changes.remove(&id) => {}
            Action::Committed { id, slot } => {
                let n = &mut self.nodes[i];
                if let Some(at) = n.inc.proposed_at.remove(&id) {
                    if self.progress.holds(i) {
                        self.report.held_writes += 1;
                    }
                    self.report.commit_latencies_us.push((now - at) / 1_000);
                    self.report.commits.push((i, at / 1_000, now / 1_000));
                }
                let payload = n.inc.payloads.get(&id).cloned();
                n.inc.outstanding.remove(&id);
                if let Some(p) = &payload {
                    self.kv.write_completed(p);
                }
                let logged = self.ledger.acknowledged(
                    NodeId(i as u32),
                    id,
                    &payload.unwrap_or_default(),
                    slot.0,
                    self.nodes[i].installed,
                );
                if let Err(e) = logged {
                    panic!("{}", self.fail(&e));
                }
            }
            Action::Dropped { id, .. } => {
                self.nodes[i].inc.outstanding.remove(&id);
                self.nodes[i].inc.changes.remove(&id);
                self.kv.read_dropped(i, id);
            }
            Action::Reconfigured { epoch, members, from } => {
                self.on_reconfigured(clock, i, epoch, &members, from);
            }
            Action::Retired { epoch } => {
                assert!(
                    !self.is_observer(i),
                    "{}",
                    self.fail(&format!("permanent observer n{i} retired from epoch {epoch}"))
                );
                self.trace.line(format!("{now} n{i} retired from epoch {epoch}"));
                let back = self
                    .epochs
                    .applied
                    .range(epoch + 1..)
                    .next_back()
                    .is_some_and(|(_, (_, m))| m.contains(&i));
                self.nodes[i].retiring = !back;
            }
            Action::ReadReady { id, .. } => self.kv.read_ready(i, id),
            Action::SnapshotNeeded { peer, through } => {
                self.pending_installs.push((i, peer.0 as usize, through.0))
            }
            _ => {}
        }
    }

    fn on_reconfigured(
        &mut self,
        clock: &mut Clock<Event>,
        i: usize,
        epoch: u64,
        members: &[NodeId],
        from: Slot,
    ) {
        self.trace.line(format!("{} n{i} epoch {epoch} from {}: {members:?}", clock.now, from.0));
        let next: Vec<usize> = members.iter().map(|m| m.0 as usize).collect();
        if let Some(seen) = self.epochs.applied.get(&epoch) {
            assert!(
                *seen == (from.0, next.clone()),
                "{}",
                self.fail(&format!("epoch {epoch} disagrees: {seen:?} vs from {} {next:?}", from.0))
            );
            return;
        }
        self.report.reconfigurations += 1;
        if self.cfg.reorder.is_some() {
            self.report.reorder_decided_us.get_or_insert(clock.now / 1_000);
        }
        self.epochs.applied.insert(epoch, (from.0, next.clone()));
        for &back in &next {
            let n = &mut self.nodes[back];
            n.retiring = false;
            if std::mem::take(&mut n.retired) {
                self.trace.line(format!("{} n{back} rejoins", clock.now));
                clock.push(clock.now, Event::Restart { node: back });
            }
        }
    }

    /// Switches clients, faults and convergence to an announced epoch once the agreed log
    /// reaches its first slot.
    fn activate_epochs(&mut self, now: u64) {
        while let Some((from, next)) = self.epochs.applied.get(&(self.epoch + 1)).cloned() {
            if (self.ledger.slots() as u64) < from {
                return;
            }
            self.epoch += 1;
            for gone in self.members.clone().into_iter().filter(|m| !next.contains(m)) {
                self.nodes[gone].inc.outstanding.clear();
                self.kv.abandon_reads(gone);
            }
            self.trace.line(format!("{now} epoch {} in force: {next:?}", self.epoch));
            if self.cfg.reorder.is_some() {
                self.report.reorder_in_force_us.get_or_insert(now / 1_000);
            }
            self.report.epochs.push(next.clone());
            self.members = next;
        }
    }

    fn on_commit(&mut self, now: u64, i: usize, slot: Slot, entries: &[Entry]) {
        let expected = self.nodes[i].inc.next_commit;
        assert!(slot.0 <= expected, "{}", self.fail(&format!("n{i} commit {} skips {expected}", slot.0)));
        let payloads: Vec<Bytes> = entries.iter().map(|e| e.payload.clone()).collect();
        if slot.0 == expected {
            self.nodes[i].inc.next_commit += 1;
            self.kv.apply(i, &payloads);
        }
        self.trace.commit(now, i, slot.0, entries.len());
        match self.ledger.commit(slot.0, entries) {
            Err(e) => panic!("{}", self.fail(&e)),
            Ok(false) => {}
            Ok(true) => {
                self.kv.first_commit(slot.0, &payloads);
                if self.faults.on && self.cfg.kill.is_some_and(|(_, at)| now >= at * MS) {
                    self.report.slots_after_kill += 1;
                }
                if self.faults.on {
                    let gap = (now - self.last_new_slot_at) / MS;
                    self.report.max_commit_gap_ms = self.report.max_commit_gap_ms.max(gap);
                }
                self.last_new_slot_at = now;
                self.activate_epochs(now);
            }
        }
    }

    /// The application snapshots its state (durably, instantly in the sim) and compacts.
    fn maybe_compact(&mut self, clock: &mut Clock<Event>, i: usize) {
        let Some(every) = self.cfg.compact_every else { return };
        let last = self.nodes[i].snapshot.as_ref().map_or(0, |s| s.through + 1);
        let next = self.nodes[i].inc.next_commit;
        if next < last + every {
            return;
        }
        let Some(core) = self.nodes[i].replica.as_ref().map(Replica::core_state) else { return };
        let through = next - 1;
        let state = self.kv.state(i);
        self.nodes[i].snapshot = Some(Snapshot { through, state, core: core.clone() });
        let r = self.nodes[i].replica.as_mut().expect("checked above");
        r.compact(Timestamp(clock.now), Slot(through), core).expect("valid compaction");
        self.drain(clock, i);
    }

    /// Ships snapshots requested by `SnapshotNeeded` (out of band, instantly).
    fn install_snapshots(&mut self, clock: &mut Clock<Event>) {
        while let Some((i, peer, through)) = self.pending_installs.pop() {
            let Some(snap) = self.nodes[peer].snapshot.clone() else { continue };
            if snap.through < through {
                continue;
            }
            let Some(r) = self.nodes[i].replica.as_mut() else { continue };
            if !r
                .install_snapshot(Timestamp(clock.now), Slot(snap.through), snap.core.clone())
                .expect("valid snapshot")
            {
                continue;
            }
            self.kv.set_state(i, snap.state.clone());
            self.nodes[i].inc.next_commit = snap.through + 1;
            self.nodes[i].snapshot = Some(snap.clone());
            self.nodes[i].installed = Some(snap.through);
            self.report.snapshots_installed += 1;
            self.trace.line(format!("{} n{i} install snapshot through {}", clock.now, snap.through));
            self.drain(clock, i);
        }
    }

    pub(super) fn check_timer_storm(&mut self, now: u64, node: usize) -> Result<(), String> {
        let Some(r) = self.nodes[node].replica.as_ref() else { return Ok(()) };
        let past = r.next_deadline().filter(|d| d.0 <= now).map(|d| (d.0, r.fingerprint()));
        let n = &mut self.nodes[node];
        let Some((deadline, fp)) = past else {
            n.inc.past_deadline = None;
            return Ok(());
        };
        if n.inc.past_deadline.replace((now, fp)) == Some((now, fp)) {
            return Err(format!(
                "timer storm: n{node} keeps firing its deadline {deadline} at {now} without progress"
            ));
        }
        Ok(())
    }

    /// R4: while a majority of members is alive, mutually connected and on working disks,
    /// each write proposed at one of them commits within [`SimConfig::progress_bound_ms`].
    pub(super) fn check_progress(&mut self, now: u64) -> Result<(), String> {
        let Some(bound) = self.cfg.progress_bound_ms().map(|ms| ms * MS) else { return Ok(()) };
        let healthy: BTreeSet<usize> = self
            .members
            .iter()
            .copied()
            .filter(|&i| {
                self.nodes[i].replica.is_some()
                    && !self.faults.cut.contains(&i)
                    && !self.has_directed_cut_with_members(now, i)
                    && self.during(now, &self.cfg.disk_stall, i).is_none()
                    && self.during(now, &self.cfg.disk_slow, i).is_none()
            })
            .collect();
        self.progress.observe(now, &healthy, self.members.len());
        for &i in &healthy {
            let n = &mut self.nodes[i];
            let Some(r) = n.replica.as_ref() else { continue };
            let (emitted, committed) = (r.emitted_index(), r.commit_index());
            if emitted == committed {
                n.inc.emit_stuck = None;
            } else if n.inc.emit_stuck.is_none_or(|(e, _)| e != emitted) {
                n.inc.emit_stuck = Some((emitted, now));
            }
        }
        let stuck = self.progress.held().find_map(|(i, since)| {
            let n = &self.nodes[i];
            let oldest =
                n.inc.outstanding.keys().filter_map(|id| Some((*n.inc.proposed_at.get(id)?, *id))).min();
            oldest.filter(|(at, _)| now > (*at).max(since) + bound).map(|(at, id)| (i, at, id))
        });
        if let Some((i, at, id)) = stuck {
            return Err(format!(
                "no progress: n{i}'s write {id:?} proposed at {} ms is not committed {} ms later in connected majority {healthy:?}",
                at / MS,
                bound / MS
            ));
        }
        let emit_stuck = self.progress.held().find_map(|(i, since)| {
            let (emitted, lag_at) = self.nodes[i].inc.emit_stuck?;
            (now > lag_at.max(since) + bound).then(|| {
                let committed = self.nodes[i].replica.as_ref().map_or(0, Replica::commit_index);
                (i, emitted, committed)
            })
        });
        if let Some((i, emitted, committed)) = emit_stuck {
            return Err(format!(
                "no progress: n{i}'s emitted_index ({emitted}) stayed behind commit_index ({committed}) for {} ms in connected majority {healthy:?}",
                bound / MS
            ));
        }
        Ok(())
    }

    /// G1, G3–G6 across every touched replica's state and durable disks, and where each keeps
    /// its entries (`Replica::check_entries`).
    pub(super) fn check_internal(&mut self) -> Result<(), String> {
        let mut mask = core::mem::take(&mut self.touched_nodes);
        while mask != 0 {
            let i = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(r) = self.nodes[i].replica.as_ref() {
                invariants::check_replica(r)?;
                self.history.observe_replica(&self.epochs, i, r, || {
                    self.nodes
                        .iter()
                        .enumerate()
                        .filter_map(|(j, n)| n.replica.as_ref().map(|p| (j, p)))
                        .collect()
                })?;
            }
        }
        self.custody.check_decided(&self.epochs, self.history.decided())
    }
}
