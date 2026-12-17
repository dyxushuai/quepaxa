//! Durable log replay, snapshot compaction/installation, and checkpoint serialization for
//! [`LogState`].

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use bytes::Bytes;
use core::num::NonZeroU64;

use super::watermarks::{SnapshotFloor, Watermarks};
use super::{Decision, InstalledSnapshot, LogState};
use crate::api::{Config, ConfigError, Error};
use crate::batch::DataId;
use crate::content::{PinError, Store};
use crate::core_state::CoreState;
use crate::dedup::Dedup;
use crate::durable::{GenesisMeta, Record};
use crate::frame::Frame;
use crate::replica::reservation::Reservation;
use crate::schedule::Schedule;
use crate::types::{MAX_NEXT_SLOT, MAX_SLOT, MAX_STEP, NodeId, Slot};

/// Builds the canonical immutable [`GenesisMeta`] for `cfg`.
pub(in crate::replica) fn genesis_meta(cfg: &Config) -> GenesisMeta {
    GenesisMeta {
        replica_id: cfg.id,
        cluster_id: cfg.cluster_id,
        max_batch_bytes: cfg.max_batch_bytes,
        max_message_bytes: cfg.max_message_bytes,
        leaders: cfg.leaders(),
    }
}

/// Durable state recovered by [`LogState::recover`], ready for [`Replica`](crate::Replica) startup.
pub(in crate::replica) struct RecoveredLog {
    pub(in crate::replica) log_state: LogState,
    pub(in crate::replica) content: Store,
    pub(in crate::replica) incarnation: u64,
    pub(in crate::replica) saw_genesis: bool,
    pub(in crate::replica) reservation: Reservation,
    pub(in crate::replica) missing_decided: Vec<Slot>,
    pub(in crate::replica) started_slots: Vec<Slot>,
}

/// Core state covering every slot through `through`, if `bytes` is valid.
fn decode_state(through: Slot, bytes: &Bytes, members: &[NodeId], cluster_id: [u8; 16]) -> Option<CoreState> {
    let state = CoreState::decode(bytes, members, cluster_id).ok()?;
    (through.0.checked_add(1) == Some(state.next) && state.next <= MAX_NEXT_SLOT).then_some(state)
}

fn check_state(
    through: Slot,
    core_state: &Bytes,
    members: &[NodeId],
    leaders: &[NodeId],
    cluster_id: [u8; 16],
) -> Result<CoreState, Error> {
    decode_state(through, core_state, members, cluster_id)
        .filter(|s| s.leaders == leaders)
        .ok_or(Error::InvalidCoreState)
}

impl LogState {
    /// Replays durable records into a consistent [`LogState`], content [`Store`],
    /// incarnation, and leader [`Reservation`].
    pub(in crate::replica) fn recover(
        cfg: &Config,
        durable: impl IntoIterator<Item = Bytes>,
    ) -> Result<RecoveredLog, Error> {
        let expected_genesis = genesis_meta(cfg);
        let mut saw_any = false;
        let mut genesis: Option<GenesisMeta> = None;
        let mut persisted_was_member = false;
        let mut incarnation = 1u64;
        let mut registers = BTreeMap::new();
        let mut log = BTreeMap::new();
        let mut decided_at = BTreeMap::new();
        let mut reservation: Option<(u64, usize)> = None;
        let mut snapshot: Option<(CoreState, Bytes)> = None;
        let mut content = Store::new(cfg.content_cache_cap());

        for (index, bytes) in durable.into_iter().enumerate() {
            saw_any = true;
            match Record::decode(&bytes).map_err(|_| Error::CorruptRecord { index })? {
                Record::Incarnation(n) => {
                    let next = n.checked_add(1).ok_or(Error::CorruptRecord { index })?;
                    incarnation = incarnation.max(next);
                }
                Record::Recorder { slot, reg } => {
                    if reg.step > MAX_STEP || slot.0 > MAX_SLOT {
                        return Err(Error::CorruptRecord { index });
                    }
                    // Records are durable in order, and a register's content is written
                    // ahead of it: a reference without its `Data` record breaks promise 1.
                    for p in [&reg.first, &reg.agg, &reg.prev_agg].into_iter().flatten() {
                        content.pin_refs(&p.value, slot).map_err(|_| Error::CorruptRecord { index })?;
                    }
                    persisted_was_member = true;
                    registers.insert(slot, reg);
                }
                Record::Reservation { through } => reservation = reservation.max(Some((through.0, index))),
                Record::Decided { slot, proposal } => {
                    if slot.0 > MAX_SLOT {
                        return Err(Error::CorruptRecord { index });
                    }
                    // A decision may lack its content (learned, not yet fetched), but not
                    // hold other bytes under a reference's id.
                    if content.pin_refs(&proposal.value, slot) == Err(PinError::Mismatch) {
                        return Err(Error::CorruptRecord { index });
                    }
                    log.insert(slot, Decision::new(proposal));
                    decided_at.insert(slot, index);
                }
                Record::Compacted { through, was_member, core_state } => {
                    let state = decode_state(through, &core_state, &cfg.members, cfg.cluster_id)
                        .ok_or(Error::CorruptRecord { index })?;
                    persisted_was_member |= was_member;
                    if snapshot.as_ref().is_none_or(|(s, _)| s.next < state.next) {
                        snapshot = Some((state, core_state));
                    }
                }
                Record::Data { id, bytes } => content.restore(id, bytes),
                Record::Genesis(meta) => {
                    if genesis.as_ref().is_some_and(|prev| prev != &meta) {
                        return Err(Error::CorruptRecord { index });
                    }
                    if meta != expected_genesis {
                        let err = if meta.differs_only_in_leader_order(&expected_genesis) {
                            ConfigError::LeaderOrderMismatch
                        } else {
                            ConfigError::GenesisConfigMismatch
                        };
                        return Err(Error::InvalidConfig(err));
                    }
                    genesis = Some(meta);
                }
            }
        }

        if saw_any && genesis.is_none() {
            return Err(Error::CorruptRecord { index: 0 });
        }

        // A checkpoint built under another leader order would disagree on who leads.
        if snapshot.as_ref().is_some_and(|(s, _)| s.leaders != cfg.leaders()) {
            return Err(Error::InvalidConfig(ConfigError::LeaderOrderMismatch));
        }

        let reservation = Reservation::recovered(reservation.map(|(t, _)| t))
            .ok_or(Error::CorruptRecord { index: reservation.map_or(0, |(_, i)| i) })?;

        let floor_state = match snapshot
            .as_ref()
            .and_then(|(s, bytes)| NonZeroU64::new(s.next).map(|next| (next, bytes.clone())))
        {
            Some((next, core_state)) => SnapshotFloor::Compacted { next, core_state },
            None => SnapshotFloor::Zero,
        };
        let floor = floor_state.next();
        log = log.split_off(&Slot(floor));
        registers = registers.split_off(&Slot(floor));
        registers.retain(|slot, _| !log.contains_key(slot));

        // A `Decided` record may precede the `Data` record fetched for it: pin again now that
        // every `Data` record has been restored, before `raise_floor` trims unpinned batches.
        let mut missing_decided = Vec::new();
        for (&slot, d) in &log {
            match content.pin_refs(&d.proposal.value, slot) {
                Ok(()) => {}
                Err(PinError::Missing) => missing_decided.push(slot),
                Err(PinError::Mismatch) => {
                    return Err(Error::CorruptRecord { index: decided_at[&slot] });
                }
            }
        }
        content.raise_floor(floor);

        let schedule = snapshot
            .as_ref()
            .map_or_else(|| Schedule::with_order(cfg.leaders()), |(s, _)| s.schedule.clone());
        let was_member = persisted_was_member
            || cfg.members.contains(&cfg.id)
            || schedule.knows(cfg.id)
            || !registers.is_empty();
        let dedup = snapshot.map_or_else(Dedup::default, |(s, _)| s.dedup);
        let started_slots = registers.keys().copied().collect();

        let log_state = Self {
            registers,
            log,
            watermarks: Watermarks::at_floor(floor_state),
            schedule: schedule.clone(),
            applied_schedule: schedule,
            dedup,
            was_member,
            decided_steps: Default::default(),
        };

        Ok(RecoveredLog {
            log_state,
            content,
            incarnation,
            saw_genesis: genesis.is_some(),
            reservation,
            missing_decided,
            started_slots,
        })
    }

    pub(in crate::replica) fn core_state(&self, cluster_id: [u8; 16], leaders: Vec<NodeId>) -> Bytes {
        CoreState {
            cluster_id,
            next: self.watermarks.emitted,
            leaders,
            schedule: self.applied_schedule.clone(),
            dedup: self.dedup.clone(),
        }
        .encode()
    }

    pub(in crate::replica) fn compact(
        &mut self,
        through: Slot,
        core_state: Bytes,
        members: &[NodeId],
        leaders: &[NodeId],
        cluster_id: [u8; 16],
    ) -> Result<Option<u64>, Error> {
        let state = check_state(through, &core_state, members, leaders, cluster_id)?;
        if state.next > self.watermarks.emitted {
            return Err(Error::InvalidCoreState);
        }
        if state.next <= self.floor() {
            return Ok(None);
        }
        let Some(next) = NonZeroU64::new(state.next) else {
            return Ok(None);
        };
        self.watermarks.compact(next, core_state);
        self.trim_below(state.next);
        Ok(Some(state.next))
    }

    fn validate_snapshot(
        &self,
        through: Slot,
        core_state: &Bytes,
        members: &[NodeId],
        leaders: &[NodeId],
        cluster_id: [u8; 16],
    ) -> Result<Option<(CoreState, NonZeroU64)>, Error> {
        let state = check_state(through, core_state, members, leaders, cluster_id)?;
        if state.next <= self.watermarks.emitted {
            return Ok(None);
        }
        Ok(NonZeroU64::new(state.next).map(|next| (state, next)))
    }

    pub(in crate::replica) fn can_install_snapshot(
        &self,
        through: Slot,
        core_state: &[u8],
        members: &[NodeId],
        leaders: &[NodeId],
        cluster_id: [u8; 16],
    ) -> Result<bool, Error> {
        let bytes = Bytes::copy_from_slice(core_state);
        self.validate_snapshot(through, &bytes, members, leaders, cluster_id).map(|res| res.is_some())
    }

    pub(in crate::replica) fn install_snapshot(
        &mut self,
        through: Slot,
        core_state: Bytes,
        members: &[NodeId],
        leaders: &[NodeId],
        cluster_id: [u8; 16],
        me: NodeId,
    ) -> Result<Option<InstalledSnapshot>, Error> {
        let Some((state, next)) =
            self.validate_snapshot(through, &core_state, members, leaders, cluster_id)?
        else {
            return Ok(None);
        };
        let committed_advanced = state.next > self.watermarks.committed;
        self.applied_schedule = state.schedule.clone();
        self.schedule = state.schedule;
        if self.schedule.knows(me) {
            self.was_member = true;
        }
        self.dedup = state.dedup;
        self.watermarks.install_snapshot(next, core_state);
        self.trim_below(state.next);
        Ok(Some(InstalledSnapshot { next: state.next, committed_advanced }))
    }

    fn trim_below(&mut self, next: u64) {
        let floor = Slot(next);
        self.log = self.log.split_off(&floor);
        self.registers = self.registers.split_off(&floor);
        self.decided_steps.trim_below(floor);
    }

    /// Encodes a full checkpoint replacing every record below the snapshot floor.
    pub(in crate::replica) fn checkpoint_records<'a>(
        &self,
        genesis: GenesisMeta,
        incarnation: u64,
        reservation: Option<u64>,
        referenced: impl Iterator<Item = (DataId, &'a Bytes)>,
    ) -> Vec<Frame> {
        let mut records =
            alloc::vec![Record::Genesis(genesis).encode(), Record::Incarnation(incarnation).encode(),];
        if let Some(t) = reservation {
            records.push(Record::Reservation { through: Slot(t) }.encode());
        }
        if let Some((through, state)) = self.watermarks.floor.compacted_record() {
            records.push(
                Record::Compacted { through, was_member: self.was_member, core_state: state.clone() }
                    .encode(),
            );
        }
        // Content ahead of the registers and decisions that reference it (promise 1).
        records.extend(referenced.map(|(id, bytes)| Record::Data { id, bytes: bytes.clone() }.encode()));
        records.extend(
            self.registers
                .iter()
                .map(|(slot, reg)| Record::Recorder { slot: *slot, reg: reg.clone() }.encode()),
        );
        records.extend(
            self.log
                .iter()
                .map(|(slot, d)| Record::Decided { slot: *slot, proposal: d.proposal.clone() }.encode()),
        );
        records
    }
}
