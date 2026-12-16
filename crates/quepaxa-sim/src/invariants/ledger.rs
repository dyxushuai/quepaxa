use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use quepaxa::{Entry, NodeId, ProposalId};

/// The agreed log as clients observe it, built from every replica's commits.
#[derive(Clone, Debug, Default, Hash, PartialEq, Eq)]
pub struct Ledger {
    proposed: BTreeSet<Bytes>,
    log: BTreeMap<u64, Vec<Entry>>,
    committed_at: BTreeMap<Bytes, u64>,
}

impl Ledger {
    /// A client proposed `payload`; payloads must be unique per execution.
    pub fn proposed(&mut self, payload: Bytes) {
        self.proposed.insert(payload);
    }

    /// A replica committed `entries` in `slot`; returns whether the slot is new to the log.
    ///
    /// # Errors
    ///
    /// Returns an error if agreement, validity, or commit-once is broken.
    pub fn commit(&mut self, slot: u64, entries: &[Entry]) -> Result<bool, String> {
        if let Some(agreed) = self.log.get(&slot) {
            return if agreed == entries {
                Ok(false)
            } else {
                Err(format!("agreement broken at slot {slot}: {agreed:?} vs {entries:?}"))
            };
        }
        for e in entries {
            if !self.proposed.contains(&e.payload) {
                return Err(format!("validity: {:?} was never proposed", e.payload));
            }
            if let Some(at) = self.committed_at.insert(e.payload.clone(), slot) {
                return Err(format!("{:?} committed twice, in slots {at} and {slot}", e.payload));
            }
        }
        self.log.insert(slot, entries.to_vec());
        Ok(true)
    }

    /// `origin` reported its proposal `id` with `payload` as committed in `slot`. The slot
    /// is exact, except that a proposal resolved by installing a snapshot through `installed`
    /// reports `installed` and is at or before it.
    ///
    /// # Errors
    ///
    /// Returns an error if the committed entry is missing from the agreed log range.
    pub fn acknowledged(
        &self,
        origin: NodeId,
        id: ProposalId,
        payload: &Bytes,
        slot: u64,
        installed: Option<u64>,
    ) -> Result<(), String> {
        let exact = |e: &Entry| e.origin == origin && e.id == id && e.payload == *payload;
        let from = if installed == Some(slot) { 0 } else { slot };
        if self.log.range(from..=slot).any(|(_, es)| es.iter().any(exact)) {
            return Ok(());
        }
        let at: Vec<_> = self
            .log
            .iter()
            .filter(|(_, es)| es.iter().any(|e| e.payload == *payload))
            .map(|(s, _)| s)
            .collect();
        Err(format!(
            "{origin:?} reported Committed {id:?} at slot {slot} but it is not logged there (payload {payload:?} logged at {at:?})"
        ))
    }

    /// Whether `payload` was committed in some slot.
    #[must_use]
    pub fn is_committed(&self, payload: &Bytes) -> bool {
        self.committed_at.contains_key(payload)
    }

    /// Slots decided so far.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.log.len()
    }

    /// Entries committed so far.
    #[must_use]
    pub fn entries(&self) -> usize {
        self.committed_at.len()
    }

    /// Payloads proposed so far.
    #[must_use]
    pub fn proposals(&self) -> usize {
        self.proposed.len()
    }
}
