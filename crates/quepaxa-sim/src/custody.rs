//! G6 content custody invariant over replicas' durable disks.
//!
//! - **G6a**: replaying each replica's simulated disk in order, every `Recorder` record's
//!   references (`ENTRY_REF` items of `first`, `agg`, `prev_agg`) have a matching `Data`
//!   record earlier on that disk.
//! - **G6b**: every decided slot has its referenced content in durable `Data` records, or
//!   is below that replica's durable floor (`Compacted`), at a majority of the slot's
//!   members ([`Epochs::members`]).

use std::collections::BTreeMap;

use bytes::Bytes;
use quepaxa::inspect::{self, DataIdView, DiskCustody};

use crate::invariants::Epochs;

/// Per-execution G6 custody checker across all replicas' durable disks.
#[derive(Clone, Debug, Default)]
pub struct Custody {
    disks: Vec<DiskCustody>,
    /// Per-disk contiguous decided prefix already synced into `decided_refs`.
    disk_synced: Vec<u64>,
    /// Referenced data ids of every decided slot known to have at least one reference.
    decided_refs: BTreeMap<u64, Vec<DataIdView>>,
    /// Slots newly added to `decided_refs` awaiting incremental G6b verification.
    pending_slots: Vec<u64>,
    /// Contiguous prefix of `History::decided` already scanned for reference extraction.
    decided_seen: u64,
    /// Number of decided slots already scanned from `History::decided`.
    known_decided: usize,
    /// Number of applied epochs already accounted for.
    known_epochs: usize,
    /// Set on `on_replace` (disk replacement may drop data records, requiring full G6b re-scan).
    recheck_all: bool,
    /// Whether any disk changed since the last G6b check.
    dirty: bool,
}

impl Custody {
    /// Fresh custody state for `nodes` empty disks.
    #[must_use]
    pub fn new(nodes: usize) -> Self {
        Self { disks: vec![DiskCustody::default(); nodes], disk_synced: vec![0; nodes], ..Self::default() }
    }

    /// Checks newly appended records on `node`'s disk against G6a.
    pub fn on_append(&mut self, node: usize, added: &[Bytes]) -> Result<(), String> {
        if added.is_empty() {
            return Ok(());
        }
        self.disks[node].apply(added).map_err(|e| format!("G6a content custody: n{node} {e}"))?;
        self.sync_disk_decided(node);
        self.dirty = true;
        Ok(())
    }

    /// Replays `node`'s full disk after a `replace: true` checkpoint, checking G6a.
    pub fn on_replace(&mut self, node: usize, records: &[Bytes]) -> Result<(), String> {
        self.disks[node] =
            inspect::custody(records).map_err(|e| format!("G6a content custody: n{node} {e}"))?;
        self.disk_synced[node] = 0;
        self.sync_disk_decided(node);
        self.recheck_all = true;
        self.dirty = true;
        Ok(())
    }

    fn sync_disk_decided(&mut self, node: usize) {
        let mut seen = self.disk_synced[node];
        let floor = self.disks[node].floor;
        if floor > seen {
            seen = floor;
        }
        for (&slot, refs) in self.disks[node].decided.range(seen..) {
            if !refs.is_empty() && !self.decided_refs.contains_key(&slot) {
                self.decided_refs.insert(slot, refs.clone());
                self.pending_slots.push(slot);
            }
            if slot == seen {
                seen += 1;
            }
        }
        self.disk_synced[node] = seen;
    }

    /// Whether `check_decided` has work to do.
    #[must_use]
    pub fn needs_check(&self, epochs: &Epochs, decided: &BTreeMap<u64, (u32, u64, u64, u64)>) -> bool {
        self.dirty || decided.len() != self.known_decided || epochs.applied.len() != self.known_epochs
    }

    fn verify_slot(&self, epochs: &Epochs, slot: u64, refs: &[DataIdView]) -> Result<(), String> {
        let members = epochs.members(slot);
        let mut covered_mask = 0u64;
        for &m in members {
            if self.disks.get(m).is_some_and(|d| d.floor > slot || refs.iter().all(|id| d.data.contains(id)))
                && m < 64
            {
                covered_mask |= 1u64 << m;
            }
        }
        if !epochs.majority_mask(slot, covered_mask) {
            let covered: Vec<usize> = (0..64).filter(|i| (covered_mask & (1u64 << i)) != 0).collect();
            return Err(format!(
                "G6b content custody: slot {slot} refs {refs:?} covered durably only at {covered:?} of members {members:?}"
            ));
        }
        Ok(())
    }

    /// Checks G6b for every decided slot across all replicas' durable disks.
    pub fn check_decided(
        &mut self,
        epochs: &Epochs,
        decided: &BTreeMap<u64, (u32, u64, u64, u64)>,
    ) -> Result<(), String> {
        if !self.dirty && decided.len() == self.known_decided && epochs.applied.len() == self.known_epochs {
            return Ok(());
        }
        if decided.len() != self.known_decided {
            let mut seen = self.decided_seen;
            for (&slot, val) in decided.range(seen..) {
                if !self.decided_refs.contains_key(&slot)
                    && let Some(refs) = self.disks.iter().find_map(|d| d.value_refs.get(val))
                    && !refs.is_empty()
                {
                    self.decided_refs.insert(slot, refs.clone());
                    self.pending_slots.push(slot);
                }
                if slot == seen {
                    seen += 1;
                }
            }
            self.decided_seen = seen;
        }
        if self.recheck_all || epochs.applied.len() != self.known_epochs {
            for (&slot, refs) in &self.decided_refs {
                self.verify_slot(epochs, slot, refs)?;
            }
            self.pending_slots.clear();
            self.recheck_all = false;
        } else if !self.pending_slots.is_empty() {
            let slots = core::mem::take(&mut self.pending_slots);
            for slot in slots {
                if let Some(refs) = self.decided_refs.get(&slot) {
                    self.verify_slot(epochs, slot, refs)?;
                }
            }
        }
        self.dirty = false;
        self.known_decided = decided.len();
        self.known_epochs = epochs.applied.len();
        Ok(())
    }
}

/// Replays every replica's disk from scratch and checks both G6a and G6b.
pub fn check_disks(
    epochs: &Epochs,
    disks: &[&[Bytes]],
    decided: &BTreeMap<u64, (u32, u64, u64, u64)>,
) -> Result<(), String> {
    let mut c = Custody::new(disks.len());
    for (i, disk) in disks.iter().enumerate() {
        c.on_replace(i, disk)?;
    }
    c.check_decided(epochs, decided)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;
    use std::collections::BTreeSet;

    fn crc32c(bytes: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &b in bytes {
            crc ^= u32::from(b);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0x82f6_3b78 & mask);
            }
        }
        !crc
    }

    fn seal(kind: u8, body: &[u8]) -> Bytes {
        let mut out = Vec::with_capacity(13 + body.len());
        out.put_slice(b"QR");
        out.put_u8(4);
        out.put_u8(0);
        out.put_u32_le(0);
        out.put_u8(kind);
        out.put_u32_le(body.len() as u32);
        out.put_slice(body);
        let mut crc_input = Vec::with_capacity(4 + 5 + body.len());
        crc_input.extend_from_slice(&out[0..4]);
        crc_input.extend_from_slice(&out[8..]);
        let crc = crc32c(&crc_input);
        out[4..8].copy_from_slice(&crc.to_le_bytes());
        Bytes::from(out)
    }

    fn put_value(out: &mut Vec<u8>, value: &[u8]) {
        out.put_u32_le(value.len() as u32);
        out.put_slice(value);
    }

    fn put_proposal(out: &mut Vec<u8>, slot: u64, value: &[u8]) {
        out.put_u64_le(1); // priority
        out.put_u32_le(0); // origin
        out.put_u64_le(1); // incarnation
        out.put_u64_le(slot); // seq
        put_value(out, value);
    }

    fn ref_batch(refs: &[(DataIdView, &[u8])]) -> Bytes {
        let mut out = Vec::with_capacity(4 + refs.len() * 33);
        let flag = if refs.is_empty() { 0 } else { 1u32 << 30 };
        out.put_u32_le((refs.len() as u32) | flag);
        for &(id, bytes) in refs {
            out.put_u32_le(id.origin);
            out.put_u64_le(id.incarnation);
            out.put_u64_le(id.seq);
            out.put_u8(3);
            out.put_u32_le(8);
            out.put_u32_le(bytes.len() as u32);
            out.put_u32_le(crc32c(bytes));
        }
        Bytes::from(out)
    }

    fn incarnation_record(incarnation: u64) -> Bytes {
        let mut body = Vec::new();
        body.put_u64_le(incarnation);
        seal(1, &body)
    }

    fn data_record(id: DataIdView, bytes: Bytes) -> Bytes {
        let mut body = Vec::new();
        body.put_u32_le(id.origin);
        body.put_u64_le(id.incarnation);
        body.put_u64_le(id.seq);
        put_value(&mut body, &bytes);
        seal(7, &body)
    }

    fn recorder_record(
        slot: u64,
        first: Option<Bytes>,
        agg: Option<Bytes>,
        prev_agg: Option<Bytes>,
    ) -> Bytes {
        let mut body = Vec::new();
        body.put_u64_le(slot);
        body.put_u32_le(4);
        for field in [first, agg, prev_agg] {
            match field {
                None => body.put_u8(0),
                Some(v) => {
                    body.put_u8(1);
                    put_proposal(&mut body, slot, &v);
                }
            }
        }
        seal(6, &body)
    }

    fn decided_record(slot: u64, value: Bytes) -> Bytes {
        let mut body = Vec::new();
        body.put_u64_le(slot);
        put_proposal(&mut body, slot, &value);
        seal(4, &body)
    }

    fn compacted_record(through: u64) -> Bytes {
        let mut body = Vec::new();
        body.put_u64_le(through);
        put_value(&mut body, &[]);
        seal(5, &body)
    }

    fn proposal_value(slot: u64, value: Bytes) -> (u32, u64, u64, u64) {
        (0, 1, slot, inspect::fast_hash64(&value))
    }

    fn id(origin: u32, seq: u64) -> DataIdView {
        DataIdView { origin, incarnation: 1, seq }
    }

    fn epochs(members: Vec<usize>) -> Epochs {
        Epochs { initial: members, applied: BTreeMap::new() }
    }

    #[test]
    fn g6a_accepts_recorder_when_data_precedes_it() {
        let d1 = id(1, 0);
        let d2 = id(2, 0);
        let b1 = b"batch-one";
        let b2 = b"batch-two";
        let v1 = ref_batch(&[(d1, b1)]);
        let v2 = ref_batch(&[(d1, b1), (d2, b2)]);
        let disk = vec![
            incarnation_record(1),
            data_record(d1, Bytes::from_static(b1)),
            data_record(d2, Bytes::from_static(b2)),
            recorder_record(0, Some(v1.clone()), Some(v2), Some(v1)),
        ];
        let mut c = Custody::new(1);
        assert!(c.on_replace(0, &disk).is_ok());

        // Incremental append yields the identical DiskCustody.
        let mut inc = Custody::new(1);
        for rec in &disk {
            inc.on_append(0, std::slice::from_ref(rec)).unwrap();
        }
        assert_eq!(inc.disks[0], c.disks[0]);
    }

    #[test]
    fn g6a_rejects_recorder_with_missing_data() {
        let d1 = id(1, 0);
        let d2 = id(2, 0);
        let v1 = ref_batch(&[(d1, b"hello")]);
        let v2 = ref_batch(&[(d2, b"world")]);

        // Missing in `first` at index 0.
        let err = inspect::custody(&[recorder_record(0, Some(v1.clone()), None, None)]).unwrap_err();
        assert!(err.contains("record 0"), "{err}");
        let mut c = Custody::new(1);
        let err = c.on_replace(0, &[recorder_record(0, Some(v1.clone()), None, None)]).unwrap_err();
        assert!(err.starts_with("G6a content custody"), "{err}");
        assert!(err.contains("record 0"), "{err}");

        // Missing in `agg` at index 1.
        let disk = vec![incarnation_record(1), recorder_record(0, None, Some(v1.clone()), None)];
        let err = c.on_replace(0, &disk).unwrap_err();
        assert!(err.starts_with("G6a content custody") && err.contains("record 1"), "{err}");

        // Missing in `prev_agg` at index 2 even when `first` is present.
        let disk = vec![
            incarnation_record(1),
            data_record(d1, Bytes::from_static(b"hello")),
            recorder_record(0, Some(v1), None, Some(v2)),
        ];
        let err = c.on_replace(0, &disk).unwrap_err();
        assert!(err.starts_with("G6a content custody") && err.contains("record 2"), "{err}");
    }

    #[test]
    fn g6a_rejects_data_written_after_recorder() {
        let d1 = id(1, 0);
        let v1 = ref_batch(&[(d1, b"payload")]);
        let disk = vec![
            incarnation_record(1),
            recorder_record(0, Some(v1), None, None),
            data_record(d1, Bytes::from_static(b"payload")),
        ];
        let err = check_disks(&epochs(vec![0]), &[&disk], &BTreeMap::new()).unwrap_err();
        assert!(err.starts_with("G6a content custody"), "{err}");
        assert!(err.contains("record 1"), "{err}");
    }

    #[test]
    fn g6a_rejects_mismatched_data_bytes() {
        let d1 = id(1, 0);
        let v1 = ref_batch(&[(d1, b"expected")]);
        let disk =
            vec![data_record(d1, Bytes::from_static(b"different")), recorder_record(0, Some(v1), None, None)];
        let err = check_disks(&epochs(vec![0]), &[&disk], &BTreeMap::new()).unwrap_err();
        assert!(err.starts_with("G6a content custody") && err.contains("record 1"), "{err}");
    }

    #[test]
    fn g6a_allows_decided_without_local_data_on_single_disk() {
        let d1 = id(1, 0);
        let v1 = ref_batch(&[(d1, b"batch")]);
        let disk = vec![decided_record(0, v1)];
        let parsed = inspect::custody(&disk).unwrap();
        assert_eq!(parsed.decided.get(&0), Some(&vec![d1]));
        assert!(parsed.data.is_empty());
    }

    #[test]
    fn g6b_requires_majority_durable_data_or_floor() {
        let d1 = id(1, 0);
        let b1 = b"batch-data";
        let v1 = ref_batch(&[(d1, b1)]);
        let e = epochs(vec![0, 1, 2]);
        let decided_only = vec![decided_record(0, v1.clone())];
        let with_data = vec![data_record(d1, Bytes::from_static(b1)), decided_record(0, v1.clone())];
        let empty: Vec<Bytes> = Vec::new();

        // Only 1 of 3 holds Data -> must fail G6b.
        let err = check_disks(&e, &[&with_data, &decided_only, &empty], &BTreeMap::new()).unwrap_err();
        assert!(err.starts_with("G6b content custody"), "{err}");

        // 2 of 3 hold Data -> passes.
        assert!(check_disks(&e, &[&with_data, &with_data, &decided_only], &BTreeMap::new()).is_ok());

        // 1 holds Data + 1 compacted through slot 0 (floor = 1 > 0) -> 2 of 3 -> passes.
        let compacted0 = vec![compacted_record(0)];
        assert!(check_disks(&e, &[&with_data, &compacted0, &decided_only], &BTreeMap::new()).is_ok());

        // Boundary: slot 1 decided, compacted through slot 0 (floor = 1, not > 1) -> fails.
        let dec1_only = vec![decided_record(1, v1.clone())];
        let with_data1 = vec![data_record(d1, Bytes::from_static(b1)), decided_record(1, v1)];
        let err = check_disks(&e, &[&with_data1, &compacted0, &dec1_only], &BTreeMap::new()).unwrap_err();
        assert!(err.starts_with("G6b content custody"), "{err}");
    }

    #[test]
    fn g6b_requires_every_ref_of_slot_at_each_covering_member() {
        let d1 = id(1, 0);
        let d2 = id(2, 0);
        let v = ref_batch(&[(d1, b"aaa"), (d2, b"bbb")]);
        let e = epochs(vec![0, 1, 2]);
        let n0 = vec![
            data_record(d1, Bytes::from_static(b"aaa")),
            data_record(d2, Bytes::from_static(b"bbb")),
            decided_record(0, v),
        ];
        let n1 = vec![data_record(d1, Bytes::from_static(b"aaa"))];
        let n2 = vec![data_record(d2, Bytes::from_static(b"bbb"))];
        // Only n0 holds both d1 and d2 -> minority -> must fail G6b.
        let err = check_disks(&e, &[&n0, &n1, &n2], &BTreeMap::new()).unwrap_err();
        assert!(err.starts_with("G6b content custody"), "{err}");
    }

    #[test]
    fn g6b_uses_slot_epoch_members() {
        let d1 = id(1, 0);
        let b1 = b"epoch-batch";
        let v = ref_batch(&[(d1, b1)]);
        let mut e = epochs(vec![0, 1, 2]);
        e.applied.insert(1, (5, vec![2, 3, 4]));

        let has = vec![data_record(d1, Bytes::from_static(b1))];
        let dec = vec![decided_record(5, v)];
        let empty: Vec<Bytes> = Vec::new();

        // Old members 0, 1 hold data, only 2 of new members [2, 3, 4] holds it -> fails G6b.
        let err = check_disks(&e, &[&has, &has, &has, &dec, &empty], &BTreeMap::new()).unwrap_err();
        assert!(err.starts_with("G6b content custody"), "{err}");

        // New members 3 and 4 hold data (2 of 3 in [2, 3, 4]) -> passes even if 0, 1, 2 lack it.
        assert!(check_disks(&e, &[&empty, &empty, &dec, &has, &has], &BTreeMap::new()).is_ok());
    }

    #[test]
    fn g6b_detects_minority_via_history_decided_before_decided_record_persists() {
        let d1 = id(1, 0);
        let b1 = b"in-flight-decision";
        let v = ref_batch(&[(d1, b1)]);
        let e = epochs(vec![0, 1, 2]);
        let mut decided = BTreeMap::new();
        decided.insert(0, proposal_value(0, v.clone()));

        let rec_disk = vec![data_record(d1, Bytes::from_static(b1)), recorder_record(0, Some(v), None, None)];
        let empty: Vec<Bytes> = Vec::new();

        // Only n0 has Data+Recorder (no Decided record anywhere yet) -> minority -> fails G6b.
        let err = check_disks(&e, &[&rec_disk, &empty, &empty], &decided).unwrap_err();
        assert!(err.starts_with("G6b content custody"), "{err}");

        // n0 and n1 both have Data+Recorder -> majority -> passes.
        assert!(check_disks(&e, &[&rec_disk, &rec_disk, &empty], &decided).is_ok());
    }

    #[test]
    fn g6b_catches_checkpoint_that_drops_referenced_data() {
        let d1 = id(1, 0);
        let b1 = b"checkpoint-data";
        let v = ref_batch(&[(d1, b1)]);
        let e = epochs(vec![0, 1, 2]);
        let with_data = vec![data_record(d1, Bytes::from_static(b1)), decided_record(0, v.clone())];
        let dropped = vec![decided_record(0, v)];

        let mut c = Custody::new(3);
        c.on_replace(0, &with_data).unwrap();
        c.on_replace(1, &with_data).unwrap();
        c.on_replace(2, &dropped).unwrap();
        c.check_decided(&e, &BTreeMap::new()).unwrap();

        // n1 replaces its disk with a checkpoint that omits Data without advancing floor.
        c.on_replace(1, &dropped).unwrap();
        let err = c.check_decided(&e, &BTreeMap::new()).unwrap_err();
        assert!(err.starts_with("G6b content custody"), "{err}");
    }

    #[test]
    fn inline_batch_bytes_draws_all_three_values_across_seeds() {
        let mut seen = BTreeSet::new();
        for seed in 0..20 {
            for node in 0..3 {
                seen.insert(crate::config::inline_batch_bytes(seed, node));
            }
        }
        assert_eq!(seen, BTreeSet::from([64, 256, u32::MAX]));
    }
}
