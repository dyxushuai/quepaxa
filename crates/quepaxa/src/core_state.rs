//! The replica state an application snapshot must carry so that a replica restored from
//! it filters and leads exactly like one that applied the whole log.

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use crate::codec::{DecodeError, Reader};
use crate::dedup::Dedup;
use crate::schedule::{MAX_MEMBERS, Schedule};
use crate::types::NodeId;

/// Only this version is read; earlier ones are rejected (no compatibility before 1.0).
const VERSION: u8 = 6;
const FLAG_HAS_EXT: u8 = 0x01;
const CRITICAL_MASK: u8 = 0xF0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CoreState {
    pub cluster_id: [u8; 16],
    /// First slot the state does not cover.
    pub next: u64,
    /// `Config::leaders` of the replica that built the state; a replica configured with
    /// another order must not adopt it.
    pub leaders: Vec<NodeId>,
    pub schedule: Schedule,
    pub dedup: Dedup,
}

impl CoreState {
    pub fn encode(&self) -> Bytes {
        let mut out = Vec::new();
        out.put_u8(VERSION);
        out.put_u8(0); // flags
        out.put_slice(&self.cluster_id);
        out.put_u64_le(self.next);
        out.put_u32_le(self.leaders.len() as u32);
        for n in &self.leaders {
            out.put_u32_le(n.0);
        }
        self.schedule.encode(&mut out);
        self.dedup.encode(&mut out);
        Bytes::from(out)
    }

    pub fn decode(
        buf: &Bytes,
        members: &[NodeId],
        expected_cluster_id: [u8; 16],
    ) -> Result<Self, DecodeError> {
        let mut r = Reader::new(buf);
        let version = r.u8()?;
        if version != VERSION {
            return Err(DecodeError::BadVersion);
        }
        let flags = r.u8()?;
        if flags & CRITICAL_MASK != 0 {
            return Err(DecodeError::BadTag);
        }
        let mut cluster_id = [0u8; 16];
        cluster_id.copy_from_slice(r.take(16)?);
        if cluster_id != expected_cluster_id {
            return Err(DecodeError::WrongCluster);
        }
        let next = r.u64()?;
        let mut by_id = members.to_vec();
        by_id.sort_unstable();
        let n = r.u32()? as usize;
        if n != members.len() {
            return Err(DecodeError::BadTag);
        }
        r.checked_count(n, 4)?;
        let leaders: Vec<NodeId> = (0..n).map(|_| r.u32().map(NodeId)).collect::<Result<_, _>>()?;
        let mut sorted = leaders.clone();
        sorted.sort_unstable();
        if sorted != by_id {
            return Err(DecodeError::BadTag);
        }
        let schedule = Schedule::decode(&mut r, members)?;
        if !schedule.fits(next) {
            return Err(DecodeError::BadTag);
        }
        let dedup = Dedup::decode(&mut r)?;
        if flags & FLAG_HAS_EXT != 0 {
            let ext_len = r.u16()? as usize;
            r.take(ext_len)?;
        }
        r.finish()?;
        Ok(Self { cluster_id, next, leaders, schedule, dedup })
    }

    pub fn decode_for_recovery(buf: &Bytes) -> Result<Self, DecodeError> {
        let mut r = Reader::new(buf);
        let version = r.u8()?;
        if version != VERSION {
            return Err(DecodeError::BadVersion);
        }
        let flags = r.u8()?;
        if flags & CRITICAL_MASK != 0 {
            return Err(DecodeError::BadTag);
        }
        let mut cluster_id = [0u8; 16];
        cluster_id.copy_from_slice(r.take(16)?);
        let next = r.u64()?;
        let n = r.u32()? as usize;
        if n == 0 || n > MAX_MEMBERS {
            return Err(DecodeError::BadTag);
        }
        r.checked_count(n, 4)?;
        let mut leaders = Vec::with_capacity(n);
        for _ in 0..n {
            let id = NodeId(r.u32()?);
            if leaders.contains(&id) {
                return Err(DecodeError::BadTag);
            }
            leaders.push(id);
        }
        let schedule = Schedule::decode(&mut r, &leaders)?;
        if !schedule.fits(next) {
            return Err(DecodeError::BadTag);
        }
        let dedup = Dedup::decode(&mut r)?;
        if flags & FLAG_HAS_EXT != 0 {
            let ext_len = r.u16()? as usize;
            r.take(ext_len)?;
        }
        r.finish()?;
        Ok(Self { cluster_id, next, leaders, schedule, dedup })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ProposalId, Slot};

    const CLUSTER: [u8; 16] = [0xAB; 16];

    fn members() -> Vec<NodeId> {
        (0..3).map(NodeId).collect()
    }

    #[test]
    fn round_trips_after_rotations_and_dedup_activity() {
        let mut schedule = Schedule::new(&members());
        for slot in 0..20 {
            schedule.observe(Slot(slot), NodeId(2), crate::schedule::BatchKind::Normal);
        }
        let mut dedup = Dedup::default();
        for id in [0, 1, 5, 9] {
            dedup.first_time(NodeId(1), 3, ProposalId(id));
        }
        let state = CoreState {
            cluster_id: CLUSTER,
            next: 20,
            leaders: alloc::vec![NodeId(2), NodeId(0), NodeId(1)],
            schedule,
            dedup,
        };
        let encoded = state.encode();
        assert_eq!(CoreState::decode(&encoded, &members(), CLUSTER), Ok(state.clone()));
        assert_eq!(CoreState::decode_for_recovery(&encoded), Ok(state));
    }

    #[test]
    fn rejects_wrong_cluster_and_critical_flags_and_skips_ext() {
        let state = CoreState {
            cluster_id: CLUSTER,
            next: 4,
            leaders: members(),
            schedule: Schedule::new(&members()),
            dedup: Dedup::default(),
        };
        let encoded = state.encode();
        assert_eq!(CoreState::decode(&encoded, &members(), [0xCD; 16]), Err(DecodeError::WrongCluster));
        assert_eq!(CoreState::decode_for_recovery(&encoded), Ok(state.clone()));

        let mut critical = encoded.to_vec();
        critical[1] = 0x10;
        assert_eq!(
            CoreState::decode(&Bytes::from(critical.clone()), &members(), CLUSTER),
            Err(DecodeError::BadTag)
        );
        assert_eq!(CoreState::decode_for_recovery(&Bytes::from(critical)), Err(DecodeError::BadTag));

        let mut with_ext = encoded.to_vec();
        with_ext[1] = FLAG_HAS_EXT;
        with_ext.extend_from_slice(&3u16.to_le_bytes());
        with_ext.extend_from_slice(b"ext");
        assert_eq!(CoreState::decode(&Bytes::from(with_ext.clone()), &members(), CLUSTER), Ok(state.clone()));
        assert_eq!(CoreState::decode_for_recovery(&Bytes::from(with_ext)), Ok(state));
    }

    #[test]
    fn rejects_a_schedule_ahead_of_its_snapshot() {
        let mut schedule = Schedule::new(&members());
        for slot in 0..20 {
            schedule.observe(Slot(slot), NodeId(2), crate::schedule::BatchKind::Normal);
        }
        let state = |next| CoreState {
            cluster_id: CLUSTER,
            next,
            leaders: members(),
            schedule: schedule.clone(),
            dedup: Dedup::default(),
        };
        assert!(CoreState::decode(&state(20).encode(), &members(), CLUSTER).is_ok());
        assert_eq!(CoreState::decode(&state(5).encode(), &members(), CLUSTER), Err(DecodeError::BadTag));
    }

    #[test]
    fn rejects_a_schedule_naming_strangers() {
        let state = CoreState {
            cluster_id: CLUSTER,
            next: 1,
            leaders: members(),
            schedule: Schedule::new(&members()),
            dedup: Dedup::default(),
        };
        let others: Vec<NodeId> = (5..8).map(NodeId).collect();
        assert!(CoreState::decode(&state.encode(), &others, CLUSTER).is_err());
    }

    #[test]
    fn decode_for_recovery_checks_leader_count_bounds() {
        let mut hdr = Vec::new();
        hdr.push(VERSION);
        hdr.push(0);
        hdr.extend_from_slice(&CLUSTER);
        hdr.extend_from_slice(&1u64.to_le_bytes());

        let mut zero = hdr.clone();
        zero.extend_from_slice(&0u32.to_le_bytes());
        assert_eq!(CoreState::decode_for_recovery(&Bytes::from(zero)), Err(DecodeError::BadTag));

        let mut max_ok = hdr.clone();
        max_ok.extend_from_slice(&(MAX_MEMBERS as u32).to_le_bytes());
        for i in 0..MAX_MEMBERS as u32 {
            max_ok.extend_from_slice(&i.to_le_bytes());
        }
        assert_eq!(CoreState::decode_for_recovery(&Bytes::from(max_ok)), Err(DecodeError::Truncated));

        let mut over = hdr;
        over.extend_from_slice(&((MAX_MEMBERS as u32) + 1).to_le_bytes());
        assert_eq!(CoreState::decode_for_recovery(&Bytes::from(over)), Err(DecodeError::BadTag));
    }

    #[test]
    fn decode_never_panics() {
        bolero::check!().for_each(|input: &[u8]| {
            let b = Bytes::copy_from_slice(input);
            let _ = CoreState::decode(&b, &members(), CLUSTER);
            let _ = CoreState::decode_for_recovery(&b);
        });
    }

    #[test]
    fn earlier_versions_are_rejected() {
        let state = CoreState {
            cluster_id: CLUSTER,
            next: 4,
            leaders: members(),
            schedule: Schedule::new(&members()),
            dedup: Dedup::default(),
        };
        let mut old = state.encode().to_vec();
        old[0] = VERSION - 1;
        assert_eq!(CoreState::decode(&Bytes::from(old), &members(), CLUSTER), Err(DecodeError::BadVersion));
    }

    #[test]
    fn a_leader_order_must_be_a_permutation_of_the_members() {
        for leaders in [alloc::vec![NodeId(0), NodeId(0), NodeId(1)], alloc::vec![NodeId(0), NodeId(1)]] {
            let state = CoreState {
                cluster_id: CLUSTER,
                next: 1,
                leaders,
                schedule: Schedule::new(&members()),
                dedup: Dedup::default(),
            };
            assert!(CoreState::decode(&state.encode(), &members(), CLUSTER).is_err());
        }
    }
}
