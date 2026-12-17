//! Leader placement decisions, from injected round trips and write counts.

mod exploration;
mod membership;
mod moves;

pub(super) use alloc::vec::Vec;
pub(super) use bytes::Bytes;

use super::placement::{Exclusion, Led, PROBE_INTERVAL, Periods, Placement, Target, TickInput, WRITE_FLOOR};
use super::*;
pub(super) use crate::api::{Config, Input, MemberView};
pub(super) use crate::batch::{self, Entry, Item, Kind, Piece};
pub(super) use crate::codec::{Body, Envelope, Message};
pub(super) use crate::core_state::CoreState;
pub(super) use crate::proposal::Proposal;
pub(super) use crate::schedule::Schedule;
pub(super) use crate::types::{NodeId, PersistId, ProposalId, Slot, Timestamp};

const MS: u64 = 1_000_000;
const SUSTAIN: u64 = 180 * PROBE_INTERVAL;
const HOLD: u64 = 600 * PROBE_INTERVAL;
const PERIODS: Periods = Periods { sustain: SUSTAIN, hold: HOLD };
/// A round trip a member does not report.
const UNKNOWN: u64 = u64::MAX;

/// Round trips in ms: us-east, us-west, eu-west, ap-ne, sa-east (`wan_leaders`).
const WAN: [[u64; 5]; 5] = [
    [0, 70, 80, 180, 120],
    [70, 0, 140, 110, 170],
    [80, 140, 0, 230, 190],
    [180, 110, 230, 0, 300],
    [120, 170, 190, 300, 0],
];

/// Standalone `Placement` unit-test harness (`me` leading with `order`).
struct Unit {
    me: NodeId,
    order: Vec<NodeId>,
    placement: Placement,
    last_move: Option<Vec<u32>>,
    next_id: u64,
}

impl Unit {
    fn new(me: u32, order: &[u32]) -> Self {
        let members: Vec<NodeId> = order.iter().copied().map(NodeId).collect();
        Self {
            me: NodeId(me),
            order: members,
            placement: Placement::new(Timestamp(0), NodeId(order[0])),
            last_move: None,
            next_id: 0,
        }
    }

    fn round(&mut self, t: u64, rtt: &[&[u64]], writes: &[(u32, u64)]) -> Option<Vec<u32>> {
        let now = Timestamp(t);
        seed_rtts(&mut self.placement, self.me, now, rtt);
        self.placement.seed_writes(now, writes.iter().map(|&(o, n)| (NodeId(o), n)));
        let out = self.placement.tick(TickInput {
            now,
            me: self.me,
            incarnation: 1,
            periods: PERIODS,
            applied_members: &self.order,
            committed_order: &self.order,
            may_move: self.order[0] == self.me,
            probe_peers: true,
            max_table_entries: usize::MAX,
        });
        if let Some(order) = out.move_order {
            let id = ProposalId(self.next_id);
            self.next_id += 1;
            self.placement.on_submitted(id);
            let moved: Vec<u32> = order.into_iter().map(|n| n.0).collect();
            self.last_move = Some(moved.clone());
            Some(moved)
        } else {
            None
        }
    }

    fn rounds(&mut self, from: u64, secs: u64, rtt: &[&[u64]], writes: &[(u32, u64)]) -> u64 {
        let mut t = from;
        for _ in 0..secs {
            self.round(t, rtt, writes);
            t += PROBE_INTERVAL;
        }
        t
    }

    fn moved(&self) -> Option<&[u32]> {
        self.last_move.as_deref()
    }

    fn first(&self) -> Option<u32> {
        self.last_move.as_ref().map(|o| o[0])
    }

    fn led(&mut self, member: u32, ms: u64, rounds: u64, at: u64) {
        self.placement.seed_led(NodeId(member), make_led(ms, rounds, at));
    }
}

fn seed_rtts(p: &mut Placement, me: NodeId, now: Timestamp, rtt: &[&[u64]]) {
    let me_idx = me.0 as usize;
    for (a, row) in rtt.iter().enumerate() {
        let table: Vec<(NodeId, u64)> = row
            .iter()
            .enumerate()
            .filter(|(b, ms)| *b != a && **ms != UNKNOWN)
            .map(|(b, ms)| (NodeId(b as u32), ms * MS))
            .collect();
        if a == me_idx {
            for (n, v) in table {
                p.seed_rtt(n, v, now);
            }
        } else if !table.is_empty() {
            // A member that reports nothing has sent no table.
            p.seed_table(NodeId(a as u32), table, now);
        }
    }
}

/// Replica `me` of `members`, leading with `order`, placement on.
fn leader(me: u32, order: &[u32]) -> Replica {
    let members: Vec<NodeId> = order.iter().copied().map(NodeId).collect();
    let mut cfg = Config::new([3; 16], NodeId(me), members.clone(), [9; 32]);
    cfg.leader_order = members;
    cfg.placement = Some(crate::api::PlacementConfig::default());
    let mut r = Replica::bootstrap(cfg, Timestamp(0)).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
    r.handle(Timestamp(0), Input::Persisted(PersistId(0))).unwrap();
    r.poll_actions(&mut out);
    r
}

/// One probe round at `t` on a full `Replica`.
fn round(r: &mut Replica, t: u64, rtt: &[&[u64]], writes: &[(u32, u64)]) {
    let now = Timestamp(t);
    let p = r.placement.as_mut().unwrap();
    seed_rtts(p, r.me, now, rtt);
    p.seed_writes(now, writes.iter().map(|&(o, n)| (NodeId(o), n)));
    r.handle_timeout(now).unwrap();
    let mut out = Vec::new();
    r.poll_actions(&mut out);
}

/// Rounds once a second from `from` for `secs` seconds; the time after the last one.
fn rounds(r: &mut Replica, from: u64, secs: u64, rtt: &[&[u64]], writes: &[(u32, u64)]) -> u64 {
    let mut t = from;
    for _ in 0..secs {
        round(r, t, rtt, writes);
        t += PROBE_INTERVAL;
    }
    t
}

/// The order placement submitted on `r`, if any.
fn moved(r: &Replica) -> Option<Vec<u32>> {
    let id = r.placement.as_ref()?.moving()?;
    let item = r
        .entries
        .pending()
        .iter()
        .find_map(|p| match p {
            Piece::Entry(i) if i.entry.id == id => Some(i.entry.payload.clone()),
            _ => None,
        })
        .or_else(|| {
            r.entries
                .batches()
                .values()
                .flat_map(|b| batch::changes(&b.value))
                .find(|(k, _)| k.2 == id)
                .map(|(_, p)| p)
        })
        .or_else(|| r.entries.forwarded().get(&id).map(|(i, _)| i.entry.payload.clone()))?;
    let (_, order) = crate::schedule::decode_change(&item)?;
    Some(order.into_iter().map(|n| n.0).collect())
}

fn wan() -> Vec<&'static [u64]> {
    WAN.iter().map(|r| &r[..]).collect()
}

fn three(x: u64) -> [[u64; 3]; 3] {
    [[0, 100, 100], [100, 0, x], [100, x, 0]]
}

fn rows(m: &[[u64; 3]; 3]) -> Vec<&[u64]> {
    m.iter().map(|r| &r[..]).collect()
}

/// Three members 2 ms apart, every one writing.
const LAN: [[u64; 3]; 3] = [[0, 2, 2], [2, 0, 2], [2, 2, 0]];
const ALL: [(u32, u64); 3] = [(0, 10), (1, 10), (2, 10)];

/// `rounds` samples of the writers' tail around `ms` (±1 ms) over the sustained period up to `at`.
fn make_led(ms: u64, rounds: u64, at: u64) -> Led {
    let mut l = Led::default();
    l.add(ms * 1_000, Timestamp(at.saturating_sub(SUSTAIN)));
    for k in 0..rounds {
        l.add(ms * 1_000 + if k % 2 == 0 { 1_000 } else { 0 }, Timestamp(at));
    }
    l.add(ms * 1_000 - 1_000, Timestamp(at));
    l
}

/// Replica 0 leading, its tenure measured at `ms`.
fn explored_unit(ms: u64, others: &[(u32, u64, u64)]) -> Unit {
    let mut u = Unit::new(0, &[0, 1, 2]);
    u.led(0, ms, 20, SUSTAIN);
    for &(m, ms, at) in others {
        u.led(m, ms, 20, at);
    }
    u
}

#[test]
fn placement_note_rtt_same_timestamp_and_non_member_quorum_rtt_estimate() {
    let mut p = Placement::new(Timestamp(0), NodeId(0));
    p.note_rtt(Timestamp(10), NodeId(1), 80 * MS);
    // Re-noting at identical timestamp must update EWMA (80 - 10 + 20 = 90ms), not drop the sample.
    p.note_rtt(Timestamp(10), NodeId(1), 160 * MS);
    assert_eq!(p.quorum_rtt_estimate(Timestamp(10), NodeId(0), &[NodeId(0), NodeId(1)]), Some(90 * MS));

    // Non-member view over 5 members: needed_peers = 5 / 2 + 1 = 3 -> sorted[2] = 30ms.
    let mut non_member = Placement::new(Timestamp(0), NodeId(0));
    for (id, rtt) in [(0u32, 50 * MS), (1, 10 * MS), (2, 40 * MS), (3, 20 * MS), (4, 30 * MS)] {
        non_member.note_rtt(Timestamp(10), NodeId(id), rtt);
    }
    let members = [NodeId(0), NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
    assert_eq!(non_member.quorum_rtt_estimate(Timestamp(10), NodeId(99), &members), Some(30 * MS));
}
