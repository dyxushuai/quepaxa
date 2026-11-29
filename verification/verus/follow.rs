// crates/quepaxa/src/replica/follow.rs (`Follow`), ported to Verus
// (verification/verus/prove.sh checks it).
//
// Proved, for every sequence of `arm`, `arm_if_idle`, `postpone`, `stop`, `prefer`,
// `on_heard`, `deadline`, and `fire` calls:
// (a) `idle_polls <= IDLE_PROBE_EVERY` and every `Alternate(target)` poll picks `target`
//     distinct from `peer` (when `peers` has distinct elements, e.g., unique voting members);
// (b) `deadline(outside, interval)` is `None` whenever `!outside || interval == 0`;
// (c) `on_heard(from, false, ...)` never cancels or postpones `Poll::Primary` (when
//     `peer == Some(p)` with `from != p`) or `Poll::Alternate(t)` (when `from != t`);
// (d) `fire(now, interval, outside, peers)` returns only members in `peers`, stops when
//     `!outside || interval == 0`, and replaces a removed `peer` on the next due tick.
//
// Departures from the original's code are marked DEV.
use vstd::prelude::*;

verus! {

pub const IDLE_PROBE_EVERY: u8 = 4;

pub open spec fn after(t: u64, n: u64) -> u64 {
    if t as int + n as int > u64::MAX as int { u64::MAX } else { (t + n) as u64 }
}

// DEV: `Timestamp::after` (`saturating_add`) spelled out for Verus.
fn after_exec(t: u64, n: u64) -> (r: u64)
    ensures r == after(t, n),
{
    if t > u64::MAX - n { u64::MAX } else { t + n }
}

pub open spec fn all_distinct(s: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < s.len() && 0 <= j < s.len() && i != j ==> s[i] != s[j]
}

fn contains_exec(peers: &Vec<u64>, p: u64) -> (r: bool)
    ensures r == peers@.contains(p),
{
    let mut i: usize = 0;
    while i < peers.len()
        invariant
            0 <= i <= peers.len(),
            forall|k: int| 0 <= k < i as int ==> peers@[k] != p,
        decreases peers.len() - i,
    {
        if peers[i] == p {
            return true;
        }
        i += 1;
    }
    false
}

fn position_exec(peers: &Vec<u64>, p: u64) -> (r: Option<usize>)
    ensures
        match r {
            Some(idx) => 0 <= idx < peers.len() && peers@[idx as int] == p,
            None => !peers@.contains(p),
        },
{
    let mut i: usize = 0;
    while i < peers.len()
        invariant
            0 <= i <= peers.len(),
            forall|k: int| 0 <= k < i as int ==> peers@[k] != p,
        decreases peers.len() - i,
    {
        if peers[i] == p {
            return Some(i);
        }
        i += 1;
    }
    None
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Poll {
    Idle,
    Primary,
    Alternate(u64),
}

pub struct Follow {
    pub next_at: Option<u64>,
    pub peer: Option<u64>,
    pub cursor: usize,
    pub poll: Poll,
    pub idle_polls: u8,
}

impl Follow {
    pub open spec fn inv(&self) -> bool {
        self.idle_polls <= IDLE_PROBE_EVERY
            && match self.poll {
                Poll::Idle => true,
                Poll::Primary => self.next_at.is_some(),
                Poll::Alternate(t) => self.next_at.is_some() && self.peer.is_some() && self.peer.unwrap() != t,
            }
    }

    pub fn new() -> (r: Self)
        ensures r.inv(), r.next_at.is_none(), r.poll == Poll::Idle,
    {
        Follow { next_at: None, peer: None, cursor: 0, poll: Poll::Idle, idle_polls: 0 }
    }

    pub fn arm(&mut self, now: u64, interval: u64)
        requires old(self).inv(),
        ensures final(self).inv(), final(self).next_at == Some(after(now, interval)), final(self).poll == Poll::Primary,
    {
        self.next_at = Some(after_exec(now, interval));
        self.poll = Poll::Primary;
        self.idle_polls = 0;
    }

    pub fn arm_if_idle(&mut self, now: u64, interval: u64)
        requires old(self).inv(),
        ensures final(self).inv(), final(self).next_at.is_some(),
    {
        if self.next_at.is_none() {
            self.next_at = Some(after_exec(now, interval));
            self.poll = Poll::Idle;
            self.idle_polls = 0;
        }
    }

    pub fn postpone(&mut self, now: u64, interval: u64)
        requires old(self).inv(),
        ensures final(self).inv(),
    {
        if self.next_at.is_some() {
            self.next_at = Some(after_exec(now, interval));
        }
    }

    pub fn stop(&mut self)
        ensures final(self).inv(), final(self).next_at.is_none(), final(self).poll == Poll::Idle,
    {
        self.next_at = None;
        self.poll = Poll::Idle;
        self.idle_polls = 0;
    }

    pub fn prefer(&mut self, from: u64)
        requires old(self).inv(), matches!(old(self).poll, Poll::Idle | Poll::Primary),
        ensures final(self).inv(), final(self).peer == Some(from),
    {
        self.peer = Some(from);
        self.idle_polls = 0;
    }

    pub fn on_heard(&mut self, from: u64, advanced: bool, now: u64, interval: u64)
        requires old(self).inv(),
        ensures
            final(self).inv(),
            !advanced && old(self).poll == Poll::Primary && old(self).peer.is_some()
                && old(self).peer.unwrap() != from
                ==> final(self).poll == Poll::Primary && final(self).peer == old(self).peer && final(self).next_at == old(self).next_at,
            !advanced && matches!(old(self).poll, Poll::Alternate(t) if t != from)
                ==> final(self).poll == old(self).poll && final(self).peer == old(self).peer && final(self).next_at == old(self).next_at,
    {
        if advanced {
            if !matches!(self.poll, Poll::Idle) || self.peer.is_none() {
                self.peer = Some(from);
            }
            self.poll = Poll::Idle;
            self.idle_polls = 0;
            self.next_at = Some(after_exec(now, interval));
            return;
        }
        match self.poll {
            Poll::Primary => {
                if self.peer.is_none() || self.peer.unwrap() == from {
                    if self.peer.is_none() {
                        self.peer = Some(from);
                    }
                    self.poll = Poll::Idle;
                    self.idle_polls = if self.idle_polls < IDLE_PROBE_EVERY {
                        self.idle_polls + 1
                    } else {
                        IDLE_PROBE_EVERY
                    };
                    self.next_at = Some(after_exec(now, interval));
                }
            }
            Poll::Alternate(target) => {
                if from == target {
                    self.poll = Poll::Idle;
                    self.idle_polls = 0;
                    self.next_at = Some(after_exec(now, interval));
                }
            }
            Poll::Idle => {
                if self.peer.is_none() {
                    self.peer = Some(from);
                }
                self.next_at = Some(after_exec(now, interval));
            }
        }
    }

    pub fn deadline(&self, outside: bool, interval: u64) -> (r: Option<u64>)
        requires self.inv(),
        ensures (!outside || interval == 0) ==> r.is_none(),
    {
        if outside && interval > 0 { self.next_at } else { None }
    }

    pub fn fire(&mut self, now: u64, interval: u64, outside: bool, peers: &Vec<u64>) -> (r: Option<u64>)
        requires old(self).inv(), all_distinct(peers@),
        ensures
            final(self).inv(),
            (!outside || interval == 0) ==> r.is_none() && final(self).next_at.is_none(),
            match r {
                Some(t) => peers@.contains(t),
                None => true,
            },
            outside && interval > 0 && old(self).next_at.is_some()
                && old(self).next_at.unwrap() <= now && peers.len() > 0
                ==> r.is_some()
                    && match old(self).peer {
                        Some(p) => !peers@.contains(p) ==> final(self).peer == r,
                        None => final(self).peer == r,
                    },
    {
        if !outside || interval == 0 {
            self.stop();
            return None;
        }
        match self.next_at {
            None => return None,
            Some(t) => {
                if t > now {
                    return None;
                }
            }
        }
        self.next_at = Some(after_exec(now, interval));
        if peers.len() == 0 {
            self.peer = None;
            self.poll = Poll::Idle;
            self.idle_polls = 0;
            return None;
        }
        let n = peers.len();
        match (self.peer, self.poll) {
            (Some(p), Poll::Idle) => {
                if contains_exec(peers, p) {
                    if self.idle_polls >= IDLE_PROBE_EVERY && n > 1 {
                        let old_idx = self.cursor % n;
                        let mut idx = old_idx;
                        if peers[idx] == p {
                            idx = (old_idx + 1) % n;
                            proof {
                                assert(((old_idx as int + 1) % (n as int)) != (old_idx as int))
                                    by (nonlinear_arith)
                                    requires 0 <= old_idx < n, n > 1;
                            }
                        }
                        self.cursor = (idx + 1) % n;
                        let target = peers[idx];
                        assert(target != p);
                        self.poll = Poll::Alternate(target);
                        self.idle_polls = 0;
                        return Some(target);
                    }
                    self.poll = Poll::Primary;
                    Some(p)
                } else {
                    let next = self.cursor % n;
                    self.cursor = (next + 1) % n;
                    let target = peers[next];
                    self.peer = Some(target);
                    self.poll = Poll::Primary;
                    self.idle_polls = 0;
                    Some(target)
                }
            }
            (Some(p), Poll::Alternate(_)) => {
                if contains_exec(peers, p) {
                    self.poll = Poll::Primary;
                    self.idle_polls = 0;
                    Some(p)
                } else {
                    let next = self.cursor % n;
                    self.cursor = (next + 1) % n;
                    let target = peers[next];
                    self.peer = Some(target);
                    self.poll = Poll::Primary;
                    self.idle_polls = 0;
                    Some(target)
                }
            }
            (Some(prev), Poll::Primary) => {
                let next = match position_exec(peers, prev) {
                    Some(i) => (i + 1) % n,
                    None => self.cursor % n,
                };
                self.cursor = (next + 1) % n;
                let target = peers[next];
                self.peer = Some(target);
                self.poll = Poll::Primary;
                self.idle_polls = 0;
                Some(target)
            }
            (None, _) => {
                let next = self.cursor % n;
                self.cursor = (next + 1) % n;
                let target = peers[next];
                self.peer = Some(target);
                self.poll = Poll::Primary;
                self.idle_polls = 0;
                Some(target)
            }
        }
    }
}

} // verus!
