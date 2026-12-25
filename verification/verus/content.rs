// crates/quepaxa/src/content.rs (`Store` loose cap, pin non-eviction, mismatch eviction,
// checkpoint written) and active-waiter fetch custody (`Replica::raise_floor_content` /
// `fetch_refs_after`), ported to Verus (verification/verus/prove.sh checks it).
//
// Proved:
// (a) `loose_total` equals the exact sum of `len` over unpinned entries (`!kept && slot < floor`)
//     and stays `<= cap` after every `insert`, `keep`, `release`, `evict_mismatched`, and
//     `raise_floor`;
// (b) no pinned entry (`kept || slot >= floor`) is ever evicted by `insert`, `release`,
//     `evict_mismatched`, or `raise_floor`;
// (c) `mark_checkpointed` marks `written` true iff `slot >= floor` without evicting pinned batches;
// (d) `raise_floor_fetches` syncs every fetch slot to its lowest active waiter (`waiter_slot >= floor`),
//     never dropping an active waiter whose previous stale slot fell below `floor` (#Bug Q1).
//
// DEV: modeled on one origin's entries in a `Vec` with distinct `id: u64` keys for solver tractability.
// `Store::with_caps` also enforces a `global_cap` across origins, and `Replica::emit_commits`
// fences on persistent batch decode failure instead of committing an empty batch.
use vstd::prelude::*;

verus! {

#[derive(Clone, Copy)]
pub struct Held {
    pub id: u64,
    pub len: u64,
    pub has_slot: bool,
    pub slot: u64,
    pub kept: bool,
    pub written: bool,
}

impl Held {
    pub open spec fn pinned(&self, floor: u64) -> bool {
        self.kept || (self.has_slot && self.slot >= floor)
    }

    fn pinned_exec(&self, floor: u64) -> (r: bool)
        ensures r == self.pinned(floor),
    {
        self.kept || (self.has_slot && self.slot >= floor)
    }
}

pub open spec fn sum_loose(s: Seq<Held>, floor: u64) -> int
    decreases s.len(),
{
    if s.len() == 0 {
        0
    } else {
        let last = s[s.len() - 1];
        let add = if last.pinned(floor) { 0 } else { last.len as int };
        sum_loose(s.drop_last(), floor) + add
    }
}

proof fn lemma_sum_loose_nonneg(s: Seq<Held>, floor: u64)
    ensures sum_loose(s, floor) >= 0,
    decreases s.len(),
{
    if s.len() > 0 {
        lemma_sum_loose_nonneg(s.drop_last(), floor);
    }
}

proof fn lemma_sum_loose_take_le(s: Seq<Held>, k: int, floor: u64)
    requires 0 <= k <= s.len(),
    ensures sum_loose(s.take(k), floor) <= sum_loose(s, floor),
    decreases s.len() - k,
{
    if k < s.len() {
        lemma_sum_loose_take_le(s, k + 1, floor);
        assert(s.take(k + 1).drop_last() =~= s.take(k));
    } else {
        assert(s.take(k) =~= s);
    }
}

proof fn lemma_sum_loose_all_pinned_or_zero(s: Seq<Held>, floor: u64)
    requires forall|k: int| 0 <= k < s.len() ==> (s[k].pinned(floor) || s[k].len == 0),
    ensures sum_loose(s, floor) == 0,
    decreases s.len(),
{
    if s.len() > 0 {
        let d = s.drop_last();
        assert forall|k: int| 0 <= k < d.len() implies (d[k].pinned(floor) || d[k].len == 0) by {
            assert(d[k] == s[k]);
        }
        lemma_sum_loose_all_pinned_or_zero(d, floor);
        let last = s[s.len() - 1];
        assert(last.pinned(floor) || last.len == 0);
    }
}

proof fn lemma_sum_loose_entry_le(s: Seq<Held>, idx: int, floor: u64)
    requires 0 <= idx < s.len(), !s[idx].pinned(floor),
    ensures s[idx].len as int <= sum_loose(s, floor),
    decreases s.len(),
{
    let n = s.len();
    lemma_sum_loose_nonneg(s.drop_last(), floor);
    if idx < n - 1 {
        lemma_sum_loose_entry_le(s.drop_last(), idx, floor);
    }
}

proof fn lemma_has_pinned_remove_unpinned(s: Seq<Held>, idx: int, floor: u64)
    requires 0 <= idx < s.len(), !s[idx].pinned(floor),
    ensures forall|pid: u64| has_pinned(s, pid, floor) ==> has_pinned(s.remove(idx), pid, floor),
{
    assert forall|pid: u64| has_pinned(s, pid, floor) implies has_pinned(s.remove(idx), pid, floor) by {
        let k = choose|k: int| 0 <= k < s.len() && s[k].id == pid && s[k].pinned(floor);
        if k < idx {
            assert(s.remove(idx)[k] == s[k]);
        } else {
            assert(k > idx);
            assert(s.remove(idx)[k - 1] == s[k]);
        }
    }
}

proof fn lemma_sum_loose_update(s: Seq<Held>, idx: int, v: Held, floor: u64)
    requires 0 <= idx < s.len(),
    ensures
        sum_loose(s.update(idx, v), floor)
            == sum_loose(s, floor)
                - (if s[idx].pinned(floor) { 0 } else { s[idx].len as int })
                + (if v.pinned(floor) { 0 } else { v.len as int }),
    decreases s.len(),
{
    let n = s.len();
    if idx == n - 1 {
        assert(s.update(idx, v).drop_last() =~= s.drop_last());
    } else {
        assert(s.update(idx, v).drop_last() =~= s.drop_last().update(idx, v));
        lemma_sum_loose_update(s.drop_last(), idx, v, floor);
    }
}

proof fn lemma_sum_loose_remove(s: Seq<Held>, idx: int, floor: u64)
    requires 0 <= idx < s.len(),
    ensures
        sum_loose(s.remove(idx), floor)
            == sum_loose(s, floor) - (if s[idx].pinned(floor) { 0 } else { s[idx].len as int }),
    decreases s.len(),
{
    let n = s.len();
    if idx == n - 1 {
        assert(s.remove(idx) =~= s.drop_last());
    } else {
        assert(s.remove(idx).drop_last() =~= s.drop_last().remove(idx));
        lemma_sum_loose_remove(s.drop_last(), idx, floor);
    }
}

proof fn lemma_sum_loose_push(s: Seq<Held>, v: Held, floor: u64)
    ensures
        sum_loose(s.push(v), floor)
            == sum_loose(s, floor) + (if v.pinned(floor) { 0 } else { v.len as int }),
{
    assert(s.push(v).drop_last() =~= s);
}

pub open spec fn unique_ids(s: Seq<Held>) -> bool {
    forall|i: int, j: int| 0 <= i < s.len() && 0 <= j < s.len() && i != j ==> s[i].id != s[j].id
}

pub open spec fn has_pinned(s: Seq<Held>, id: u64, floor: u64) -> bool {
    exists|i: int| 0 <= i < s.len() && s[i].id == id && s[i].pinned(floor)
}

pub open spec fn sum_loose_exec_ok(s: Seq<Held>, loose: u64, floor: u64) -> bool {
    loose as int == sum_loose(s, floor)
}

pub struct Store {
    pub batches: Vec<Held>,
    pub loose: u64,
    pub cap: u64,
    pub floor: u64,
}

impl Store {
    pub open spec fn inv(&self) -> bool {
        unique_ids(self.batches@)
            && sum_loose_exec_ok(self.batches@, self.loose, self.floor)
            && self.loose <= self.cap
    }

    pub fn new(cap: u64) -> (r: Self)
        ensures r.inv(), r.batches.len() == 0,
    {
        Store { batches: Vec::new(), loose: 0, cap, floor: 0 }
    }

    fn find(&self, id: u64) -> (r: Option<usize>)
        requires unique_ids(self.batches@),
        ensures match r {
            Some(i) => i < self.batches.len() && self.batches@[i as int].id == id,
            None => forall|i: int| 0 <= i < self.batches.len() ==> self.batches@[i].id != id,
        },
    {
        let mut i: usize = 0;
        while i < self.batches.len()
            invariant
                0 <= i <= self.batches.len(),
                forall|k: int| 0 <= k < i as int ==> self.batches@[k].id != id,
            decreases self.batches.len() - i,
        {
            if self.batches[i].id == id {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn recompute_loose(&self, floor: u64) -> (r: u64)
        requires sum_loose(self.batches@, floor) <= u64::MAX as int,
        ensures r as int == sum_loose(self.batches@, floor),
    {
        let mut sum: u64 = 0;
        let mut i: usize = 0;
        while i < self.batches.len()
            invariant
                0 <= i <= self.batches.len(),
                sum as int == sum_loose(self.batches@.take(i as int), floor),
                sum_loose(self.batches@.take(i as int), floor) <= u64::MAX as int,
            decreases self.batches.len() - i,
        {
            let h = self.batches[i];
            let add = if h.pinned_exec(floor) { 0u64 } else { h.len };
            proof {
                lemma_sum_loose_nonneg(self.batches@.take(i as int), floor);
                assert(self.batches@.take((i + 1) as int).drop_last() =~= self.batches@.take(i as int));
                assert(self.batches@.take((i + 1) as int).last() == h);
                lemma_sum_loose_take_le(self.batches@, (i + 1) as int, floor);
            }
            sum = sum + add;
            i += 1;
        }
        proof { assert(self.batches@.take(self.batches.len() as int) =~= self.batches@); }
        sum
    }

    fn trim(&mut self)
        requires
            unique_ids(old(self).batches@),
            old(self).loose as int == sum_loose(old(self).batches@, old(self).floor),
        ensures
            final(self).inv(),
            final(self).floor == old(self).floor,
            forall|id: u64| has_pinned(old(self).batches@, id, old(self).floor)
                ==> has_pinned(final(self).batches@, id, final(self).floor),
    {
        let mut i: usize = 0;
        while self.loose > self.cap && i < self.batches.len()
            invariant
                0 <= i <= self.batches.len(),
                unique_ids(self.batches@),
                self.loose as int == sum_loose(self.batches@, self.floor),
                forall|k: int| 0 <= k < i as int
                    ==> (self.batches@[k].pinned(self.floor) || self.batches@[k].len == 0),
                forall|id: u64| has_pinned(old(self).batches@, id, self.floor)
                    ==> has_pinned(self.batches@, id, self.floor),
            decreases self.batches.len() - i,
        {
            let h = self.batches[i];
            if !h.pinned_exec(self.floor) && h.len > 0 {
                let ghost old_seq = self.batches@;
                let ghost hi = old_seq[i as int];
                self.batches.remove(i);
                proof {
                    lemma_sum_loose_entry_le(old_seq, i as int, self.floor);
                    lemma_sum_loose_remove(old_seq, i as int, self.floor);
                    lemma_has_pinned_remove_unpinned(old_seq, i as int, self.floor);
                    assert forall|k: int| 0 <= k < i as int
                        implies (self.batches@[k].pinned(self.floor) || self.batches@[k].len == 0) by {
                        assert(self.batches@[k] == old_seq[k]);
                    }
                }
                self.loose = self.loose - h.len;
            } else {
                i += 1;
            }
        }
        proof {
            if i == self.batches.len() {
                lemma_sum_loose_all_pinned_or_zero(self.batches@, self.floor);
            }
        }
    }

    pub fn insert(&mut self, id: u64, len: u64)
        requires
            old(self).inv(),
            len > 0,
            len <= old(self).cap,
            sum_loose(old(self).batches@, old(self).floor) + (len as int) <= u64::MAX as int,
        ensures
            final(self).inv(),
            final(self).floor == old(self).floor,
            forall|pid: u64| has_pinned(old(self).batches@, pid, old(self).floor)
                ==> has_pinned(final(self).batches@, pid, final(self).floor),
    {
        if self.find(id).is_some() {
            return;
        }
        let h = Held { id, len, has_slot: false, slot: 0, kept: false, written: false };
        let ghost old_seq = self.batches@;
        self.batches.push(h);
        proof {
            lemma_sum_loose_push(old_seq, h, self.floor);
            assert forall|pid: u64| has_pinned(old_seq, pid, self.floor)
                implies has_pinned(self.batches@, pid, self.floor) by {
                let k = choose|k: int| 0 <= k < old_seq.len() && old_seq[k].id == pid && old_seq[k].pinned(self.floor);
                assert(self.batches@[k] == old_seq[k]);
            }
        }
        self.loose = self.loose + len;
        self.trim();
    }

    /// Adds a received batch already kept (`insert_kept_with_crc`), without inflating
    /// `loose` or evicting anything. Returns `true` when newly inserted.
    pub fn insert_kept(&mut self, id: u64, len: u64) -> (r: bool)
        requires old(self).inv(), len > 0,
        ensures
            final(self).inv(),
            final(self).floor == old(self).floor,
            r == forall|i: int| 0 <= i < old(self).batches.len() ==> old(self).batches@[i].id != id,
            has_pinned(final(self).batches@, id, final(self).floor),
            forall|pid: u64| has_pinned(old(self).batches@, pid, old(self).floor)
                ==> has_pinned(final(self).batches@, pid, final(self).floor),
    {
        if let Some(idx) = self.find(id) {
            let mut h = self.batches[idx];
            let ghost old_seq = self.batches@;
            if !h.pinned_exec(self.floor) {
                proof { lemma_sum_loose_entry_le(old_seq, idx as int, self.floor); }
                self.loose = self.loose - h.len;
            }
            h.kept = true;
            self.batches.set(idx, h);
            proof {
                lemma_sum_loose_update(old_seq, idx as int, h, self.floor);
                assert(self.batches@[idx as int].pinned(self.floor));
                assert forall|pid: u64| has_pinned(old_seq, pid, self.floor)
                    implies has_pinned(self.batches@, pid, self.floor) by {
                    let k = choose|k: int| 0 <= k < old_seq.len() && old_seq[k].id == pid && old_seq[k].pinned(self.floor);
                    assert(self.batches@[k].id == old_seq[k].id && self.batches@[k].pinned(self.floor));
                }
            }
            return false;
        }
        let h = Held { id, len, has_slot: false, slot: 0, kept: true, written: false };
        let ghost old_seq = self.batches@;
        self.batches.push(h);
        proof {
            lemma_sum_loose_push(old_seq, h, self.floor);
            assert(self.batches@[old_seq.len() as int].pinned(self.floor));
            assert forall|pid: u64| has_pinned(old_seq, pid, self.floor)
                implies has_pinned(self.batches@, pid, self.floor) by {
                let k = choose|k: int| 0 <= k < old_seq.len() && old_seq[k].id == pid && old_seq[k].pinned(self.floor);
                assert(self.batches@[k] == old_seq[k]);
            }
        }
        true
    }

    pub fn keep(&mut self, id: u64) -> (r: bool)
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self).floor == old(self).floor,
            r ==> has_pinned(final(self).batches@, id, final(self).floor),
            forall|pid: u64| has_pinned(old(self).batches@, pid, old(self).floor)
                ==> has_pinned(final(self).batches@, pid, final(self).floor),
    {
        let Some(idx) = self.find(id) else { return false };
        let mut h = self.batches[idx];
        let ghost old_seq = self.batches@;
        if !h.pinned_exec(self.floor) {
            proof { lemma_sum_loose_entry_le(old_seq, idx as int, self.floor); }
            self.loose = self.loose - h.len;
        }
        h.kept = true;
        self.batches.set(idx, h);
        proof {
            lemma_sum_loose_update(old_seq, idx as int, h, self.floor);
            assert(self.batches@[idx as int].pinned(self.floor));
            assert forall|pid: u64| has_pinned(old_seq, pid, self.floor)
                implies has_pinned(self.batches@, pid, self.floor) by {
                let k = choose|k: int| 0 <= k < old_seq.len() && old_seq[k].id == pid && old_seq[k].pinned(self.floor);
                assert(self.batches@[k].id == old_seq[k].id && self.batches@[k].pinned(self.floor));
            }
        }
        true
    }

    pub fn release(&mut self, id: u64)
        requires
            old(self).inv(),
            forall|k: int| 0 <= k < old(self).batches.len()
                ==> old(self).loose as int + (old(self).batches@[k].len as int) <= u64::MAX as int,
        ensures
            final(self).inv(),
            final(self).floor == old(self).floor,
            forall|pid: u64| pid != id && has_pinned(old(self).batches@, pid, old(self).floor)
                ==> has_pinned(final(self).batches@, pid, final(self).floor),
    {
        let Some(idx) = self.find(id) else { return };
        let mut h = self.batches[idx];
        if !h.kept {
            return;
        }
        h.kept = false;
        let was_unpinned = !h.pinned_exec(self.floor);
        let ghost old_seq = self.batches@;
        self.batches.set(idx, h);
        proof {
            lemma_sum_loose_update(old_seq, idx as int, h, self.floor);
            assert forall|pid: u64| pid != id && has_pinned(old_seq, pid, self.floor)
                implies has_pinned(self.batches@, pid, self.floor) by {
                let k = choose|k: int| 0 <= k < old_seq.len() && old_seq[k].id == pid && old_seq[k].pinned(self.floor);
                assert(k != idx as int);
                assert(self.batches@[k] == old_seq[k]);
            }
        }
        if was_unpinned {
            self.loose = self.loose + h.len;
            self.trim();
        }
    }

    pub fn evict_mismatched(&mut self, id: u64) -> (r: bool)
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self).floor == old(self).floor,
            r ==> !has_pinned(old(self).batches@, id, old(self).floor),
            forall|pid: u64| has_pinned(old(self).batches@, pid, old(self).floor)
                ==> has_pinned(final(self).batches@, pid, final(self).floor),
    {
        let Some(idx) = self.find(id) else { return false };
        let h = self.batches[idx];
        if h.pinned_exec(self.floor) {
            return false;
        }
        let ghost old_seq = self.batches@;
        proof {
            lemma_sum_loose_entry_le(old_seq, idx as int, self.floor);
            if has_pinned(old_seq, id, self.floor) {
                let k = choose|k: int| 0 <= k < old_seq.len() && old_seq[k].id == id && old_seq[k].pinned(self.floor);
                assert(k == idx as int);
            }
        }
        self.loose = self.loose - h.len;
        self.batches.remove(idx);
        proof {
            lemma_sum_loose_remove(old_seq, idx as int, self.floor);
            lemma_has_pinned_remove_unpinned(old_seq, idx as int, self.floor);
        }
        true
    }

    pub fn mark_checkpointed(&mut self)
        requires old(self).inv(),
        ensures
            final(self).inv(),
            forall|i: int| 0 <= i < final(self).batches.len()
                ==> final(self).batches@[i].written == (final(self).batches@[i].has_slot && final(self).batches@[i].slot >= final(self).floor),
            forall|pid: u64| has_pinned(old(self).batches@, pid, old(self).floor)
                ==> has_pinned(final(self).batches@, pid, final(self).floor),
    {
        let mut i: usize = 0;
        while i < self.batches.len()
            invariant
                0 <= i <= self.batches.len(),
                self.inv(),
                self.batches.len() == old(self).batches.len(),
                forall|k: int| 0 <= k < i as int
                    ==> self.batches@[k].written == (self.batches@[k].has_slot && self.batches@[k].slot >= self.floor),
                forall|k: int| 0 <= k < self.batches.len() ==>
                    self.batches@[k].pinned(self.floor) == old(self).batches@[k].pinned(self.floor)
                    && self.batches@[k].id == old(self).batches@[k].id,
            decreases self.batches.len() - i,
        {
            let mut h = self.batches[i];
            h.written = h.has_slot && h.slot >= self.floor;
            let ghost pre = self.batches@;
            self.batches.set(i, h);
            proof { lemma_sum_loose_update(pre, i as int, h, self.floor); }
            i += 1;
        }
        proof {
            assert forall|pid: u64| has_pinned(old(self).batches@, pid, old(self).floor)
                implies has_pinned(self.batches@, pid, self.floor) by {
                let k = choose|k: int| 0 <= k < old(self).batches.len()
                    && old(self).batches@[k].id == pid && old(self).batches@[k].pinned(old(self).floor);
                assert(self.batches@[k].id == pid && self.batches@[k].pinned(self.floor));
            }
        }
    }

    pub fn raise_floor(&mut self, floor: u64)
        requires
            old(self).inv(),
            sum_loose(old(self).batches@, if floor >= old(self).floor { floor } else { old(self).floor }) <= u64::MAX as int,
        ensures
            final(self).inv(),
            final(self).floor >= old(self).floor,
            forall|pid: u64| has_pinned(old(self).batches@, pid, final(self).floor)
                ==> has_pinned(final(self).batches@, pid, final(self).floor),
    {
        if floor > self.floor {
            self.floor = floor;
        }
        let f = self.floor;
        let mut i: usize = 0;
        while i < self.batches.len()
            invariant
                0 <= i <= self.batches.len(),
                unique_ids(self.batches@),
                forall|k: int| 0 <= k < i as int ==> self.batches@[k].pinned(f) || self.batches@[k].written,
                sum_loose(self.batches@, f) <= u64::MAX as int,
                forall|pid: u64| has_pinned(old(self).batches@, pid, f) ==> has_pinned(self.batches@, pid, f),
            decreases self.batches.len() - i,
        {
            let h = self.batches[i];
            if h.pinned_exec(f) || h.written {
                i += 1;
            } else {
                let ghost pre = self.batches@;
                self.batches.remove(i);
                proof {
                    lemma_sum_loose_remove(pre, i as int, f);
                    lemma_sum_loose_nonneg(self.batches@, f);
                    lemma_has_pinned_remove_unpinned(pre, i as int, f);
                }
            }
        }
        self.loose = self.recompute_loose(f);
        self.trim();
    }
}

#[derive(Clone, Copy)]
pub struct Fetch {
    pub id: u64,
    pub slot: u64,
}

pub open spec fn unique_u64s(s: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < s.len() && 0 <= j < s.len() && i != j ==> s[i] != s[j]
}

pub open spec fn has_fetch_at(fetches: Seq<Fetch>, id: u64, slot: u64) -> bool {
    exists|i: int| 0 <= i < fetches.len() && fetches[i].id == id && fetches[i].slot == slot
}

/// Active-waiter sync + floor retention (`Replica::raise_floor_content` / `retry_fetches`):
/// retaining by the active waiter map `waiter_slots` keeps every waiter needed at `>= floor`
/// even when the prior `Fetch::slot` came from a stale cleared parked slot (< `floor`).
pub fn raise_floor_fetches(fetches: &mut Vec<Fetch>, waiter_ids: &Vec<u64>, waiter_slots: &Vec<u64>, floor: u64)
    requires
        waiter_ids.len() == waiter_slots.len(),
        unique_u64s(waiter_ids@),
        forall|i: int, j: int| 0 <= i < old(fetches).len() && 0 <= j < old(fetches).len() && i != j
            ==> old(fetches)@[i].id != old(fetches)@[j].id,
        forall|k: int| 0 <= k < waiter_slots.len() ==> waiter_slots@[k] >= floor,
    ensures
        forall|i: int| 0 <= i < final(fetches).len() ==> final(fetches)@[i].slot >= floor,
        forall|k: int, fi: int|
            0 <= k < waiter_ids.len()
            && 0 <= fi < old(fetches).len()
            && old(fetches)@[fi].id == waiter_ids@[k]
            ==> has_fetch_at(final(fetches)@, waiter_ids@[k], waiter_slots@[k]),
{
    let mut i: usize = 0;
    while i < fetches.len()
        invariant
            0 <= i <= fetches.len(),
            waiter_ids.len() == waiter_slots.len(),
            unique_u64s(waiter_ids@),
            forall|k: int| 0 <= k < waiter_slots.len() ==> waiter_slots@[k] >= floor,
            forall|k: int| 0 <= k < i as int ==> fetches@[k].slot >= floor,
            forall|a: int, b: int| 0 <= a < fetches.len() && 0 <= b < fetches.len() && a != b
                ==> fetches@[a].id != fetches@[b].id,
            forall|k: int, oi: int|
                0 <= k < waiter_ids.len()
                && 0 <= oi < old(fetches).len()
                && old(fetches)@[oi].id == waiter_ids@[k]
                ==> exists|j: int| 0 <= j < fetches.len() && fetches@[j].id == waiter_ids@[k]
                    && (j < i as int ==> fetches@[j].slot == waiter_slots@[k]),
        decreases fetches.len() - i,
    {
        let f = fetches[i];
        let mut found: Option<(usize, u64)> = None;
        let mut wi: usize = 0;
        while wi < waiter_ids.len()
            invariant
                0 <= wi <= waiter_ids.len(),
                waiter_ids.len() == waiter_slots.len(),
                match found {
                    Some((idx, s)) => 0 <= idx < waiter_ids.len() && waiter_ids@[idx as int] == f.id && waiter_slots@[idx as int] == s,
                    None => forall|k: int| 0 <= k < wi as int ==> waiter_ids@[k] != f.id,
                },
            decreases waiter_ids.len() - wi,
        {
            if waiter_ids[wi] == f.id && found.is_none() {
                found = Some((wi, waiter_slots[wi]));
            }
            wi += 1;
        }
        let ghost pre = fetches@;
        match found {
            Some((kw, ws)) => {
                assert(waiter_slots@[kw as int] >= floor);
                fetches.set(i, Fetch { id: f.id, slot: ws });
                proof {
                    assert forall|x: int| 0 <= x < i as int implies fetches@[x].slot >= floor by {
                        assert(fetches@[x] == pre[x]);
                    }
                    assert forall|k: int, oi: int|
                        0 <= k < waiter_ids.len()
                        && 0 <= oi < old(fetches).len()
                        && old(fetches)@[oi].id == waiter_ids@[k]
                        implies exists|j: int| 0 <= j < fetches.len() && fetches@[j].id == waiter_ids@[k]
                            && (j < (i + 1) as int ==> fetches@[j].slot == waiter_slots@[k]) by {
                        let j = choose|j: int| 0 <= j < pre.len() && pre[j].id == waiter_ids@[k]
                            && (j < i as int ==> pre[j].slot == waiter_slots@[k]);
                        assert(fetches@[j].id == waiter_ids@[k]);
                        if j == i as int {
                            if k != kw as int {
                                assert(waiter_ids@[k] == pre[j].id);
                                assert(pre[j] == f);
                                assert(waiter_ids@[kw as int] == f.id);
                                assert(waiter_ids@[k] != waiter_ids@[kw as int]);
                            }
                            assert(k == kw as int);
                        } else if j < i as int {
                            assert(fetches@[j] == pre[j]);
                        }
                    }
                }
                i += 1;
            }
            None => {
                fetches.remove(i);
                proof {
                    assert forall|x: int| 0 <= x < i as int implies fetches@[x].slot >= floor by {
                        assert(fetches@[x] == pre[x]);
                    }
                    assert forall|k: int, oi: int|
                        0 <= k < waiter_ids.len()
                        && 0 <= oi < old(fetches).len()
                        && old(fetches)@[oi].id == waiter_ids@[k]
                        implies exists|j: int| 0 <= j < fetches.len() && fetches@[j].id == waiter_ids@[k]
                            && (j < i as int ==> fetches@[j].slot == waiter_slots@[k]) by {
                        let j = choose|j: int| 0 <= j < pre.len() && pre[j].id == waiter_ids@[k]
                            && (j < i as int ==> pre[j].slot == waiter_slots@[k]);
                        assert(j != i as int);
                        if j < i as int {
                            assert(fetches@[j] == pre[j]);
                        } else {
                            assert(fetches@[j - 1] == pre[j]);
                        }
                    }
                }
            }
        }
    }
}

} // verus!
