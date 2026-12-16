use std::collections::{BTreeMap, BTreeSet};

/// The members currently forming a connected majority, each with the time from which its
/// writes are held to the progress bound.
#[derive(Clone, Debug, Default)]
pub struct Progress {
    held: BTreeMap<usize, u64>,
}

impl Progress {
    /// Records the healthy members at `now`. One that joins is held from now (it may have to
    /// catch up); one that leaves, and everyone once no majority is left, is no longer held.
    pub fn observe(&mut self, now: u64, healthy: &BTreeSet<usize>, members: usize) {
        if healthy.len() <= members / 2 {
            self.held.clear();
            return;
        }
        self.held.retain(|i, _| healthy.contains(i));
        for &i in healthy {
            self.held.entry(i).or_insert(now);
        }
    }

    /// Whether `node` is in the majority, its writes held to the bound.
    #[must_use]
    pub fn holds(&self, node: usize) -> bool {
        self.held.contains_key(&node)
    }

    /// The held members and since when.
    pub fn held(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        self.held.iter().map(|(i, t)| (*i, *t))
    }

    /// Forgets everything (faults stopped).
    pub fn clear(&mut self) {
        self.held.clear();
    }
}
