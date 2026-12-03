//! Snapshot lifecycle coordination for `Node`: periodic local snapshot triggers,
//! inbound peer snapshot fetch/install state, and latest durable snapshot cache.

use bytes::Bytes;

use crate::apply::Job;
use crate::storage::SnapshotWriter;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotSave {
    Idle,
    Saving,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotFetch {
    Idle,
    Requested { from: u32 },
}

pub struct Snapshots {
    writer: SnapshotWriter,
    /// The newest snapshot saved here (its `through` and encoding), served to peers.
    own: Option<(u64, Bytes)>,
    save: SnapshotSave,
    fetch: SnapshotFetch,
    every: u64,
    last: u64,
}

impl Snapshots {
    pub fn new(writer: SnapshotWriter, every: u64) -> Self {
        Self { writer, own: None, save: SnapshotSave::Idle, fetch: SnapshotFetch::Idle, every, last: 0 }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn writer(&self) -> &SnapshotWriter {
        &self.writer
    }

    pub fn own_bytes(&self) -> Option<Bytes> {
        self.own.as_ref().map(|(_, b)| b.clone())
    }

    pub fn mark_restored(&mut self, through: u64, bytes: Bytes) {
        self.last = through + 1;
        self.own = Some((through, bytes));
    }

    pub fn request_from(&mut self, from: u32) {
        self.fetch = SnapshotFetch::Requested { from };
    }

    pub fn expects_from(&self, from: u32) -> bool {
        self.fetch == (SnapshotFetch::Requested { from })
    }

    pub fn mark_installed(&mut self, through: u64) {
        self.last = through + 1;
        self.fetch = SnapshotFetch::Idle;
    }

    pub fn save_installed(&mut self, through: u64, bytes: Bytes) -> Result<(), std::io::Error> {
        self.writer.save(through, &bytes)?;
        self.own = Some((through, bytes));
        Ok(())
    }

    pub fn finish_save(&mut self) {
        self.save = SnapshotSave::Idle;
    }

    pub fn record_saved_if_newest(&mut self, through: u64, bytes: Bytes) {
        if self.own.as_ref().is_none_or(|(t, _)| *t < through) {
            self.own = Some((through, bytes));
        }
    }

    /// Returns a snapshot job when the applied interval has elapsed and no save is in flight.
    pub fn maybe_take(&mut self, applied: u64, core_state: impl FnOnce() -> Bytes) -> Option<Job> {
        if self.save != SnapshotSave::Idle || applied == 0 || applied < self.last + self.every {
            return None;
        }
        let through = applied - 1;
        let core = core_state();
        // The next attempt waits a full interval, also after a failure.
        self.last = applied;
        self.save = SnapshotSave::Saving;
        Some(Job::Snapshot { through, core })
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn set_every(&mut self, every: u64) {
        self.every = every;
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn own_through(&self) -> Option<u64> {
        self.own.as_ref().map(|(t, _)| *t)
    }
}
