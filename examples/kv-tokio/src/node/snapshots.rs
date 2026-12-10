//! Snapshot lifecycle coordination for `Node`: periodic local snapshot triggers,
//! inbound peer snapshot fetch/install state, and latest durable snapshot cache.

use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::apply::Job;
use crate::peer_io::{MAX_FRAME, PeerFrame, Peers, SNAPSHOT_CHUNK_BYTES};
use crate::storage::SnapshotWriter;

/// Minimum interval between snapshot requests so repeated `Action::SnapshotNeeded` events
/// from multiple peers do not flip the expected sender mid-transfer.
const SNAPSHOT_REQUEST_COOLDOWN: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotSave {
    Idle,
    Saving,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotFetch {
    Idle,
    Requested { from: u32, requested_at: Instant },
}

pub struct Snapshots {
    writer: SnapshotWriter,
    /// The newest snapshot saved here (its `through` and encoding), served to peers.
    own: Option<(u64, Bytes)>,
    incoming: Option<(u64, usize, Vec<u8>)>,
    save: SnapshotSave,
    fetch: SnapshotFetch,
    every: u64,
    last: u64,
}

impl Snapshots {
    pub fn new(writer: SnapshotWriter, every: u64) -> Self {
        Self {
            writer,
            own: None,
            incoming: None,
            save: SnapshotSave::Idle,
            fetch: SnapshotFetch::Idle,
            every,
            last: 0,
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub fn writer(&self) -> &SnapshotWriter {
        &self.writer
    }

    pub fn send_to(&self, peer: u32, peers: &Peers) {
        if let Some((through, s)) = self.own.as_ref().map(|(t, b)| (*t, b.clone())) {
            if s.len() < MAX_FRAME && s.len() <= SNAPSHOT_CHUNK_BYTES {
                peers.send(peer, PeerFrame::Snapshot(s));
            } else {
                peers.send_bulk_chunks_tracked(peer, [0u8; 16], through, s, SNAPSHOT_CHUNK_BYTES, None);
            }
        }
    }

    pub fn mark_restored(&mut self, through: u64, bytes: Bytes) {
        self.last = through + 1;
        self.own = Some((through, bytes));
    }

    /// Records `from` and returns `true` if no snapshot request is within cooldown.
    pub fn should_request(&mut self, from: u32, now: Instant) -> bool {
        if let SnapshotFetch::Requested { requested_at, .. } = self.fetch
            && now.saturating_duration_since(requested_at) < SNAPSHOT_REQUEST_COOLDOWN
        {
            return false;
        }
        self.fetch = SnapshotFetch::Requested { from, requested_at: now };
        true
    }

    pub fn expects_from(&self, from: u32) -> bool {
        matches!(self.fetch, SnapshotFetch::Requested { from: expected, .. } if expected == from)
    }

    pub fn mark_installed(&mut self, through: u64) {
        self.last = through + 1;
        self.fetch = SnapshotFetch::Idle;
        self.incoming = None;
    }

    pub fn accept_chunk(&mut self, through: u64, offset: u64, total_len: u64, data: &[u8]) -> Option<Bytes> {
        const MAX_SINGLE_REASSEMBLY: usize = 512 << 20;
        let total = usize::try_from(total_len).ok()?;
        if total == 0 || total > MAX_SINGLE_REASSEMBLY || offset > total_len {
            self.incoming = None;
            return None;
        }
        if offset == 0 {
            self.incoming = Some((through, total, Vec::with_capacity(total.min(4 << 20))));
        }
        let (inc_through, inc_total, buf) = self.incoming.as_mut()?;
        if *inc_through != through || *inc_total != total || buf.len() as u64 != offset {
            self.incoming = None;
            return None;
        }
        if buf.len().saturating_add(data.len()) > total {
            self.incoming = None;
            return None;
        }
        buf.extend_from_slice(data);
        if buf.len() == total {
            let (_, _, full) = self.incoming.take()?;
            return Some(Bytes::from(full));
        }
        None
    }

    pub fn save_installed(&mut self, through: u64, bytes: Bytes) -> Result<(), std::io::Error> {
        if self.writer.save(through, &bytes)? {
            self.own = Some((through, bytes));
        }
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
        if self.every == 0
            || self.save != SnapshotSave::Idle
            || applied == 0
            || applied < self.last.saturating_add(self.every)
        {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cooldown_prevents_overwriting_expected_sender_and_allows_retry_after_expiry() {
        let mut snaps = Snapshots::new(SnapshotWriter::new(std::path::Path::new(".")), 100);
        let t0 = Instant::now();

        assert!(snaps.should_request(1, t0));
        assert!(snaps.expects_from(1));
        assert!(!snaps.expects_from(2));

        // Repeated requests from another peer during cooldown must not flip `from`.
        assert!(!snaps.should_request(2, t0 + Duration::from_millis(500)));
        assert!(snaps.expects_from(1));
        assert!(!snaps.expects_from(2));

        // Once the cooldown expires, re-requesting from peer 2 is allowed and updates `from`.
        assert!(snaps.should_request(2, t0 + SNAPSHOT_REQUEST_COOLDOWN));
        assert!(!snaps.expects_from(1));
        assert!(snaps.expects_from(2));

        // Installing clears the in-flight fetch so a subsequent request succeeds immediately.
        snaps.mark_installed(10);
        assert!(snaps.should_request(1, t0 + SNAPSHOT_REQUEST_COOLDOWN + Duration::from_millis(10)));
        assert!(snaps.expects_from(1));
    }
}
