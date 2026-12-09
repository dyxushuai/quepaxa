//! Durable storage for one replica: an append-only record log plus an application
//! snapshot, both on local disk with fsync.
//!
//! Log format: `[len u32][crc32 of len u32][crc32 of record u32][record]` frames, little
//! endian. On load, a torn tail (a crash mid-append: a frame cut short, or a write that
//! never reached disk and reads back as zeros from where the append or a sector began) is
//! truncated, as any write-ahead log does.
//! Anything else that fails a checksum is corruption, and the log is left alone: truncating
//! there would silently drop records that were acknowledged.

use std::fs::{self, File, OpenOptions};
use std::io::{self, IoSlice, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use quepaxa::Frame;

use crate::kv::{Entry, Kv};
use crate::sync::{Arc, Mutex};

/// The application state persisted with a snapshot.
#[derive(Debug)]
pub struct Snapshot {
    /// Last slot the state covers.
    pub through: u64,
    /// `Replica::core_state` taken right after applying `through`.
    pub core: Bytes,
    /// The key-value map.
    pub kv: Kv,
}

#[derive(Debug)]
pub struct Disk {
    dir: PathBuf,
    log: File,
    snapshots: SnapshotWriter,
}

/// Writes application snapshots, from any thread, never replacing a newer one with an
/// older one: the log below a saved snapshot may already be gone.
#[derive(Clone, Debug)]
pub struct SnapshotWriter {
    dir: PathBuf,
    /// `through` of the newest snapshot saved by this process.
    newest: Arc<Mutex<Option<u64>>>,
}

impl SnapshotWriter {
    pub fn new(dir: &Path) -> Self {
        Self { dir: dir.to_path_buf(), newest: Arc::default() }
    }

    /// Creates a [`SnapshotWriter`] seeded with a previously restored snapshot slot.
    pub fn with_restored(dir: &Path, through: u64) -> Self {
        Self { dir: dir.to_path_buf(), newest: Arc::new(Mutex::new(Some(through))) }
    }

    /// Durably replaces `snapshot.bin` with `bytes` (a snapshot through `through`); returns
    /// `false` without writing if a snapshot at least as new was already saved.
    pub fn save(&self, through: u64, bytes: &[u8]) -> io::Result<bool> {
        let mut newest = self.newest.lock().expect("snapshot writer lock poisoned");
        if newest.is_some_and(|n| n >= through) {
            return Ok(false);
        }
        let tmp = self.dir.join("snapshot.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        fs::rename(&tmp, self.dir.join("snapshot.bin"))?;
        sync_dir(&self.dir)?;
        *newest = Some(through);
        Ok(true)
    }
}

/// Creates `dir` with any missing parents and makes the entries of `dir` and its ancestors
/// durable. Done on every open, for the same reason as the log's own sync.
pub(crate) fn create_dir_durably(dir: &Path) -> io::Result<()> {
    let dir = std::path::absolute(dir)?;
    let created: Vec<PathBuf> = dir.ancestors().take_while(|d| !d.exists()).map(Path::to_path_buf).collect();
    fs::create_dir_all(&dir)?;
    for parent in dir.ancestors().skip(1) {
        match sync_dir(parent) {
            // An older directory this process may not read holds no entry it just made.
            Err(e)
                if e.kind() == io::ErrorKind::PermissionDenied
                    && !created.iter().any(|c| c.parent() == Some(parent)) => {}
            r => r?,
        }
    }
    Ok(())
}

/// Makes directory entries (created or renamed files) durable.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Windows cannot open a directory as a file to flush it; NTFS journals the rename and
/// `MoveFileEx` semantics keep the old or the new file, so file-level syncs suffice there.
#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

const HEADER: usize = 12;
/// The unit a crash loses data in: a lost write leaves whole sectors of zeros.
const SECTOR: usize = 512;

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}

fn has_zero_sector_overlapping(bytes: &[u8], start: usize, end: usize) -> bool {
    let mut sec = start - (start % SECTOR);
    while sec < end {
        if let Some(slice) = bytes.get(sec..sec + SECTOR)
            && slice == [0u8; SECTOR]
        {
            return true;
        }
        sec += SECTOR;
    }
    false
}

fn has_valid_frame_after(bytes: &[u8], after: usize) -> bool {
    for j in after..bytes.len().saturating_sub(HEADER) {
        let rest = &bytes[j..];
        if crc32fast::hash(&rest[..4]) == u32_at(rest, 4)
            && let Some(end) = HEADER.checked_add(u32_at(rest, 0) as usize)
            && let Some(rec) = rest.get(HEADER..end)
            && crc32fast::hash(rec) == u32_at(rest, 8)
        {
            return true;
        }
    }
    false
}

/// The records in `bytes` and the length of the valid prefix holding them; an error if
/// what follows that prefix is not a torn tail.
fn read_frames(bytes: &[u8]) -> io::Result<(Vec<Bytes>, usize)> {
    // A lost write reads back as zeros from where it started (a frame boundary) or from a
    // sector boundary within it: where the zeros ending the file start, and the first sector
    // boundary from there.
    let zero_run = bytes.iter().rposition(|&b| b != 0).map_or(0, |last| last + 1);
    let zeros = zero_run.next_multiple_of(SECTOR);
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let rest = &bytes[pos..];
        if rest.len() < HEADER {
            break;
        }
        let corrupt =
            || io::Error::new(io::ErrorKind::InvalidData, format!("records.log is corrupt at byte {pos}"));
        // A frame that fails its check is torn only if the lost write reaches into it.
        if crc32fast::hash(&rest[..4]) != u32_at(rest, 4) {
            if zero_run <= pos
                || zeros < pos + HEADER
                || (has_zero_sector_overlapping(bytes, pos, pos + HEADER)
                    && !has_valid_frame_after(bytes, pos + HEADER))
            {
                break;
            }
            return Err(corrupt());
        }
        let Some(end) = HEADER.checked_add(u32_at(rest, 0) as usize) else {
            return Err(corrupt());
        };
        let Some(record) = rest.get(HEADER..end) else { break };
        if crc32fast::hash(record) != u32_at(rest, 8) {
            if zeros < pos + end
                || (has_zero_sector_overlapping(bytes, pos, pos + end)
                    && !has_valid_frame_after(bytes, pos + end))
            {
                break;
            }
            return Err(corrupt());
        }
        out.push(Bytes::copy_from_slice(record));
        pos += end;
    }
    Ok((out, pos))
}

fn record_header(r: &Frame) -> [u8; HEADER] {
    let len = (r.len() as u32).to_le_bytes();
    let len_crc = crc32fast::hash(&len).to_le_bytes();
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(r.head());
    hasher.update(r.tail());
    let data_crc = hasher.finalize().to_le_bytes();
    let mut hdr = [0u8; HEADER];
    hdr[0..4].copy_from_slice(&len);
    hdr[4..8].copy_from_slice(&len_crc);
    hdr[8..12].copy_from_slice(&data_crc);
    hdr
}

fn write_all_vectored(w: &mut impl Write, mut slices: &mut [IoSlice<'_>]) -> io::Result<()> {
    loop {
        while slices.first().is_some_and(|s| s.is_empty()) {
            slices = &mut slices[1..];
        }
        if slices.is_empty() {
            return Ok(());
        }
        match w.write_vectored(slices) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write whole vectored buffer",
                ));
            }
            Ok(n) => IoSlice::advance_slices(&mut slices, n),
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

fn write_records(w: &mut impl Write, records: &[Frame]) -> io::Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    let headers: Vec<[u8; HEADER]> = records.iter().map(record_header).collect();
    let mut slices = Vec::with_capacity(records.len() * 3);
    for (hdr, r) in headers.iter().zip(records) {
        slices.push(IoSlice::new(hdr));
        if !r.head().is_empty() {
            slices.push(IoSlice::new(r.head()));
        }
        if !r.tail().is_empty() {
            slices.push(IoSlice::new(r.tail()));
        }
    }
    write_all_vectored(w, &mut slices)
}

impl Disk {
    /// Opens (creating) the data directory; returns the durable records in write order.
    pub fn open(dir: &Path) -> io::Result<(Self, Vec<Bytes>)> {
        create_dir_durably(dir)?;
        let path = dir.join("records.log");
        let bytes = match fs::read(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            r => r?,
        };
        let (records, valid) = read_frames(&bytes)?;
        if valid < bytes.len() {
            // Truncate through a writable handle: append-only handles cannot (Windows).
            let f = OpenOptions::new().write(true).open(&path)?;
            f.set_len(valid as u64)?;
            f.sync_all()?;
        }
        let log = OpenOptions::new().create(true).append(true).open(&path)?;
        // The log's directory entry must survive a crash before anything is acknowledged.
        // Synced on every open, not just when created: a crash right after creating it
        // may have left the entry only in memory.
        log.sync_all()?;
        sync_dir(dir)?;
        let snapshots = SnapshotWriter::new(dir);
        Ok((Self { dir: dir.to_path_buf(), log, snapshots }, records))
    }

    pub fn snapshots(&self) -> SnapshotWriter {
        self.snapshots.clone()
    }

    pub fn load_snapshot(&self) -> io::Result<Option<Bytes>> {
        match fs::read(self.dir.join("snapshot.bin")) {
            Ok(b) => Ok(Some(Bytes::from(b))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// The record log, as the writer thread uses it.
pub trait Log {
    /// Appends records durably (one fsync for the whole group).
    fn append(&mut self, records: &[Frame]) -> io::Result<()>;
    /// Atomically replaces the whole log.
    fn replace(&mut self, records: &[Frame]) -> io::Result<()>;
}

impl Log for Disk {
    fn append(&mut self, records: &[Frame]) -> io::Result<()> {
        write_records(&mut self.log, records)?;
        self.log.sync_data()
    }

    /// Writes a new file, fsyncs it, renames it over the log and fsyncs the directory.
    fn replace(&mut self, records: &[Frame]) -> io::Result<()> {
        let tmp = self.dir.join("records.tmp");
        let mut f = File::create(&tmp)?;
        write_records(&mut f, records)?;
        f.sync_all()?;
        fs::rename(&tmp, self.dir.join("records.log"))?;
        sync_dir(&self.dir)?;
        self.log = OpenOptions::new().append(true).open(self.dir.join("records.log"))?;
        Ok(())
    }
}

/// `[through u64][core len u32][core][revision u64][count u32]`, then per key
/// `[klen u32][k][vlen u32][v][create u64][mod u64][version u64]`, then `[crc32 u32]`, the
/// checksum covering everything before it.
pub fn encode_snapshot(through: u64, core: &[u8], kv: &Kv) -> Vec<u8> {
    let size = 28 + core.len() + kv.iter().map(|(k, e)| 32 + k.len() + e.value.len()).sum::<usize>();
    let mut b = Vec::with_capacity(size);
    b.extend_from_slice(&through.to_le_bytes());
    b.extend_from_slice(&(core.len() as u32).to_le_bytes());
    b.extend_from_slice(core);
    b.extend_from_slice(&kv.revision().to_le_bytes());
    b.extend_from_slice(&(kv.len() as u32).to_le_bytes());
    for (k, e) in kv.iter() {
        for part in [k, &e.value[..]] {
            b.extend_from_slice(&(part.len() as u32).to_le_bytes());
            b.extend_from_slice(part);
        }
        for n in [e.create, e.modified, e.version] {
            b.extend_from_slice(&n.to_le_bytes());
        }
    }
    b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
    b
}

pub fn decode_snapshot(b: &Bytes) -> Option<Snapshot> {
    let body = b.len().checked_sub(4)?;
    if crc32fast::hash(&b[..body]) != u32_at(b, body) {
        return None;
    }
    let b = b.slice(..body);
    let mut pos = 0usize;
    let mut take = |n: usize| {
        let s = b.get(pos..pos.checked_add(n)?)?;
        pos += n;
        Some(s)
    };
    let through = u64::from_le_bytes(take(8)?.try_into().ok()?);
    let core_len = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
    let core = Bytes::copy_from_slice(take(core_len)?);
    let revision = u64::from_le_bytes(take(8)?.try_into().ok()?);
    let count = u32::from_le_bytes(take(4)?.try_into().ok()?);
    let mut entries = Vec::new();
    for _ in 0..count {
        let mut part = || {
            let len = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
            Some(take(len)?.to_vec())
        };
        let (k, v) = (part()?, part()?);
        let mut n = || Some(u64::from_le_bytes(take(8)?.try_into().ok()?));
        let (create, modified, version) = (n()?, n()?, n()?);
        entries.push((k, Entry { value: v.into(), create, modified, version }));
    }
    if pos != b.len() {
        return None;
    }
    let kv = Kv::restore(revision, entries);
    Some(Snapshot { through, core, kv })
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
