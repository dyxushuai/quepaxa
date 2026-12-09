//! Cross-platform vectored `WalBackend` using `pwritev` + `fdatasync` (`sync_data`).

use std::fs::File;
use std::io::{self, IoSlice};

/// Cumulative I/O counters reported by a [`WalBackend`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BackendStats {
    /// Number of physical WAL batches written and synced.
    pub batches_written: u64,
    /// Total aligned bytes written across all physical batches.
    pub bytes_written: u64,
    /// Total durability sync (`fdatasync`) operations completed.
    pub fsync_count: u64,
}

/// Statically dispatched persistence backend for segmented WAL writes.
pub trait WalBackend {
    /// Human-readable backend identifier (e.g. `"vectored-sync"` or `"io-uring"`).
    fn name(&self) -> &'static str;

    /// Notifies the backend whenever the active head segment file changes.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if registering the segment file descriptor fails.
    fn register_segment(&mut self, _file: &File) -> io::Result<()> {
        Ok(())
    }

    /// Writes `slices` starting at `offset` in `file` and flushes data durability (`fdatasync`).
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if writing or syncing fails.
    fn write_batch_and_sync(&mut self, file: &File, offset: u64, slices: &[IoSlice<'_>])
    -> io::Result<usize>;

    /// Returns cumulative backend I/O counters.
    fn stats(&self) -> BackendStats;
}

/// Cross-platform `pwritev` + `sync_data` (`fdatasync`) WAL backend.
#[derive(Debug, Default)]
pub struct VectoredSyncBackend {
    stats: BackendStats,
}

impl VectoredSyncBackend {
    /// Creates a new [`VectoredSyncBackend`] with zeroed counters.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl WalBackend for VectoredSyncBackend {
    fn name(&self) -> &'static str {
        "vectored-sync"
    }

    fn write_batch_and_sync(
        &mut self,
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize> {
        let written = pwritev_all(file, offset, slices)?;
        file.sync_data()?;
        self.stats.batches_written += 1;
        self.stats.bytes_written += written as u64;
        self.stats.fsync_count += 1;
        Ok(written)
    }

    fn stats(&self) -> BackendStats {
        self.stats
    }
}

/// Writes `len` zero bytes starting at `offset` in `file` and calls `sync_data` (used to wipe a
/// torn tail on reopen without shrinking a pre-allocated segment).
///
/// # Errors
///
/// Returns [`io::Error`] if writing or syncing fails.
pub fn write_zeros_at(file: &File, mut offset: u64, mut remaining: usize) -> io::Result<()> {
    const ZEROS: [u8; 4096] = [0u8; 4096];
    while remaining > 0 {
        let chunk = remaining.min(ZEROS.len());
        let slice = [IoSlice::new(&ZEROS[..chunk])];
        let n = pwritev_all(file, offset, &slice)?;
        offset += n as u64;
        remaining -= n;
    }
    file.sync_data()
}

#[cfg(unix)]
fn pwritev_all(file: &File, mut offset: u64, slices: &[IoSlice<'_>]) -> io::Result<usize> {
    use std::os::unix::io::AsRawFd;

    const MAX_IOV: usize = 1024;
    let total: usize = slices.iter().map(|s| s.len()).sum();
    if total == 0 {
        return Ok(0);
    }

    let mut iovecs: Vec<libc::iovec> = slices
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| libc::iovec { iov_base: s.as_ptr().cast_mut().cast(), iov_len: s.len() })
        .collect();

    let fd = file.as_raw_fd();
    let mut cursor = iovecs.as_mut_slice();
    while !cursor.is_empty() {
        let chunk_len = cursor.len().min(MAX_IOV);
        let chunk = &cursor[..chunk_len];
        let off = libc::off_t::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL offset exceeds off_t"))?;
        // SAFETY: `fd` is an open `File` borrowed for the duration of this call; `chunk` holds
        // valid `iovec` pointers/lengths derived from live `&IoSlice`s in `slices`, and `chunk_len`
        // is bounded by `MAX_IOV` (1024 <= IOV_MAX).
        let rc = unsafe { libc::pwritev(fd, chunk.as_ptr(), chunk_len as libc::c_int, off) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "pwritev wrote zero bytes"));
        }
        let mut advanced = rc as usize;
        offset += advanced as u64;
        while advanced > 0 && !cursor.is_empty() {
            if advanced >= cursor[0].iov_len {
                advanced -= cursor[0].iov_len;
                cursor = &mut cursor[1..];
            } else {
                // SAFETY: `advanced < cursor[0].iov_len`, so offsetting within the same slice
                // stays strictly in bounds of the underlying borrowed byte slice.
                cursor[0].iov_base = unsafe { cursor[0].iov_base.cast::<u8>().add(advanced).cast() };
                cursor[0].iov_len -= advanced;
                advanced = 0;
            }
        }
    }
    Ok(total)
}

#[cfg(not(unix))]
fn pwritev_all(file: &File, offset: u64, slices: &[IoSlice<'_>]) -> io::Result<usize> {
    use std::io::{Seek, SeekFrom, Write};

    let total: usize = slices.iter().map(|s| s.len()).sum();
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    let mut owned = slices.to_vec();
    let mut cur = owned.as_mut_slice();
    while !cur.is_empty() {
        while cur.first().is_some_and(|s| s.is_empty()) {
            let (_, tail) = std::mem::take(&mut cur).split_first_mut().expect("non-empty");
            cur = tail;
        }
        if cur.is_empty() {
            break;
        }
        match f.write_vectored(cur) {
            Ok(0) => {
                return Err(io::Error::new(io::ErrorKind::WriteZero, "write_vectored wrote zero bytes"));
            }
            Ok(n) => IoSlice::advance_slices(&mut cur, n),
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}
