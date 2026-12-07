//! Linux `io_uring` WAL backend (`WriteFixed` + `IOSQE_IO_LINK` -> `Fsync(DATASYNC)`) with
//! automatic fallback to [`VectoredSyncBackend`] on `EPERM` / `ENOSYS`.

use std::fs::File;
use std::io::{self, IoSlice};

use super::vectored::{BackendStats, VectoredSyncBackend, WalBackend};

/// Static dispatch wrapper selecting `io_uring` on Linux when available and falling back to
/// [`VectoredSyncBackend`] cleanly on `EPERM`, `ENOSYS`, or non-Linux platforms.
#[derive(Debug)]
pub enum AutoWalBackend {
    /// Cross-platform vectored `pwritev` + `sync_data` fallback or explicit choice.
    Vectored(VectoredSyncBackend),
    /// Linux `io_uring` fixed-fd + fixed-buffer linked write/fsync backend.
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    IoUring(Box<IoUringBackend>),
}

impl AutoWalBackend {
    /// Opens the preferred backend, automatically falling back to [`VectoredSyncBackend`] if
    /// `io_uring` initialization or syscall probing fails with `EPERM`/`ENOSYS`/`EOPNOTSUPP`.
    #[must_use]
    pub fn open(prefer_uring: bool) -> Self {
        Self::open_with_probe_error(prefer_uring, None)
    }

    /// Like [`Self::open`], allowing deterministic error-injection (e.g. `libc::EPERM`,
    /// `libc::ENOSYS`) to exercise the fallback path on any kernel.
    #[must_use]
    pub fn open_with_probe_error(prefer_uring: bool, injected_errno: Option<i32>) -> Self {
        if !prefer_uring {
            return Self::Vectored(VectoredSyncBackend::new());
        }
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            match IoUringBackend::new_with_probe_error(injected_errno) {
                Ok(uring) => Self::IoUring(Box::new(uring)),
                Err(e) if is_uring_unavailable(&e) => Self::Vectored(VectoredSyncBackend::new()),
                Err(_) => Self::Vectored(VectoredSyncBackend::new()),
            }
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        {
            let _ = injected_errno;
            Self::Vectored(VectoredSyncBackend::new())
        }
    }

    /// Returns `true` if the active backend is `io_uring`.
    #[allow(dead_code, reason = "used by M3.3 io_uring tests")]
    #[must_use]
    pub fn is_io_uring(&self) -> bool {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            matches!(self, Self::IoUring(_))
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        {
            false
        }
    }
}

impl WalBackend for AutoWalBackend {
    fn name(&self) -> &'static str {
        match self {
            Self::Vectored(b) => b.name(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::IoUring(b) => b.name(),
        }
    }

    fn register_segment(&mut self, file: &File) -> io::Result<()> {
        match self {
            Self::Vectored(b) => b.register_segment(file),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::IoUring(b) => match b.register_segment(file) {
                Ok(()) => Ok(()),
                Err(e) if is_uring_unavailable(&e) => {
                    let mut fallback = VectoredSyncBackend::new();
                    fallback.register_segment(file)?;
                    *self = Self::Vectored(fallback);
                    Ok(())
                }
                Err(e) => Err(e),
            },
        }
    }

    fn write_batch_and_sync(
        &mut self,
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize> {
        match self {
            Self::Vectored(b) => b.write_batch_and_sync(file, offset, slices),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::IoUring(b) => match b.write_batch_and_sync(file, offset, slices) {
                Ok(n) => Ok(n),
                Err(e) if is_uring_unavailable(&e) => {
                    let mut fallback = VectoredSyncBackend::new();
                    let n = fallback.write_batch_and_sync(file, offset, slices)?;
                    *self = Self::Vectored(fallback);
                    Ok(n)
                }
                Err(e) => Err(e),
            },
        }
    }

    fn stats(&self) -> BackendStats {
        match self {
            Self::Vectored(b) => b.stats(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::IoUring(b) => b.stats(),
        }
    }
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
fn is_uring_unavailable(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::EPERM | libc::ENOSYS | libc::EOPNOTSUPP | libc::EINVAL))
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod linux_uring {
    use std::fmt;
    use std::fs::File;
    use std::io::{self, IoSlice};
    use std::os::unix::io::AsRawFd;

    use io_uring::{IoUring, Probe, opcode, squeue, types};

    use super::{BackendStats, WalBackend};

    const SQ_DEPTH: u32 = 64;
    const POOL_SLOTS: usize = 8;
    const BUF_SIZE: usize = 64 * 1024;

    /// Linux `io_uring` backend using registered fixed file descriptor, registered fixed buffer
    /// pool, and `IOSQE_IO_LINK`-chained `WriteFixed` -> `Fsync(DATASYNC)` submissions.
    pub struct IoUringBackend {
        // Declared before `buffers` so the ring drops before fixed buffers if Drop fails.
        ring: IoUring,
        buffers: Vec<Box<[u8]>>,
        has_registered_fd: bool,
        poisoned: bool,
        stats: BackendStats,
    }

    impl fmt::Debug for IoUringBackend {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("IoUringBackend")
                .field("pool_slots", &self.buffers.len())
                .field("buf_size", &BUF_SIZE)
                .field("has_registered_fd", &self.has_registered_fd)
                .field("stats", &self.stats)
                .finish_non_exhaustive()
        }
    }

    impl Drop for IoUringBackend {
        fn drop(&mut self) {
            if self.has_registered_fd {
                let _ = self.ring.submitter().unregister_files();
            }
            let _ = self.ring.submitter().unregister_buffers();
        }
    }

    impl IoUringBackend {
        /// Probes kernel `io_uring` support and registers the fixed buffer pool.
        ///
        /// # Errors
        ///
        /// Returns [`io::Error`] (typically `EPERM`, `ENOSYS`, or `EOPNOTSUPP`) if `io_uring` or
        /// `WriteFixed`/`Fsync` opcodes are blocked or unsupported.
        #[allow(dead_code, reason = "used by M3.3 io_uring tests")]
        pub fn new() -> io::Result<Self> {
            Self::new_with_probe_error(None)
        }

        /// Like [`Self::new`], injecting `injected_errno` when `Some` to test fallback handling.
        ///
        /// # Errors
        ///
        /// Returns the injected OS error or any `io_uring` setup/registration failure.
        pub fn new_with_probe_error(injected_errno: Option<i32>) -> io::Result<Self> {
            if let Some(errno) = injected_errno {
                return Err(io::Error::from_raw_os_error(errno));
            }
            let ring = IoUring::new(SQ_DEPTH)?;
            let mut probe = Probe::new();
            ring.submitter().register_probe(&mut probe)?;
            if !probe.is_supported(opcode::WriteFixed::CODE) || !probe.is_supported(opcode::Fsync::CODE) {
                return Err(io::Error::from_raw_os_error(libc::ENOSYS));
            }

            let mut buffers: Vec<Box<[u8]>> =
                (0..POOL_SLOTS).map(|_| vec![0u8; BUF_SIZE].into_boxed_slice()).collect();
            let iovecs: Vec<libc::iovec> = buffers
                .iter_mut()
                .map(|b| libc::iovec { iov_base: b.as_mut_ptr().cast(), iov_len: b.len() })
                .collect();
            // SAFETY: Each `Box<[u8]>` in `buffers` is heap-allocated with stable address and
            // size `BUF_SIZE`, lives inside `Self` after `ring`, and `Drop` unregisters the
            // buffers before `buffers` is deallocated.
            unsafe { ring.submitter().register_buffers(&iovecs)? };

            Ok(Self {
                ring,
                buffers,
                has_registered_fd: false,
                poisoned: false,
                stats: BackendStats::default(),
            })
        }

        fn submit_chunk(&mut self, offset: u64, filled: &[usize], with_fsync: bool) -> io::Result<()> {
            let sqe_count = filled.len() + usize::from(with_fsync);
            let mut cur_off = offset;
            let mut sq = self.ring.submission();
            if sq.capacity().saturating_sub(sq.len()) < sqe_count {
                return Err(io::Error::other("io_uring submission queue full"));
            }
            for (idx, &len) in filled.iter().enumerate() {
                let is_last_write = idx + 1 == filled.len();
                let mut entry = opcode::WriteFixed::new(
                    types::Fixed(0),
                    self.buffers[idx].as_ptr(),
                    u32::try_from(len).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidInput, "WriteFixed chunk exceeds u32")
                    })?,
                    idx as u16,
                )
                .offset(cur_off)
                .build()
                .user_data(idx as u64 + 1);
                if !is_last_write || with_fsync {
                    entry = entry.flags(squeue::Flags::IO_LINK);
                }
                // SAFETY: `self.buffers[idx]` is a registered fixed buffer whose slice remains
                // immutable and live until all `sqe_count` CQEs are reaped below (or `self.poisoned`
                // prevents further reuse of `self.buffers` if reaping ever fails).
                unsafe {
                    sq.push(&entry).map_err(|_| io::Error::other("io_uring submission queue full"))?;
                }
                cur_off += len as u64;
            }
            if with_fsync {
                let fsync = opcode::Fsync::new(types::Fixed(0))
                    .flags(types::FsyncFlags::DATASYNC)
                    .build()
                    .user_data(u64::MAX);
                // SAFETY: `Fsync` references registered `Fixed(0)` whose `File` is borrowed for
                // the duration of `write_batch_and_sync` and waited on before returning.
                unsafe {
                    sq.push(&fsync).map_err(|_| io::Error::other("io_uring submission queue full"))?;
                }
            }
            drop(sq);

            let mut first_err: Option<io::Error> = None;
            let mut reaped = 0usize;
            while reaped < sqe_count {
                match self.ring.submit_and_wait(sqe_count - reaped) {
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) => {
                        for _ in self.ring.completion() {
                            reaped += 1;
                        }
                        if reaped < sqe_count {
                            self.poisoned = true;
                        }
                        return Err(e);
                    }
                }
                for cqe in self.ring.completion() {
                    reaped += 1;
                    let res = cqe.result();
                    if res < 0 {
                        if first_err.as_ref().is_none_or(|e| {
                            e.raw_os_error() == Some(libc::ECANCELED) && -res != libc::ECANCELED
                        }) {
                            first_err = Some(io::Error::from_raw_os_error(-res));
                        }
                    } else if cqe.user_data() != u64::MAX {
                        let idx = (cqe.user_data() - 1) as usize;
                        if let Some(&expected) = filled.get(idx)
                            && (res as usize) != expected
                            && first_err.is_none()
                        {
                            first_err = Some(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "short WriteFixed completion on WAL segment",
                            ));
                        }
                    }
                }
            }
            if let Some(err) = first_err {
                return Err(err);
            }
            Ok(())
        }
    }

    impl WalBackend for IoUringBackend {
        fn name(&self) -> &'static str {
            "io-uring"
        }

        fn register_segment(&mut self, file: &File) -> io::Result<()> {
            let fd = file.as_raw_fd();
            if self.has_registered_fd {
                self.ring.submitter().register_files_update(0, &[fd])?;
            } else {
                self.ring.submitter().register_files(&[fd])?;
                self.has_registered_fd = true;
            }
            Ok(())
        }

        fn write_batch_and_sync(
            &mut self,
            file: &File,
            offset: u64,
            slices: &[IoSlice<'_>],
        ) -> io::Result<usize> {
            if self.poisoned {
                return Err(io::Error::other("io_uring backend poisoned after incomplete submission"));
            }
            if !self.has_registered_fd {
                self.register_segment(file)?;
            }
            let total: usize = slices.iter().map(|s| s.len()).sum();
            if total == 0 {
                return Ok(0);
            }

            let mut slice_idx = 0usize;
            let mut slice_off = 0usize;
            let mut cur_off = offset;
            let mut remaining = total;

            while remaining > 0 {
                let mut filled = Vec::with_capacity(POOL_SLOTS);
                for buf in &mut self.buffers {
                    if remaining == 0 {
                        break;
                    }
                    let mut buf_pos = 0usize;
                    while buf_pos < BUF_SIZE && slice_idx < slices.len() {
                        let s = &slices[slice_idx][slice_off..];
                        if s.is_empty() {
                            slice_idx += 1;
                            slice_off = 0;
                            continue;
                        }
                        let take = s.len().min(BUF_SIZE - buf_pos);
                        buf[buf_pos..buf_pos + take].copy_from_slice(&s[..take]);
                        buf_pos += take;
                        slice_off += take;
                        remaining -= take;
                        if slice_off == slices[slice_idx].len() {
                            slice_idx += 1;
                            slice_off = 0;
                        }
                    }
                    if buf_pos > 0 {
                        filled.push(buf_pos);
                    }
                }
                let is_final = remaining == 0;
                let chunk_bytes: usize = filled.iter().sum();
                self.submit_chunk(cur_off, &filled, is_final)?;
                cur_off += chunk_bytes as u64;
            }

            self.stats.batches_written += 1;
            self.stats.bytes_written += total as u64;
            self.stats.fsync_count += 1;
            Ok(total)
        }

        fn stats(&self) -> BackendStats {
            self.stats
        }
    }
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
pub use linux_uring::IoUringBackend;
