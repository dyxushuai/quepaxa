//! Linux `io_uring` WAL backend (`IOSQE_IO_LINK`-chained `WriteFixed` chunks + direct `sync_data`) with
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
    #[cfg(all(test, not(feature = "shuttle")))]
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
                Err(e) if !b.is_poisoned() && is_uring_unavailable(&e) => {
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
                Err(e) if !b.is_poisoned() && is_uring_unavailable(&e) => {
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
pub(super) fn is_uring_unavailable(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::EPERM | libc::ENOSYS | libc::EOPNOTSUPP | libc::EINVAL))
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod linux_uring {
    use std::fmt;
    use std::fs::File;
    use std::io::{self, IoSlice};
    use std::os::unix::io::AsRawFd;
    #[cfg(test)]
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use io_uring::{IoUring, Probe, opcode, squeue, types};

    use super::{BackendStats, WalBackend};

    const SQ_DEPTH: u32 = 64;
    const POOL_SLOTS: usize = 8;
    const BUF_SIZE: usize = 64 * 1024;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) struct PendingWrite {
        pub(crate) buf_idx: u16,
        pub(crate) file_offset: u64,
        pub(crate) buf_offset: usize,
        pub(crate) len: usize,
    }

    pub(crate) fn record_first_err(first_err: &mut Option<io::Error>, err: io::Error) {
        if first_err.as_ref().is_none_or(|e| {
            e.raw_os_error() == Some(libc::ECANCELED) && err.raw_os_error() != Some(libc::ECANCELED)
        }) {
            *first_err = Some(err);
        }
    }

    pub(crate) fn classify_write_cqe(w: PendingWrite, res: i32) -> Result<Option<PendingWrite>, io::Error> {
        if res < 0 {
            return Err(io::Error::from_raw_os_error(-res));
        }
        if res == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "WriteFixed wrote zero bytes"));
        }
        let n = res as usize;
        if n > w.len {
            return Err(io::Error::other("WriteFixed completion exceeded submitted length"));
        }
        if n < w.len {
            return Ok(Some(PendingWrite {
                buf_idx: w.buf_idx,
                file_offset: w.file_offset + n as u64,
                buf_offset: w.buf_offset + n,
                len: w.len - n,
            }));
        }
        Ok(None)
    }

    /// Linux `io_uring` backend using registered fixed file descriptor, registered fixed buffer
    /// pool, `IOSQE_IO_LINK`-chained `WriteFixed` submissions, and direct `sync_data` durability.
    pub struct IoUringBackend {
        // Declared before `buffers` so the ring drops before fixed buffers if Drop fails.
        ring: IoUring,
        buffers: Vec<Box<[u8]>>,
        has_registered_fd: bool,
        poisoned: bool,
        stats: BackendStats,
        #[cfg(test)]
        leaked_on_drop: Option<Arc<AtomicBool>>,
    }

    impl fmt::Debug for IoUringBackend {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("IoUringBackend")
                .field("pool_slots", &self.buffers.len())
                .field("buf_size", &BUF_SIZE)
                .field("has_registered_fd", &self.has_registered_fd)
                .field("poisoned", &self.poisoned)
                .field("stats", &self.stats)
                .finish_non_exhaustive()
        }
    }

    impl Drop for IoUringBackend {
        fn drop(&mut self) {
            if self.has_registered_fd {
                let _ = self.ring.submitter().unregister_files();
            }
            // Do not free registered fixed buffers if submissions were poisoned or kernel
            // unregistration failed, as DMA/in-flight SQEs may still reference them.
            let unreg_err = !self.poisoned && self.ring.submitter().unregister_buffers().is_err();
            if self.poisoned || unreg_err {
                #[cfg(test)]
                if let Some(flag) = &self.leaked_on_drop {
                    flag.store(true, Ordering::Release);
                }
                std::mem::forget(std::mem::take(&mut self.buffers));
            }
        }
    }

    impl IoUringBackend {
        pub(crate) fn is_poisoned(&self) -> bool {
            self.poisoned
        }

        #[cfg(test)]
        pub(crate) fn set_poisoned_for_test(&mut self, poisoned: bool) {
            self.poisoned = poisoned;
        }

        #[cfg(test)]
        pub(crate) fn track_drop_leak_for_test(&mut self, leaked: Arc<AtomicBool>) {
            self.leaked_on_drop = Some(leaked);
        }

        #[cfg(test)]
        pub(crate) fn unregister_buffers_for_test(&self) -> io::Result<()> {
            self.ring.submitter().unregister_buffers()
        }

        /// Like [`IoUringBackend::new_with_probe_error`], injecting `injected_errno` when `Some` to test fallback handling.
        ///
        /// # Errors
        ///
        /// Returns the injected OS error or any `io_uring` setup/registration failure.
        pub fn new_with_probe_error(injected_errno: Option<i32>) -> io::Result<Self> {
            if let Some(errno) = injected_errno {
                return Err(io::Error::from_raw_os_error(errno));
            }
            let ring = IoUring::builder()
                .setup_coop_taskrun()
                .build(SQ_DEPTH)
                .or_else(|_| IoUring::new(SQ_DEPTH))?;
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
            // buffers before `buffers` is deallocated (or forgets them if unregistration fails).
            unsafe { ring.submitter().register_buffers(&iovecs)? };

            Ok(Self {
                ring,
                buffers,
                has_registered_fd: false,
                poisoned: false,
                stats: BackendStats::default(),
                #[cfg(test)]
                leaked_on_drop: None,
            })
        }

        fn submit_writes(&mut self, offset: u64, filled: &[usize]) -> io::Result<()> {
            let mut pending =
                [PendingWrite { buf_idx: 0, file_offset: 0, buf_offset: 0, len: 0 }; POOL_SLOTS];
            let mut pending_len = filled.len();
            let mut cur_off = offset;
            for (idx, &len) in filled.iter().enumerate() {
                let _ = u32::try_from(len).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "WriteFixed chunk exceeds u32")
                })?;
                pending[idx] = PendingWrite { buf_idx: idx as u16, file_offset: cur_off, buf_offset: 0, len };
                cur_off += len as u64;
            }

            while pending_len > 0 {
                let sqe_count = pending_len;
                let mut sq = self.ring.submission();
                if sq.capacity().saturating_sub(sq.len()) < sqe_count {
                    return Err(io::Error::other("io_uring submission queue full"));
                }
                for (slot, w) in pending[..sqe_count].iter().enumerate() {
                    let slice = &self.buffers[w.buf_idx as usize][w.buf_offset..w.buf_offset + w.len];
                    let mut entry =
                        opcode::WriteFixed::new(types::Fixed(0), slice.as_ptr(), w.len as u32, w.buf_idx)
                            .offset(w.file_offset)
                            .build()
                            .user_data(slot as u64 + 1);
                    if slot + 1 < sqe_count {
                        entry = entry.flags(squeue::Flags::IO_LINK);
                    }
                    // SAFETY: `self.buffers[w.buf_idx]` is a registered fixed buffer whose slice
                    // remains immutable and live until all `sqe_count` CQEs are reaped below (or
                    // `self.poisoned` prevents buffer reuse and leaks `self.buffers` on drop).
                    unsafe {
                        sq.push(&entry).map_err(|_| io::Error::other("io_uring submission queue full"))?;
                    }
                }
                drop(sq);

                let mut first_err: Option<io::Error> = None;
                let mut next_pending: [Option<PendingWrite>; POOL_SLOTS] = [None; POOL_SLOTS];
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
                        let slot = cqe.user_data().saturating_sub(1) as usize;
                        let Some(&w) = pending[..sqe_count].get(slot) else {
                            self.poisoned = true;
                            return Err(io::Error::other("unexpected io_uring CQE user_data"));
                        };
                        match classify_write_cqe(w, cqe.result()) {
                            Ok(Some(rem)) => next_pending[slot] = Some(rem),
                            Ok(None) => {}
                            Err(err) => record_first_err(&mut first_err, err),
                        }
                    }
                }
                if let Some(err) = first_err {
                    return Err(err);
                }
                pending_len = 0;
                for rem in next_pending.into_iter().flatten() {
                    pending[pending_len] = rem;
                    pending_len += 1;
                }
            }
            Ok(())
        }
    }

    impl WalBackend for IoUringBackend {
        fn name(&self) -> &'static str {
            "io-uring"
        }

        fn register_segment(&mut self, file: &File) -> io::Result<()> {
            if self.poisoned {
                return Err(io::Error::other("io_uring backend poisoned after incomplete submission"));
            }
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
                let mut filled = [0usize; POOL_SLOTS];
                let mut filled_len = 0usize;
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
                        filled[filled_len] = buf_pos;
                        filled_len += 1;
                    }
                }
                let chunk_bytes: usize = filled[..filled_len].iter().sum();
                self.submit_writes(cur_off, &filled[..filled_len])?;
                cur_off += chunk_bytes as u64;
            }
            // Issue `fdatasync` directly on the WAL thread so Linux `io_uring` does not punt
            // `IORING_OP_FSYNC` to remote `io-wq` kernel threads on buffered filesystems.
            file.sync_data()?;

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
#[cfg(all(test, target_os = "linux", feature = "io-uring"))]
pub(super) use linux_uring::{PendingWrite, classify_write_cqe, record_first_err};
