//! Targeted P1 regression tests for KV-M1 (`wal/uring.rs`: poisoned non-fallback, Drop buffer
//! leak guard, and short `WriteFixed` retry / `WriteZero` handling).

use std::fs::{self, OpenOptions};
use std::io::{self, IoSlice};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::uring::{
    AutoWalBackend, IoUringBackend, PendingWrite, classify_write_cqe, is_uring_unavailable, record_first_err,
};
use super::vectored::WalBackend;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qpx-uring-p1-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn classify_write_cqe_retries_short_writes_and_errors_on_zero() {
    let w = PendingWrite { buf_idx: 2, file_offset: 4096, buf_offset: 0, len: 1024 };

    // 1. Short completion advances file_offset, buf_offset, and shrinks len.
    let rem1 = classify_write_cqe(w, 300).unwrap().expect("remaining slice after short write");
    assert_eq!(rem1, PendingWrite { buf_idx: 2, file_offset: 4396, buf_offset: 300, len: 724 });
    let rem2 = classify_write_cqe(rem1, 700).unwrap().expect("second remaining slice");
    assert_eq!(rem2, PendingWrite { buf_idx: 2, file_offset: 5096, buf_offset: 1000, len: 24 });
    assert_eq!(classify_write_cqe(rem2, 24).unwrap(), None);

    // 2. Zero-byte completion maps to WriteZero.
    let zero_err = classify_write_cqe(rem2, 0).unwrap_err();
    assert_eq!(zero_err.kind(), io::ErrorKind::WriteZero);

    // 3. Negative completion maps to OS error and prefers root error over ECANCELED.
    let mut first = Some(io::Error::from_raw_os_error(libc::ECANCELED));
    let eio = classify_write_cqe(w, -libc::EIO).unwrap_err();
    record_first_err(&mut first, eio);
    assert_eq!(first.unwrap().raw_os_error(), Some(libc::EIO));
}

#[test]
fn poisoned_uring_never_falls_back_to_vectored_and_drop_leaks_buffers() {
    let mut uring = match IoUringBackend::new_with_probe_error(None) {
        Ok(b) => b,
        Err(e) if is_uring_unavailable(&e) => return,
        Err(e) => panic!("unexpected io_uring init failure: {e}"),
    };

    // 1. Normal drop unregisters buffers cleanly without leaking.
    let leaked_clean = Arc::new(AtomicBool::new(false));
    uring.track_drop_leak_for_test(leaked_clean.clone());
    drop(uring);
    assert!(!leaked_clean.load(Ordering::Acquire), "clean drop must unregister and free buffers");

    // 2. Poisoned IoUringBackend drop must forget buffers.
    let mut poisoned_uring = IoUringBackend::new_with_probe_error(None).unwrap();
    let leaked_poison = Arc::new(AtomicBool::new(false));
    poisoned_uring.track_drop_leak_for_test(leaked_poison.clone());
    poisoned_uring.set_poisoned_for_test(true);
    drop(poisoned_uring);
    assert!(leaked_poison.load(Ordering::Acquire), "poisoned drop must forget registered buffers");

    // 3. Failed unregister_buffers() on Drop (simulated by prior unregistration) must forget buffers.
    let mut unreg_fail_uring = IoUringBackend::new_with_probe_error(None).unwrap();
    let leaked_unreg = Arc::new(AtomicBool::new(false));
    unreg_fail_uring.track_drop_leak_for_test(leaked_unreg.clone());
    unreg_fail_uring.unregister_buffers_for_test().unwrap();
    drop(unreg_fail_uring);
    assert!(
        leaked_unreg.load(Ordering::Acquire),
        "failed unregister_buffers in Drop must forget fixed buffers"
    );

    // 4. Poisoned AutoWalBackend::IoUring must never fall back to VectoredSyncBackend or write data.
    let dir = TempDir::new("poison-no-fallback");
    let seg_path = dir.0.join("seg.wal");
    let file = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&seg_path).unwrap();
    file.set_len(8192).unwrap();

    let mut b = IoUringBackend::new_with_probe_error(None).unwrap();
    b.set_poisoned_for_test(true);
    let mut auto = AutoWalBackend::IoUring(Box::new(b));
    assert!(auto.register_segment(&file).is_err());
    assert!(auto.is_io_uring(), "poisoned backend must not silently degrade to vectored");

    let payload = [0xABu8; 512];
    let slices = [IoSlice::new(&payload)];
    assert!(auto.write_batch_and_sync(&file, 0, &slices).is_err());
    assert!(auto.is_io_uring(), "poisoned write must not fall back to vectored");
    let on_disk = fs::read(&seg_path).unwrap();
    assert!(on_disk.iter().all(|&byte| byte == 0), "poisoned write must not write bytes via fallback");
}
