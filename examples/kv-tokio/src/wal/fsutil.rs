//! Shared durable directory creation and directory-sync helpers.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Atomically writes `dir/tmp` via `write_fn`, fsyncs it, renames over `dir/dst`, and fsyncs `dir`.
pub(crate) fn write_file_atomic_with(
    dir: &Path,
    tmp: &str,
    dst: &str,
    write_fn: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let tmp_path = dir.join(tmp);
    let mut f = File::create(&tmp_path)?;
    write_fn(&mut f)?;
    f.sync_all()?;
    fs::rename(&tmp_path, dir.join(dst))?;
    sync_dir(dir)
}

/// Atomically writes `bytes` to `dir/dst` via `dir/tmp`, fsyncing both file and parent directory.
pub(crate) fn write_file_atomic(dir: &Path, tmp: &str, dst: &str, bytes: &[u8]) -> io::Result<()> {
    write_file_atomic_with(dir, tmp, dst, |f| f.write_all(bytes))
}

/// Creates `dir` and all missing ancestors, flushing newly created parent directories.
///
/// # Errors
///
/// Returns [`io::Error`] if directory creation or metadata synchronization fails.
pub(crate) fn create_dir_durably(dir: &Path) -> io::Result<()> {
    let dir = std::path::absolute(dir)?;
    let created: Vec<PathBuf> = dir.ancestors().take_while(|d| !d.exists()).map(Path::to_path_buf).collect();
    fs::create_dir_all(&dir)?;
    for parent in dir.ancestors().skip(1) {
        match sync_dir(parent) {
            Err(e)
                if e.kind() == io::ErrorKind::PermissionDenied
                    && !created.iter().any(|c| c.parent() == Some(parent)) => {}
            r => r?,
        }
    }
    Ok(())
}

/// Flushes directory metadata (`fsync`) for `dir` on Unix; no-op on non-Unix platforms.
///
/// # Errors
///
/// Returns [`io::Error`] on Unix if opening or syncing `dir` fails.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Flushes directory metadata (`fsync`) for `dir` on Unix; no-op on non-Unix platforms.
///
/// # Errors
///
/// Never fails on non-Unix platforms.
#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}
