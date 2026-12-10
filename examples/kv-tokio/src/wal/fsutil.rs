//! Shared durable directory creation and directory-sync helpers.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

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
