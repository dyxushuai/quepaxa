//! Atomic fsynced tombstone store (`tombstones.bin`) preventing deleted group resurrection (K3).

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use quepaxa_multi::GroupId;

const TOMBSTONE_MAGIC: [u8; 4] = *b"QTMB";
const TOMBSTONE_VERSION: u16 = 1;
const TOMBSTONE_FILE: &str = "tombstones.bin";
const TOMBSTONE_TMP: &str = "tombstones.tmp";

/// Loads persisted group tombstones from `dir/tombstones.bin`.
///
/// Returns an empty set when the file does not exist yet; fails with [`io::ErrorKind::InvalidData`]
/// on checksum or framing corruption.
pub(crate) fn load_tombstones(dir: &Path) -> io::Result<BTreeSet<GroupId>> {
    let path = dir.join(TOMBSTONE_FILE);
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        Err(e) => return Err(e),
    };
    decode_tombstones(&bytes)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt tombstones.bin"))
}

/// Atomically writes and fsyncs `tombstones` to `dir/tombstones.bin` + syncs `dir`.
pub(crate) fn save_tombstones(dir: &Path, tombstones: &BTreeSet<GroupId>) -> io::Result<()> {
    let mut buf = Vec::with_capacity(16 + tombstones.len() * 8);
    buf.extend_from_slice(&TOMBSTONE_MAGIC);
    buf.extend_from_slice(&TOMBSTONE_VERSION.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes());
    let count = u32::try_from(tombstones.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "tombstone count overflow"))?;
    buf.extend_from_slice(&count.to_le_bytes());
    for &gid in tombstones {
        buf.extend_from_slice(&gid.0.to_le_bytes());
    }
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());

    let tmp = dir.join(TOMBSTONE_TMP);
    let mut f = File::create(&tmp)?;
    f.write_all(&buf)?;
    f.sync_all()?;
    fs::rename(&tmp, dir.join(TOMBSTONE_FILE))?;
    sync_dir(dir)
}

fn decode_tombstones(bytes: &[u8]) -> Option<BTreeSet<GroupId>> {
    if bytes.len() < 16 {
        return None;
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    let expected = u32::from_le_bytes(crc_bytes.try_into().ok()?);
    if crc32c::crc32c(body) != expected {
        return None;
    }
    if body.get(0..4)? != TOMBSTONE_MAGIC
        || u16::from_le_bytes(body.get(4..6)?.try_into().ok()?) != TOMBSTONE_VERSION
    {
        return None;
    }
    let count = u32::from_le_bytes(body.get(8..12)?.try_into().ok()?) as usize;
    let expected_len = 12usize.checked_add(count.checked_mul(8)?)?;
    if body.len() != expected_len {
        return None;
    }
    let mut out = BTreeSet::new();
    for i in 0..count {
        let off = 12 + i * 8;
        let gid = u64::from_le_bytes(body[off..off + 8].try_into().ok()?);
        out.insert(GroupId(gid));
    }
    Some(out)
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}
