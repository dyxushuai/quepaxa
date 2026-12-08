//! Virtual byte-level WAL framing, torn-tail recovery, and corruption helpers for simulation.

use bytes::Bytes;
use quepaxa::{Config, Error, Replica, Timestamp};

/// Encodes durable `Record` frames into a length-prefixed byte stream (`[len: u32 LE][bytes]`).
#[must_use]
pub fn encode_byte_log(records: &[Bytes]) -> Vec<u8> {
    let cap = records.iter().map(|r| 4 + r.len()).sum();
    let mut out = Vec::with_capacity(cap);
    for rec in records {
        let len = u32::try_from(rec.len()).expect("durable record fits in u32");
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(rec);
    }
    out
}

/// Encodes `prefix` followed by a torn or byte-corrupted trailing frame `tail`.
#[must_use]
pub fn encode_with_torn_tail(prefix: &[Bytes], tail: &[u8], keep_tail_bytes: usize) -> Vec<u8> {
    let mut stream = encode_byte_log(prefix);
    let len = u32::try_from(tail.len()).expect("durable record fits in u32");
    let mut framed = Vec::with_capacity(4 + tail.len());
    framed.extend_from_slice(&len.to_le_bytes());
    framed.extend_from_slice(tail);
    let keep = keep_tail_bytes.min(framed.len());
    stream.extend_from_slice(&framed[..keep]);
    stream
}

/// Scans a byte-level WAL stream, stripping at most one incomplete/corrupt trailing record and
/// rejecting any mid-file or `CoreState` corruption with [`Error::CorruptRecord`] or
/// [`Error::InvalidCoreState`].
///
/// # Errors
///
/// Returns the underlying [`Error`] if any non-tail record is corrupt, if `CoreState` fails
/// verification, or if the remaining prefix fails `Replica::new`.
pub fn recover_byte_log(cfg: &Config, stream: &[u8], now: Timestamp) -> Result<Vec<Bytes>, Error> {
    let mut frames = Vec::new();
    let mut pos = 0usize;
    let mut saw_truncated_tail = false;

    while pos < stream.len() {
        if stream.len() - pos < 4 {
            saw_truncated_tail = true;
            break;
        }
        let len =
            u32::from_le_bytes([stream[pos], stream[pos + 1], stream[pos + 2], stream[pos + 3]]) as usize;
        if pos + 4 + len > stream.len() {
            saw_truncated_tail = true;
            break;
        }
        frames.push(Bytes::copy_from_slice(&stream[pos + 4..pos + 4 + len]));
        pos += 4 + len;
    }

    if frames.is_empty() {
        return Ok(Vec::new());
    }

    match Replica::new(cfg.clone(), frames.clone(), now) {
        Ok(_) => Ok(frames),
        Err(Error::CorruptRecord { index }) if !saw_truncated_tail && index + 1 == frames.len() => {
            frames.pop();
            if frames.is_empty() {
                return Ok(Vec::new());
            }
            Replica::new(cfg.clone(), frames.clone(), now).map(|_| frames)
        }
        Err(err) => Err(err),
    }
}

/// Checks that passing `bad_tail` directly to [`Replica::new`] after `prefix` fails with
/// [`Error::CorruptRecord`] at `prefix.len()`.
///
/// # Errors
///
/// Returns an error description if `Replica::new` unexpectedly accepts or returns a different error.
pub fn assert_unstripped_tail_rejected(
    cfg: &Config,
    prefix: &[Bytes],
    bad_tail: Bytes,
    now: Timestamp,
) -> Result<(), String> {
    let expected_idx = prefix.len();
    let mut combined = prefix.to_vec();
    combined.push(bad_tail);
    match Replica::new(cfg.clone(), combined, now) {
        Err(Error::CorruptRecord { index }) if index == expected_idx => Ok(()),
        Err(other) => Err(format!("expected CorruptRecord {{ index: {expected_idx} }}, got {other:?}")),
        Ok(_) => Err(format!("Replica::new unexpectedly accepted torn/corrupt tail at index {expected_idx}")),
    }
}
