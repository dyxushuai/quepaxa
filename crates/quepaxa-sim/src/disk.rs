//! Virtual byte-level WAL framing, torn-tail recovery, and corruption helpers for simulation.

use bytes::Bytes;
use quepaxa::{Config, Error, Replica, Timestamp};

use crate::rng::SplitMix64;

/// A simulated byte-level torn or corrupt trailing WAL frame paired with its unstripped tail.
#[derive(Clone, Debug)]
pub struct TornTail {
    /// Byte stream containing `prefix` followed by the torn or corrupt trailing frame.
    pub stream: Vec<u8>,
    /// Unstripped trailing record bytes that direct recovery must reject as `CorruptRecord`.
    pub unstripped_tail: Bytes,
}

/// Injects either a truncated trailing frame or a bit-flipped trailing frame after `prefix`.
#[must_use]
pub fn tear(rng: &mut SplitMix64, prefix: &[Bytes], torn_bytes: &Bytes) -> TornTail {
    let (stream, unstripped_tail) = if rng.below(2) == 0 && torn_bytes.len() > 1 {
        let cut_bytes = 1 + rng.below((torn_bytes.len() - 1) as u64) as usize;
        (encode_with_torn_tail(prefix, torn_bytes, 4 + cut_bytes), torn_bytes.slice(..cut_bytes))
    } else {
        let pos = rng.below(torn_bytes.len() as u64) as usize;
        let mut bad = torn_bytes.to_vec();
        bad[pos] ^= 0x5A;
        let bad = Bytes::from(bad);
        (encode_with_torn_tail(prefix, &bad, 4 + bad.len()), bad)
    };
    TornTail { stream, unstripped_tail }
}

impl TornTail {
    /// Verifies that unstripped recovery rejects `unstripped_tail` with `CorruptRecord` at
    /// `prefix.len()`, and that byte-log recovery recovers `prefix` verbatim.
    ///
    /// # Errors
    ///
    /// Returns an error description if the unstripped tail is accepted or recovery alters `prefix`.
    pub fn verify(self, cfg: &Config, prefix: &[Bytes], now: Timestamp) -> Result<(), String> {
        self.verify_with(
            cfg,
            prefix,
            now,
            |recs| Replica::new(cfg.clone(), recs, now).map(|_| ()),
            |err, expected_idx| matches!(err, Error::CorruptRecord { index } if *index == expected_idx),
        )
    }

    /// Verifies torn-tail rejection using a custom recovery closure (e.g. `MultiShard::recover_group`).
    ///
    /// # Errors
    ///
    /// Returns an error description if the unstripped tail is not rejected at `prefix.len()` or
    /// byte-log recovery alters `prefix`.
    pub fn verify_with<E: core::fmt::Debug>(
        self,
        cfg: &Config,
        prefix: &[Bytes],
        now: Timestamp,
        recover: impl FnOnce(Vec<Bytes>) -> Result<(), E>,
        is_corrupt_at: impl FnOnce(&E, usize) -> bool,
    ) -> Result<(), String> {
        let expected_idx = prefix.len();
        let mut combined = prefix.to_vec();
        combined.push(self.unstripped_tail);
        check_unstripped_rejected(expected_idx, recover(combined), is_corrupt_at)?;
        let recovered = recover_byte_log(cfg, &self.stream, now)
            .map_err(|e| format!("torn tail recovery failed: {e}"))?;
        if recovered != prefix {
            return Err("torn tail recovery altered committed prefix".to_string());
        }
        Ok(())
    }
}

fn check_unstripped_rejected<E: core::fmt::Debug>(
    expected_idx: usize,
    res: Result<(), E>,
    is_corrupt_at: impl FnOnce(&E, usize) -> bool,
) -> Result<(), String> {
    match res {
        Err(ref e) if is_corrupt_at(e, expected_idx) => Ok(()),
        Err(other) => Err(format!("expected CorruptRecord {{ index: {expected_idx} }}, got {other:?}")),
        Ok(()) => {
            Err(format!("Replica::new unexpectedly accepted torn/corrupt tail at index {expected_idx}"))
        }
    }
}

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
    check_unstripped_rejected(
        expected_idx,
        Replica::new(cfg.clone(), combined, now).map(|_| ()),
        |e, idx| matches!(e, Error::CorruptRecord { index } if *index == idx),
    )
}
