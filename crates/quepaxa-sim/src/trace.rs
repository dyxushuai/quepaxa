//! Bounded simulation trace ring with zero-allocation streaming FNV-1a hashing.

use std::collections::VecDeque;

const DEFAULT_RING_CAP: usize = 400;

enum TraceEntry {
    Commit { now: u64, node: usize, slot: u64, entries: usize },
    Text(String),
}

impl TraceEntry {
    fn format(&self) -> String {
        match self {
            Self::Commit { now, node, slot, entries } => {
                format!("{now} n{node} commit {slot} ({entries} entries)")
            }
            Self::Text(s) => s.clone(),
        }
    }
}

/// Streaming FNV-1a trace hasher backed by a bounded ring buffer for failure tails.
pub(crate) struct TraceLog {
    hash: u64,
    ring: VecDeque<TraceEntry>,
    cap: usize,
}

impl TraceLog {
    pub(crate) fn new() -> Self {
        let env_tail = std::env::var("QPX_TAIL").ok().and_then(|s| s.parse().ok()).unwrap_or(0);
        let cap = DEFAULT_RING_CAP.max(env_tail);
        Self { hash: 0xcbf2_9ce4_8422_2325, ring: VecDeque::with_capacity(cap), cap }
    }

    #[inline]
    fn feed(&mut self, bytes: &[u8]) {
        let mut h = self.hash;
        for &b in bytes {
            h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
        self.hash = h;
    }

    fn push_entry(&mut self, entry: TraceEntry) {
        if self.ring.len() == self.cap {
            self.ring.pop_front();
        }
        self.ring.push_back(entry);
    }

    /// Records a commit line without formatting a `String` on the hot path.
    pub(crate) fn commit(&mut self, now: u64, node: usize, slot: u64, entries: usize) {
        let mut buf = [0u8; 96];
        let mut pos = 0;
        pos = push_u64(&mut buf, pos, now);
        pos = push_bytes(&mut buf, pos, b" n");
        pos = push_u64(&mut buf, pos, node as u64);
        pos = push_bytes(&mut buf, pos, b" commit ");
        pos = push_u64(&mut buf, pos, slot);
        pos = push_bytes(&mut buf, pos, b" (");
        pos = push_u64(&mut buf, pos, entries as u64);
        pos = push_bytes(&mut buf, pos, b" entries)\n");
        self.feed(&buf[..pos]);
        self.push_entry(TraceEntry::Commit { now, node, slot, entries });
    }

    /// Records a pre-formatted non-commit line (rare control/fault events).
    pub(crate) fn line(&mut self, line: String) {
        self.feed(line.as_bytes());
        self.feed(b"\n");
        self.push_entry(TraceEntry::Text(line));
    }

    pub(crate) fn hash(&self) -> u64 {
        self.hash
    }

    pub(crate) fn tail(&self, n: usize) -> String {
        let skip = self.ring.len().saturating_sub(n);
        let mut out = String::new();
        for (idx, entry) in self.ring.iter().skip(skip).enumerate() {
            if idx > 0 {
                out.push('\n');
            }
            out.push_str(&entry.format());
        }
        out
    }
}

#[inline]
fn push_bytes(buf: &mut [u8], pos: usize, src: &[u8]) -> usize {
    buf[pos..pos + src.len()].copy_from_slice(src);
    pos + src.len()
}

#[inline]
fn push_u64(buf: &mut [u8], pos: usize, mut v: u64) -> usize {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    loop {
        i -= 1;
        tmp[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    push_bytes(buf, pos, &tmp[i..])
}
