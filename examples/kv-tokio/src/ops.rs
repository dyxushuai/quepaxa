//! Requests that go into the log, etcd-shaped: put, delete range, range (inside a
//! transaction) and single-level transactions. Every replica applies a committed request
//! the same way, so results and revisions agree everywhere.
//!
//! Encoding: `[tag u8]` then the request's fields; byte strings are `[len u32][bytes]`,
//! little endian. A transaction's branches hold no transaction.

use std::sync::Arc;

use crate::kv::{Entry, Kv};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeReq {
    pub key: Vec<u8>,
    /// See [`crate::kv::in_range`].
    pub end: Vec<u8>,
    /// At most this many keys (0: no limit).
    pub limit: u64,
    pub count_only: bool,
    pub keys_only: bool,
}

impl RangeReq {
    /// One key, its value included.
    pub fn key(key: &[u8]) -> Self {
        Self { key: key.to_vec(), end: Vec::new(), limit: 0, count_only: false, keys_only: false }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Value(Vec<u8>),
    Version(u64),
    Create(u64),
    Mod(u64),
}

/// The discriminant is the log encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Cmp {
    Equal = 0,
    NotEqual = 1,
    Less = 2,
    Greater = 3,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Compare {
    pub key: Vec<u8>,
    pub cmp: Cmp,
    pub target: Target,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    Range(RangeReq),
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        prev_kv: bool,
    },
    Delete {
        key: Vec<u8>,
        end: Vec<u8>,
        prev_kv: bool,
    },
    Txn {
        compares: Vec<Compare>,
        success: Vec<Request>,
        failure: Vec<Request>,
    },
    /// Replicated online split barrier: truncates `parent` at `key` (`[key..)`) and records child seed.
    Split {
        key: Vec<u8>,
        child: u64,
        members: Vec<u32>,
    },
    /// Replicated merge freeze barrier: prevents any further writes or splits on `source`.
    MergeFreeze {
        target: u64,
        source_start: Vec<u8>,
        source_end: Option<Vec<u8>>,
    },
    /// Replicated merge unfreeze barrier: clears `frozen_for_merge` when matching `(target, attempt)`.
    MergeUnfreeze {
        target: u64,
        attempt: u64,
    },
    /// Replicated merge abort barrier committed on `target` before unfreezing `source`.
    MergeAbort {
        source: u64,
        attempt: u64,
    },
    /// Replicated chunked merge absorption: commits a chunk of `source`'s exported KV entries into `target`'s log.
    AbsorbChunk {
        source: u64,
        attempt: u64,
        part: u32,
        is_last: bool,
        source_start: Vec<u8>,
        source_end: Option<Vec<u8>>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    },
}

pub type Kvs = Vec<(Arc<[u8]>, Entry)>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Response {
    Range { kvs: Kvs, more: bool, count: u64 },
    Put { prev: Option<Entry> },
    Delete { deleted: u64, prev: Kvs },
    Txn { succeeded: bool, responses: Vec<Response> },
    Split,
    MergeFreeze,
    MergeUnfreeze,
    MergeAbort,
    Absorb,
}

/// A request's result and the store revision after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    pub revision: u64,
    pub response: Response,
}

/// Maximum compares or operations allowed per branch (`success` or `failure`) of a `Txn`.
pub const MAX_TXN_OPS: usize = 128;
/// Maximum range-scan operations allowed across a `Txn`.
pub const MAX_TXN_SCANS: usize = 16;

const RANGE: u8 = 1;
const PUT: u8 = 2;
const DELETE: u8 = 3;
const TXN: u8 = 4;
const SPLIT: u8 = 5;
const ABSORB_CHUNK: u8 = 6;
const MERGE_FREEZE: u8 = 7;
const MERGE_UNFREEZE: u8 = 8;
const MERGE_ABORT: u8 = 9;

fn put_bytes(b: &mut Vec<u8>, s: &[u8]) {
    b.extend_from_slice(&(s.len() as u32).to_le_bytes());
    b.extend_from_slice(s);
}

fn put_opt_bytes(b: &mut Vec<u8>, opt: Option<&[u8]>) {
    match opt {
        Some(bytes) => {
            b.push(1);
            put_bytes(b, bytes);
        }
        None => b.push(0),
    }
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        self.encode_into(&mut b);
        b
    }

    fn encode_into(&self, b: &mut Vec<u8>) {
        match self {
            Request::Range(r) => {
                b.push(RANGE);
                put_bytes(b, &r.key);
                put_bytes(b, &r.end);
                b.extend_from_slice(&r.limit.to_le_bytes());
                b.push(u8::from(r.count_only) | u8::from(r.keys_only) << 1);
            }
            Request::Put { key, value, prev_kv } => {
                b.push(PUT);
                put_bytes(b, key);
                put_bytes(b, value);
                b.push(u8::from(*prev_kv));
            }
            Request::Delete { key, end, prev_kv } => {
                b.push(DELETE);
                put_bytes(b, key);
                put_bytes(b, end);
                b.push(u8::from(*prev_kv));
            }
            Request::Txn { compares, success, failure } => {
                b.push(TXN);
                b.extend_from_slice(&(compares.len() as u32).to_le_bytes());
                for c in compares {
                    put_bytes(b, &c.key);
                    b.push(c.cmp as u8);
                    let (tag, n) = match &c.target {
                        Target::Value(v) => {
                            b.push(0);
                            put_bytes(b, v);
                            continue;
                        }
                        Target::Version(n) => (1, n),
                        Target::Create(n) => (2, n),
                        Target::Mod(n) => (3, n),
                    };
                    b.push(tag);
                    b.extend_from_slice(&n.to_le_bytes());
                }
                for branch in [success, failure] {
                    b.extend_from_slice(&(branch.len() as u32).to_le_bytes());
                    for r in branch {
                        r.encode_into(b);
                    }
                }
            }
            Request::Split { key, child, members } => {
                b.push(SPLIT);
                put_bytes(b, key);
                b.extend_from_slice(&child.to_le_bytes());
                b.extend_from_slice(&(members.len() as u32).to_le_bytes());
                for m in members {
                    b.extend_from_slice(&m.to_le_bytes());
                }
            }
            Request::MergeFreeze { target, source_start, source_end } => {
                b.push(MERGE_FREEZE);
                b.extend_from_slice(&target.to_le_bytes());
                put_bytes(b, source_start);
                put_opt_bytes(b, source_end.as_deref());
            }
            Request::MergeUnfreeze { target, attempt } => {
                b.push(MERGE_UNFREEZE);
                b.extend_from_slice(&target.to_le_bytes());
                b.extend_from_slice(&attempt.to_le_bytes());
            }
            Request::MergeAbort { source, attempt } => {
                b.push(MERGE_ABORT);
                b.extend_from_slice(&source.to_le_bytes());
                b.extend_from_slice(&attempt.to_le_bytes());
            }
            Request::AbsorbChunk { source, attempt, part, is_last, source_start, source_end, entries } => {
                b.push(ABSORB_CHUNK);
                b.extend_from_slice(&source.to_le_bytes());
                b.extend_from_slice(&attempt.to_le_bytes());
                b.extend_from_slice(&part.to_le_bytes());
                b.push(u8::from(*is_last));
                put_bytes(b, source_start);
                put_opt_bytes(b, source_end.as_deref());
                b.extend_from_slice(&(entries.len() as u32).to_le_bytes());
                for (k, v) in entries {
                    put_bytes(b, k);
                    put_bytes(b, v);
                }
            }
        }
    }

    /// `None` for anything that is not a well-formed request, including a transaction
    /// inside a transaction.
    pub fn decode(b: &[u8]) -> Option<Self> {
        let mut r = Reader { b, pos: 0 };
        let req = r.request(true)?;
        (r.pos == b.len()).then_some(req)
    }
}

struct Reader<'a> {
    b: &'a [u8],
    pos: usize,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        let s = self.b.get(self.pos..self.pos.checked_add(n)?)?;
        self.pos += n;
        Some(s)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn bytes(&mut self) -> Option<Vec<u8>> {
        let n = self.u32()? as usize;
        Some(self.take(n)?.to_vec())
    }

    fn flag(&mut self) -> Option<bool> {
        match self.u8()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    fn request(&mut self, txn_allowed: bool) -> Option<Request> {
        Some(match self.u8()? {
            RANGE => {
                let (key, end, limit, flags) = (self.bytes()?, self.bytes()?, self.u64()?, self.u8()?);
                if flags > 3 {
                    return None;
                }
                Request::Range(RangeReq {
                    key,
                    end,
                    limit,
                    count_only: flags & 1 != 0,
                    keys_only: flags & 2 != 0,
                })
            }
            PUT => Request::Put { key: self.bytes()?, value: self.bytes()?, prev_kv: self.flag()? },
            DELETE => Request::Delete { key: self.bytes()?, end: self.bytes()?, prev_kv: self.flag()? },
            TXN if txn_allowed => {
                let n = self.u32()? as usize;
                if n > MAX_TXN_OPS {
                    return None;
                }
                let mut compares = Vec::with_capacity(n);
                for _ in 0..n {
                    let key = self.bytes()?;
                    let cmp = match self.u8()? {
                        0 => Cmp::Equal,
                        1 => Cmp::NotEqual,
                        2 => Cmp::Less,
                        3 => Cmp::Greater,
                        _ => return None,
                    };
                    let target = match self.u8()? {
                        0 => Target::Value(self.bytes()?),
                        1 => Target::Version(self.u64()?),
                        2 => Target::Create(self.u64()?),
                        3 => Target::Mod(self.u64()?),
                        _ => return None,
                    };
                    compares.push(Compare { key, cmp, target });
                }
                let mut branch = || -> Option<Vec<Request>> {
                    let n = self.u32()? as usize;
                    (n <= MAX_TXN_OPS).then(|| (0..n).map(|_| self.request(false)).collect())?
                };
                let (success, failure) = (branch()?, branch()?);
                let scans = |ops: &[Request]| ops.iter().filter(|r| matches!(r, Request::Range(_))).count();
                if scans(&success).saturating_add(scans(&failure)) > MAX_TXN_SCANS {
                    return None;
                }
                Request::Txn { compares, success, failure }
            }
            SPLIT if txn_allowed => {
                let key = self.bytes()?;
                let child = self.u64()?;
                let n = self.u32()? as usize;
                if n > self.b.len().saturating_sub(self.pos) / 4 {
                    return None;
                }
                let mut members = Vec::with_capacity(n);
                for _ in 0..n {
                    members.push(self.u32()?);
                }
                Request::Split { key, child, members }
            }
            MERGE_FREEZE if txn_allowed => Request::MergeFreeze {
                target: self.u64()?,
                source_start: self.bytes()?,
                source_end: if self.flag()? { Some(self.bytes()?) } else { None },
            },
            MERGE_UNFREEZE if txn_allowed => {
                Request::MergeUnfreeze { target: self.u64()?, attempt: self.u64()? }
            }
            MERGE_ABORT if txn_allowed => Request::MergeAbort { source: self.u64()?, attempt: self.u64()? },
            ABSORB_CHUNK if txn_allowed => {
                let source = self.u64()?;
                let attempt = self.u64()?;
                let part = self.u32()?;
                let is_last = self.flag()?;
                let source_start = self.bytes()?;
                let source_end = if self.flag()? { Some(self.bytes()?) } else { None };
                let n = self.u32()? as usize;
                if n > self.b.len().saturating_sub(self.pos) / 8 {
                    return None;
                }
                let mut entries = Vec::with_capacity(n);
                for _ in 0..n {
                    entries.push((self.bytes()?, self.bytes()?));
                }
                Request::AbsorbChunk { source, attempt, part, is_last, source_start, source_end, entries }
            }
            _ => return None,
        })
    }
}

fn order<T: Ord>(a: T, b: T, cmp: Cmp) -> bool {
    match cmp {
        Cmp::Equal => a == b,
        Cmp::NotEqual => a != b,
        Cmp::Less => a < b,
        Cmp::Greater => a > b,
    }
}

/// etcd's rule: a missing key compares as version, create and mod revision 0, and every
/// value comparison on it fails.
fn holds(kv: &Kv, c: &Compare) -> bool {
    let e = kv.get(&c.key);
    match &c.target {
        Target::Value(v) => e.is_some_and(|e| order(&*e.value, &v[..], c.cmp)),
        Target::Version(n) => order(e.map_or(0, |e| e.version), *n, c.cmp),
        Target::Create(n) => order(e.map_or(0, |e| e.create), *n, c.cmp),
        Target::Mod(n) => order(e.map_or(0, |e| e.modified), *n, c.cmp),
    }
}

fn range(kv: &Kv, r: &RangeReq) -> Response {
    let mut kvs = kv.range(&r.key, &r.end);
    let count = kvs.len() as u64;
    let more = !r.count_only && r.limit > 0 && count > r.limit;
    if r.count_only {
        kvs.clear();
    } else {
        if more {
            kvs.truncate(r.limit as usize);
        }
        if r.keys_only {
            for (_, e) in &mut kvs {
                e.value = Arc::from(&[][..]);
            }
        }
    }
    Response::Range { kvs, more, count }
}

/// A range against the current state, without a write.
pub fn read(kv: &Kv, r: &RangeReq) -> Applied {
    Applied { revision: kv.revision(), response: range(kv, r) }
}

/// Applies `req`; a request that writes anything takes one new revision for all its writes.
pub fn apply(kv: &mut Kv, req: &Request) -> Applied {
    let mut rev = None;
    let response = run(kv, req, &mut rev);
    Applied { revision: kv.revision(), response }
}

fn run(kv: &mut Kv, req: &Request, rev: &mut Option<u64>) -> Response {
    let mut revision = |kv: &mut Kv| *rev.get_or_insert_with(|| kv.next_revision());
    match req {
        Request::Range(r) => range(kv, r),
        Request::Put { key, value, prev_kv } => {
            let at = revision(kv);
            let prev = kv.put(key, value, at);
            Response::Put { prev: prev.filter(|_| *prev_kv) }
        }
        Request::Delete { key, end, prev_kv } => {
            let doomed = if end.is_empty() {
                kv.delete(key).map(|e| (Arc::from(&key[..]), e)).into_iter().collect()
            } else {
                let doomed = kv.range(key, end);
                for (k, _) in &doomed {
                    kv.delete(k);
                }
                doomed
            };
            if !doomed.is_empty() {
                revision(kv);
            }
            let deleted = doomed.len() as u64;
            Response::Delete { deleted, prev: if *prev_kv { doomed } else { Vec::new() } }
        }
        Request::Txn { compares, success, failure } => {
            let succeeded = compares.iter().all(|c| holds(kv, c));
            let branch = if succeeded { success } else { failure };
            let responses = branch.iter().map(|r| run(kv, r, rev)).collect();
            Response::Txn { succeeded, responses }
        }
        Request::Split { .. } => Response::Split,
        Request::MergeFreeze { .. } => Response::MergeFreeze,
        Request::MergeUnfreeze { .. } => Response::MergeUnfreeze,
        Request::MergeAbort { .. } => Response::MergeAbort,
        Request::AbsorbChunk { entries, .. } => {
            for (k, v) in entries {
                let at = revision(kv);
                kv.put(k, v, at);
            }
            Response::Absorb
        }
    }
}

#[cfg(test)]
mod tests;
