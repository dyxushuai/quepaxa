//! Binary framing for forwarded KV requests/responses and KV snapshot maps.

use std::io;

use super::{Reader, bad, put_bytes, put_len, put_u64};
use crate::types::{
    CmpOp, CmpTarget, KvEntry, KvOpResult, KvRequest, KvResponse, KvResponseKind, RangeQuery, TxnCompare,
    TxnOp,
};

fn put_kv_entry(buf: &mut Vec<u8>, e: &KvEntry) -> io::Result<()> {
    put_bytes(buf, &e.value)?;
    put_u64(buf, e.create_revision);
    put_u64(buf, e.mod_revision);
    put_u64(buf, e.version);
    Ok(())
}

fn put_range_query(buf: &mut Vec<u8>, q: &RangeQuery) -> io::Result<()> {
    put_bytes(buf, &q.key)?;
    put_bytes(buf, &q.range_end)?;
    put_u64(buf, q.limit);
    buf.push(u8::from(q.count_only) | (u8::from(q.keys_only) << 1));
    Ok(())
}

fn put_txn_op(buf: &mut Vec<u8>, op: &TxnOp) -> io::Result<()> {
    match op {
        TxnOp::Range(q) => {
            buf.push(0);
            put_range_query(buf, q)
        }
        TxnOp::Put { key, value, prev_kv } => {
            buf.push(1);
            put_bytes(buf, key)?;
            put_bytes(buf, value)?;
            buf.push(u8::from(*prev_kv));
            Ok(())
        }
        TxnOp::Delete { key, range_end, prev_kv } => {
            buf.push(2);
            put_bytes(buf, key)?;
            put_bytes(buf, range_end)?;
            buf.push(u8::from(*prev_kv));
            Ok(())
        }
    }
}

pub(super) fn put_kv_request(buf: &mut Vec<u8>, req: &KvRequest) -> io::Result<()> {
    match req {
        KvRequest::Put { key, value, prev_kv } => {
            buf.push(0);
            put_bytes(buf, key)?;
            put_bytes(buf, value)?;
            buf.push(u8::from(*prev_kv));
            Ok(())
        }
        KvRequest::DeleteRange { key, range_end, prev_kv } => {
            buf.push(1);
            put_bytes(buf, key)?;
            put_bytes(buf, range_end)?;
            buf.push(u8::from(*prev_kv));
            Ok(())
        }
        KvRequest::Txn { compares, success, failure } => {
            buf.push(2);
            put_len(buf, compares.len())?;
            for c in compares {
                put_bytes(buf, &c.key)?;
                buf.push(match c.op {
                    CmpOp::Equal => 0,
                    CmpOp::NotEqual => 1,
                    CmpOp::Less => 2,
                    CmpOp::Greater => 3,
                });
                match &c.target {
                    CmpTarget::Value(v) => {
                        buf.push(0);
                        put_bytes(buf, v)?;
                    }
                    CmpTarget::Version(n) => {
                        buf.push(1);
                        put_u64(buf, *n);
                    }
                    CmpTarget::Create(n) => {
                        buf.push(2);
                        put_u64(buf, *n);
                    }
                    CmpTarget::Mod(n) => {
                        buf.push(3);
                        put_u64(buf, *n);
                    }
                }
            }
            for branch in [success, failure] {
                put_len(buf, branch.len())?;
                for op in branch {
                    put_txn_op(buf, op)?;
                }
            }
            Ok(())
        }
    }
}

pub(super) fn put_kvs(buf: &mut Vec<u8>, kvs: &[(Vec<u8>, KvEntry)]) -> io::Result<()> {
    put_len(buf, kvs.len())?;
    for (k, v) in kvs {
        put_bytes(buf, k)?;
        put_kv_entry(buf, v)?;
    }
    Ok(())
}

fn put_opt_kv(buf: &mut Vec<u8>, kv: &Option<(Vec<u8>, KvEntry)>) -> io::Result<()> {
    match kv {
        None => {
            buf.push(0);
            Ok(())
        }
        Some((k, v)) => {
            buf.push(1);
            put_bytes(buf, k)?;
            put_kv_entry(buf, v)
        }
    }
}

impl<'a> Reader<'a> {
    fn kv_entry(&mut self) -> io::Result<KvEntry> {
        Ok(KvEntry {
            value: self.bytes()?,
            create_revision: self.u64()?,
            mod_revision: self.u64()?,
            version: self.u64()?,
        })
    }

    fn range_query(&mut self) -> io::Result<RangeQuery> {
        let key = self.bytes()?;
        let range_end = self.bytes()?;
        let limit = self.u64()?;
        let flags = self.u8()?;
        Ok(RangeQuery { key, range_end, limit, count_only: flags & 1 != 0, keys_only: flags & 2 != 0 })
    }

    fn txn_op(&mut self) -> io::Result<TxnOp> {
        match self.u8()? {
            0 => Ok(TxnOp::Range(self.range_query()?)),
            1 => Ok(TxnOp::Put { key: self.bytes()?, value: self.bytes()?, prev_kv: self.flag()? }),
            2 => Ok(TxnOp::Delete { key: self.bytes()?, range_end: self.bytes()?, prev_kv: self.flag()? }),
            other => Err(bad(format!("invalid TxnOp tag {other}"))),
        }
    }

    pub(super) fn kv_request(&mut self) -> io::Result<KvRequest> {
        match self.u8()? {
            0 => Ok(KvRequest::Put { key: self.bytes()?, value: self.bytes()?, prev_kv: self.flag()? }),
            1 => Ok(KvRequest::DeleteRange {
                key: self.bytes()?,
                range_end: self.bytes()?,
                prev_kv: self.flag()?,
            }),
            2 => {
                let cmp_len = self.u32()? as usize;
                let mut compares = Vec::with_capacity(cmp_len.min(1024));
                for _ in 0..cmp_len {
                    let key = self.bytes()?;
                    let op = match self.u8()? {
                        0 => CmpOp::Equal,
                        1 => CmpOp::NotEqual,
                        2 => CmpOp::Less,
                        3 => CmpOp::Greater,
                        other => return Err(bad(format!("invalid CmpOp tag {other}"))),
                    };
                    let target = match self.u8()? {
                        0 => CmpTarget::Value(self.bytes()?),
                        1 => CmpTarget::Version(self.u64()?),
                        2 => CmpTarget::Create(self.u64()?),
                        3 => CmpTarget::Mod(self.u64()?),
                        other => return Err(bad(format!("invalid CmpTarget tag {other}"))),
                    };
                    compares.push(TxnCompare { key, op, target });
                }
                let ok_len = self.u32()? as usize;
                let mut success = Vec::with_capacity(ok_len.min(1024));
                for _ in 0..ok_len {
                    success.push(self.txn_op()?);
                }
                let fail_len = self.u32()? as usize;
                let mut failure = Vec::with_capacity(fail_len.min(1024));
                for _ in 0..fail_len {
                    failure.push(self.txn_op()?);
                }
                Ok(KvRequest::Txn { compares, success, failure })
            }
            other => Err(bad(format!("invalid KvRequest tag {other}"))),
        }
    }

    pub(super) fn kvs(&mut self) -> io::Result<Vec<(Vec<u8>, KvEntry)>> {
        let n = self.u32()? as usize;
        let mut out = Vec::with_capacity(n.min(4096));
        for _ in 0..n {
            out.push((self.bytes()?, self.kv_entry()?));
        }
        Ok(out)
    }

    fn opt_kv(&mut self) -> io::Result<Option<(Vec<u8>, KvEntry)>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some((self.bytes()?, self.kv_entry()?))),
            other => Err(bad(format!("invalid Option<KV> tag {other}"))),
        }
    }
}

pub fn encode_kv_request(req: &KvRequest) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(req.approx_bytes());
    put_kv_request(&mut buf, req)?;
    Ok(buf)
}

pub fn decode_kv_request(bytes: &[u8]) -> io::Result<KvRequest> {
    let mut r = Reader::new(bytes);
    let req = r.kv_request()?;
    r.finish()?;
    Ok(req)
}

pub fn encode_kv_response(resp: &KvResponse) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(64);
    put_u64(&mut buf, resp.revision);
    match &resp.kind {
        KvResponseKind::Put { prev } => {
            buf.push(0);
            put_opt_kv(&mut buf, prev)?;
        }
        KvResponseKind::Delete { deleted, prev } => {
            buf.push(1);
            put_u64(&mut buf, *deleted);
            put_kvs(&mut buf, prev)?;
        }
        KvResponseKind::Txn { succeeded, responses } => {
            buf.push(2);
            buf.push(u8::from(*succeeded));
            put_len(&mut buf, responses.len())?;
            for r in responses {
                match r {
                    KvOpResult::Range { kvs, more, count } => {
                        buf.push(0);
                        put_kvs(&mut buf, kvs)?;
                        buf.push(u8::from(*more));
                        put_u64(&mut buf, *count);
                    }
                    KvOpResult::Put { prev } => {
                        buf.push(1);
                        put_opt_kv(&mut buf, prev)?;
                    }
                    KvOpResult::Delete { deleted, prev } => {
                        buf.push(2);
                        put_u64(&mut buf, *deleted);
                        put_kvs(&mut buf, prev)?;
                    }
                }
            }
        }
    }
    Ok(buf)
}

pub fn decode_kv_response(bytes: &[u8]) -> io::Result<KvResponse> {
    let mut r = Reader::new(bytes);
    let revision = r.u64()?;
    let kind = match r.u8()? {
        0 => KvResponseKind::Put { prev: r.opt_kv()? },
        1 => KvResponseKind::Delete { deleted: r.u64()?, prev: r.kvs()? },
        2 => {
            let succeeded = r.flag()?;
            let n = r.u32()? as usize;
            let mut responses = Vec::with_capacity(n.min(1024));
            for _ in 0..n {
                let op = match r.u8()? {
                    0 => KvOpResult::Range { kvs: r.kvs()?, more: r.flag()?, count: r.u64()? },
                    1 => KvOpResult::Put { prev: r.opt_kv()? },
                    2 => KvOpResult::Delete { deleted: r.u64()?, prev: r.kvs()? },
                    other => return Err(bad(format!("invalid KvOpResult tag {other}"))),
                };
                responses.push(op);
            }
            KvResponseKind::Txn { succeeded, responses }
        }
        other => return Err(bad(format!("invalid KvResponseKind tag {other}"))),
    };
    r.finish()?;
    Ok(KvResponse { revision, kind })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_codec_round_trips_txn_and_delete() {
        let txn = KvRequest::Txn {
            compares: vec![TxnCompare {
                key: b"k".to_vec(),
                op: CmpOp::Equal,
                target: CmpTarget::Version(0),
            }],
            success: vec![TxnOp::Put { key: b"k".to_vec(), value: b"v".to_vec(), prev_kv: true }],
            failure: vec![TxnOp::Delete { key: b"a".to_vec(), range_end: b"z".to_vec(), prev_kv: false }],
        };
        let encoded = encode_kv_request(&txn).expect("encode txn");
        assert_eq!(decode_kv_request(&encoded).expect("decode txn"), txn);

        let resp = KvResponse {
            revision: 7,
            kind: KvResponseKind::Txn {
                succeeded: true,
                responses: vec![KvOpResult::Put {
                    prev: Some((
                        b"k".to_vec(),
                        KvEntry { value: b"old".to_vec(), create_revision: 1, mod_revision: 2, version: 1 },
                    )),
                }],
            },
        };
        let enc_resp = encode_kv_response(&resp).expect("encode resp");
        assert_eq!(decode_kv_response(&enc_resp).expect("decode resp"), resp);
    }
}
