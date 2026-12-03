//! Low-level binary writer helpers and zero-copy [`Reader`] for wire/durable decoding.

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use super::{DecodeError, ELIDED, NIL, PRESENT, WireProposal};
use crate::batch::DataId;
use crate::proposal::{Proposal, ValueKey};
use crate::types::NodeId;

pub(crate) fn put_head(out: &mut Vec<u8>, priority: u64, key: ValueKey) {
    out.put_u64_le(priority);
    out.put_u32_le(key.origin.0);
    out.put_u64_le(key.incarnation);
    out.put_u64_le(key.seq);
}

/// Encoded size of a [`DataId`].
pub(super) const DATA_ID_LEN: usize = 20;

pub(crate) fn put_data_id(out: &mut Vec<u8>, id: DataId) {
    out.put_u32_le(id.origin.0);
    out.put_u64_le(id.incarnation);
    out.put_u64_le(id.seq);
}

pub(crate) fn put_value(out: &mut Vec<u8>, value: &Bytes) {
    // Lengths beyond u32 are rejected earlier by `max_batch_bytes`.
    out.put_u32_le(value.len() as u32);
    out.put_slice(value);
}

pub(crate) fn put_proposal(out: &mut Vec<u8>, p: &Proposal) {
    put_head(out, p.priority, p.key);
    put_value(out, &p.value);
}

pub(crate) fn put_opt_proposal(out: &mut Vec<u8>, p: Option<&Proposal>) {
    match p {
        None => out.put_u8(NIL),
        Some(p) => {
            out.put_u8(PRESENT);
            put_proposal(out, p);
        }
    }
}

pub(super) fn put_wire_proposal(out: &mut Vec<u8>, p: Option<&WireProposal>) {
    match p {
        None => out.put_u8(NIL),
        Some(p) => {
            out.put_u8(if p.value.is_some() { PRESENT } else { ELIDED });
            put_head(out, p.priority, p.key);
            if let Some(v) = &p.value {
                put_value(out, v);
            }
        }
    }
}

pub(crate) struct Reader<'a> {
    buf: &'a Bytes,
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a Bytes) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn pos(&self) -> usize {
        self.pos
    }

    pub fn finish(&self) -> Result<(), DecodeError> {
        if self.pos == self.buf.len() { Ok(()) } else { Err(DecodeError::Trailing) }
    }

    pub fn proposal(&mut self) -> Result<Proposal, DecodeError> {
        let (priority, key) = self.head()?;
        Ok(Proposal { priority, key, value: self.value()? })
    }

    pub fn peek_u8(&self) -> Result<u8, DecodeError> {
        self.buf.get(self.pos).copied().ok_or(DecodeError::Truncated)
    }

    pub fn opt_proposal(&mut self) -> Result<Option<Proposal>, DecodeError> {
        match self.u8()? {
            NIL => Ok(None),
            PRESENT => Ok(Some(self.proposal()?)),
            _ => Err(DecodeError::BadTag),
        }
    }

    pub fn take(&mut self, n: usize) -> Result<&[u8], DecodeError> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.buf.len()).ok_or(DecodeError::Truncated)?;
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    pub fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    pub fn u32(&mut self) -> Result<u32, DecodeError> {
        let (b, _) = self.take(4)?.as_chunks::<4>();
        Ok(u32::from_le_bytes(b[0]))
    }

    pub fn u64(&mut self) -> Result<u64, DecodeError> {
        let (b, _) = self.take(8)?.as_chunks::<8>();
        Ok(u64::from_le_bytes(b[0]))
    }

    pub fn head(&mut self) -> Result<(u64, ValueKey), DecodeError> {
        let priority = self.u64()?;
        let key = ValueKey { origin: NodeId(self.u32()?), incarnation: self.u64()?, seq: self.u64()? };
        Ok((priority, key))
    }

    pub fn data_id(&mut self) -> Result<DataId, DecodeError> {
        Ok(DataId { origin: NodeId(self.u32()?), incarnation: self.u64()?, seq: self.u64()? })
    }

    /// Zero-copy: the value shares the input buffer.
    pub fn value(&mut self) -> Result<Bytes, DecodeError> {
        let len = self.u32()? as usize;
        let start = self.pos;
        self.take(len)?;
        Ok(self.buf.slice(start..start + len))
    }

    pub(super) fn wire_proposal(&mut self) -> Result<Option<WireProposal>, DecodeError> {
        let tag = self.u8()?;
        if tag == NIL {
            return Ok(None);
        }
        if tag != PRESENT && tag != ELIDED {
            return Err(DecodeError::BadTag);
        }
        let (priority, key) = self.head()?;
        let value = if tag == PRESENT { Some(self.value()?) } else { None };
        Ok(Some(WireProposal { priority, key, value }))
    }
}
