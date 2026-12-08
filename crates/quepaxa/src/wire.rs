//! Shared low-level Wire v5 framing primitives (`MAGIC`, `WIRE_VERSION`, [`DecodeError`], and [`Reader`]).
//!
//! Kept as a zero-internal-dependency leaf module so lower layers (`api`, `batch`, `dedup`,
//! `schedule`, `core_state`) share zero-copy decoding primitives without depending on `codec`.
//! Strictly timing-free (FR1–FR4 isolation).

use bytes::Bytes;

pub(crate) const MAGIC: [u8; 2] = *b"QP";
pub(crate) const WIRE_VERSION: u8 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecodeError {
    TooLarge,
    Truncated,
    BadMagic,
    BadVersion,
    WrongCluster,
    UnknownKind,
    BadTag,
    Trailing,
    BadChecksum,
}

pub(crate) struct Reader<'a> {
    buf: &'a Bytes,
    pos: usize,
    end: usize,
}

impl<'a> Reader<'a> {
    #[inline]
    pub fn new(buf: &'a Bytes) -> Self {
        Self { buf, pos: 0, end: buf.len() }
    }

    pub fn pos(&self) -> usize {
        self.pos
    }

    pub fn remaining(&self) -> usize {
        self.end - self.pos
    }

    #[inline]
    pub fn finish(&self) -> Result<(), DecodeError> {
        if self.pos == self.end { Ok(()) } else { Err(DecodeError::Trailing) }
    }

    #[inline]
    pub fn sub_reader(&mut self, len: usize) -> Result<Self, DecodeError> {
        let end = self.pos.checked_add(len).filter(|&e| e <= self.end).ok_or(DecodeError::Truncated)?;
        let pos = self.pos;
        self.pos = end;
        Ok(Self { buf: self.buf, pos, end })
    }

    pub fn checked_u32_count(&mut self, item_min_bytes: usize) -> Result<usize, DecodeError> {
        let n = self.u32()? as usize;
        self.checked_count(n, item_min_bytes)
    }

    pub fn checked_count(&self, n: usize, item_min_bytes: usize) -> Result<usize, DecodeError> {
        let need = n.checked_mul(item_min_bytes).ok_or(DecodeError::Truncated)?;
        if need > self.remaining() {
            return Err(DecodeError::Truncated);
        }
        Ok(n)
    }

    pub fn peek_u8(&self) -> Result<u8, DecodeError> {
        if self.pos < self.end { Ok(self.buf[self.pos]) } else { Err(DecodeError::Truncated) }
    }

    #[inline]
    pub fn take(&mut self, n: usize) -> Result<&[u8], DecodeError> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.end).ok_or(DecodeError::Truncated)?;
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    #[inline]
    pub fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    #[inline]
    pub fn u16(&mut self) -> Result<u16, DecodeError> {
        Ok(u16::from_le_bytes(self.take(2)?.as_chunks::<2>().0[0]))
    }

    #[inline]
    pub fn u32(&mut self) -> Result<u32, DecodeError> {
        Ok(u32::from_le_bytes(self.take(4)?.as_chunks::<4>().0[0]))
    }

    #[inline]
    pub fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_le_bytes(self.take(8)?.as_chunks::<8>().0[0]))
    }

    /// Zero-copy: the value shares the input buffer.
    pub fn value(&mut self) -> Result<Bytes, DecodeError> {
        self.value_bounded(u32::MAX)
    }

    pub fn value_bounded(&mut self, max_value_bytes: u32) -> Result<Bytes, DecodeError> {
        let len = self.u32()? as usize;
        let start = self.pos;
        self.take(len)?;
        if len > max_value_bytes as usize {
            return Err(DecodeError::TooLarge);
        }
        Ok(self.buf.slice(start..start + len))
    }
}
