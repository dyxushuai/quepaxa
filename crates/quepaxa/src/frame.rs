//! Two-segment zero-copy byte frame (`head` + `tail`) for wire packets and durable records.

use bytes::{Bytes, BytesMut};

/// A logical byte sequence split across at most two contiguous [`Bytes`] segments.
///
/// Small frames use `head` alone (`tail` is empty, cloned in O(1) by [`Frame::to_bytes`]).
/// Large payloads store framing metadata in `head` and share the payload `Bytes` in `tail`
/// with zero payload copies.
#[derive(Clone, Debug, Default)]
pub struct Frame {
    head: Bytes,
    tail: Bytes,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(core::mem::size_of::<Frame>() == 64);

impl Frame {
    /// An empty frame.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Wraps a single contiguous [`Bytes`] buffer as a one-segment frame.
    #[must_use]
    pub fn from_bytes(bytes: Bytes) -> Self {
        Self { head: bytes, tail: Bytes::new() }
    }

    /// Constructs a frame from `head` followed by `tail`.
    ///
    /// Promotes `tail` to `head` when `head` is empty so `tail` is non-empty only when
    /// `head` is also non-empty.
    #[must_use]
    pub fn from_parts(head: Bytes, tail: Bytes) -> Self {
        if head.is_empty() { Self { head: tail, tail: Bytes::new() } } else { Self { head, tail } }
    }

    /// Borrowed view of the first segment.
    #[must_use]
    pub fn head(&self) -> &[u8] {
        &self.head
    }

    /// Borrowed view of the second segment (empty for one-segment frames).
    #[must_use]
    pub fn tail(&self) -> &[u8] {
        &self.tail
    }

    /// Reference to the first segment's backing [`Bytes`].
    #[must_use]
    pub fn head_bytes(&self) -> &Bytes {
        &self.head
    }

    /// Reference to the second segment's backing [`Bytes`].
    #[must_use]
    pub fn tail_bytes(&self) -> &Bytes {
        &self.tail
    }

    /// Both segments as byte slices.
    #[must_use]
    pub fn as_slices(&self) -> (&[u8], &[u8]) {
        (&self.head, &self.tail)
    }

    /// Consumes the frame and returns its `(head, tail)` segments.
    #[must_use]
    pub fn into_parts(self) -> (Bytes, Bytes) {
        (self.head, self.tail)
    }

    /// Total logical byte length across `head` and `tail`.
    #[must_use]
    pub fn len(&self) -> usize {
        self.head.len() + self.tail.len()
    }

    /// Whether the frame contains zero bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.head.is_empty() && self.tail.is_empty()
    }

    /// Returns a contiguous [`Bytes`] containing the logical frame bytes.
    ///
    /// Clones `head` in O(1) when `tail` is empty; otherwise allocates and copies both
    /// segments once.
    #[must_use]
    pub fn to_bytes(&self) -> Bytes {
        if self.tail.is_empty() {
            return self.head.clone();
        }
        let mut buf = BytesMut::with_capacity(self.len());
        buf.extend_from_slice(&self.head);
        buf.extend_from_slice(&self.tail);
        buf.freeze()
    }

    /// Converts the frame into a contiguous [`Bytes`], zero-copy when `tail` is empty.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        if self.tail.is_empty() { self.head } else { self.to_bytes() }
    }

    /// Copies the logical byte sequence into `dst[..self.len()]` and returns `self.len()`.
    ///
    /// # Panics
    ///
    /// Panics if `dst.len() < self.len()`.
    pub fn copy_into(&self, dst: &mut [u8]) -> usize {
        let h = self.head.len();
        let total = h + self.tail.len();
        dst[..h].copy_from_slice(&self.head);
        dst[h..total].copy_from_slice(&self.tail);
        total
    }
}

impl From<Bytes> for Frame {
    fn from(bytes: Bytes) -> Self {
        Self::from_bytes(bytes)
    }
}

impl From<Frame> for Bytes {
    fn from(frame: Frame) -> Self {
        frame.into_bytes()
    }
}

impl PartialEq for Frame {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        let mut a_segs = [&self.head[..], &self.tail[..]];
        let mut b_segs = [&other.head[..], &other.tail[..]];
        let (mut ai, mut bi) = (0usize, 0usize);
        while ai < 2 && bi < 2 {
            let a = a_segs[ai];
            if a.is_empty() {
                ai += 1;
                continue;
            }
            let b = b_segs[bi];
            if b.is_empty() {
                bi += 1;
                continue;
            }
            let n = a.len().min(b.len());
            if a[..n] != b[..n] {
                return false;
            }
            a_segs[ai] = &a[n..];
            b_segs[bi] = &b[n..];
        }
        true
    }
}

impl Eq for Frame {}

#[cfg(feature = "model")]
impl core::hash::Hash for Frame {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        state.write_usize(self.len());
        let (head_chunks, rem) = self.head.as_chunks::<8>();
        for chunk in head_chunks {
            state.write_u64(u64::from_le_bytes(*chunk));
        }
        let mut tail_slice = &self.tail[..];
        if !rem.is_empty() {
            let need = 8 - rem.len();
            if tail_slice.len() >= need {
                let mut word = [0u8; 8];
                word[..rem.len()].copy_from_slice(rem);
                word[rem.len()..].copy_from_slice(&tail_slice[..need]);
                state.write_u64(u64::from_le_bytes(word));
                tail_slice = &tail_slice[need..];
            } else {
                for &b in rem {
                    state.write_u8(b);
                }
                for &b in tail_slice {
                    state.write_u8(b);
                }
                return;
            }
        }
        let (tail_chunks, tail_rem) = tail_slice.as_chunks::<8>();
        for chunk in tail_chunks {
            state.write_u64(u64::from_le_bytes(*chunk));
        }
        for &b in tail_rem {
            state.write_u8(b);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_parts_promotes_empty_head() {
        let tail = Bytes::from_static(b"payload");
        let f = Frame::from_parts(Bytes::new(), tail.clone());
        assert_eq!(f.head(), b"payload");
        assert!(f.tail().is_empty());
        assert_eq!(f.head_bytes().as_ptr(), tail.as_ptr());
        assert!(Frame::from_parts(Bytes::new(), Bytes::new()).is_empty());
    }

    #[test]
    fn to_bytes_and_into_bytes_are_zero_copy_for_single_segment() {
        let buf = Bytes::from_static(b"single");
        let f = Frame::from_bytes(buf.clone());
        assert_eq!(f.to_bytes().as_ptr(), buf.as_ptr());
        assert_eq!(f.into_bytes().as_ptr(), buf.as_ptr());
    }

    #[test]
    fn copy_into_and_to_bytes_concatenate_segments() {
        let f = Frame::from_parts(Bytes::from_static(b"head-"), Bytes::from_static(b"tail"));
        assert_eq!(f.len(), 9);
        assert_eq!(f.as_slices(), (b"head-".as_slice(), b"tail".as_slice()));
        assert_eq!(f.to_bytes().as_ref(), b"head-tail");
        let mut dst = [0u8; 12];
        assert_eq!(f.copy_into(&mut dst), 9);
        assert_eq!(&dst[..9], b"head-tail");
    }

    #[test]
    fn equality_ignores_split_boundary() {
        let data = b"0123456789abcdef0123456789";
        let full = Frame::from_bytes(Bytes::from_static(data));
        for split in 0..=data.len() {
            let f = Frame::from_parts(
                Bytes::copy_from_slice(&data[..split]),
                Bytes::copy_from_slice(&data[split..]),
            );
            assert_eq!(f, full, "split={split}");
            assert_eq!(full, f, "split={split}");
        }
        let diff =
            Frame::from_parts(Bytes::from_static(b"0123456789"), Bytes::from_static(b"Xbcdef0123456789"));
        assert_ne!(diff, full);
    }

    #[test]
    fn into_parts_is_empty_and_from_conversions_work() {
        assert!(Frame::new().is_empty());
        assert!(!Frame::from_parts(Bytes::new(), Bytes::from_static(b"a")).is_empty());
        assert!(!Frame::from_parts(Bytes::from_static(b"a"), Bytes::new()).is_empty());

        let (h, t) = (Bytes::from_static(b"ab"), Bytes::from_static(b"cd"));
        assert_eq!(Frame::from_parts(h.clone(), t.clone()).into_parts(), (h.clone(), t));
        assert_eq!(Frame::from(h.clone()), Frame::from_bytes(h));
        assert_eq!(
            Bytes::from(Frame::from_parts(Bytes::from_static(b"ab"), Bytes::from_static(b"cd"))).as_ref(),
            b"abcd"
        );
    }

    #[test]
    fn equality_handles_matching_and_mismatched_tails() {
        assert_eq!(
            Frame::from_parts(Bytes::from_static(b"ab"), Bytes::from_static(b"cd")),
            Frame::from_parts(Bytes::from_static(b"abc"), Bytes::from_static(b"d"))
        );
        assert_eq!(
            Frame::from_bytes(Bytes::from_static(b"ab")),
            Frame::from_parts(Bytes::from_static(b"a"), Bytes::from_static(b"b"))
        );
        assert_ne!(
            Frame::from_parts(Bytes::from_static(b"ab"), Bytes::from_static(b"cd")),
            Frame::from_parts(Bytes::from_static(b"ab"), Bytes::from_static(b"ce"))
        );
        assert_eq!(
            Frame::from_parts(Bytes::from_static(b"ab"), Bytes::from_static(b"cd")),
            Frame::from_parts(Bytes::from_static(b"ab"), Bytes::from_static(b"cd"))
        );
    }

    #[cfg(feature = "model")]
    #[test]
    fn hash_is_invariant_to_split_boundary() {
        use core::hash::{Hash, Hasher};
        struct TestHasher(u64);
        impl Hasher for TestHasher {
            fn finish(&self) -> u64 {
                self.0
            }
            fn write(&mut self, bytes: &[u8]) {
                bytes.iter().for_each(|&b| self.write_u8(b));
            }
            fn write_u8(&mut self, i: u8) {
                self.0 = self.0.wrapping_mul(0x100_0000_01b3) ^ u64::from(i);
            }
            fn write_u64(&mut self, i: u64) {
                self.0 = self.0.wrapping_mul(0x100_0000_01b3) ^ i;
            }
            fn write_usize(&mut self, i: usize) {
                self.0 = self.0.wrapping_mul(0x100_0000_01b3) ^ (i as u64);
            }
        }
        let fast = |f: &Frame| {
            let mut h = crate::inspect::FastHasher::default();
            f.hash(&mut h);
            h.finish()
        };
        let test_h = |f: &Frame| {
            let mut h = TestHasher(0);
            f.hash(&mut h);
            h.finish()
        };
        let f1 = Frame::from_parts(Bytes::from_static(b"abcdefgh"), Bytes::from_static(b"ij"));
        let f2 = Frame::from_parts(Bytes::from_static(b"ab"), Bytes::from_static(b"cdefghij"));
        assert_eq!(test_h(&f1), test_h(&f2));
        assert_ne!(test_h(&f1), test_h(&Frame::from_bytes(Bytes::from_static(b"abcdefghik"))));
        assert_ne!(test_h(&f1), test_h(&Frame::from_bytes(Bytes::from_static(b"abcdefghi"))));

        for len in 0..=32 {
            let data: alloc::vec::Vec<u8> = (0..len as u8).map(|i| i.wrapping_mul(17)).collect();
            let full = Frame::from_bytes(Bytes::from(data.clone()));
            let expected = fast(&full);
            for split in 0..=len {
                let split_frame = Frame::from_parts(
                    Bytes::copy_from_slice(&data[..split]),
                    Bytes::copy_from_slice(&data[split..]),
                );
                assert_eq!(split_frame, full);
                assert_eq!(fast(&split_frame), expected, "len={len} split={split}");
            }
        }
    }
}
