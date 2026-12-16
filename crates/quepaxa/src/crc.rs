//! CRC-32C (Castagnoli) for durable records: hardware-accelerated on x86_64 (3-way
//! parallel SSE4.2) and aarch64 (CRC), GF(2) zero-read combine/uncombine, with
//! slicing-by-8 software fallback and no external dependency.

const POLY: u32 = 0x82F6_3B78;

/// Multiplies a 32x32 GF(2) matrix by a 32-bit CRC state (branchless).
#[inline]
const fn gf2_matrix_times(mat: &[u32; 32], vec: u32) -> u32 {
    let mut sum = 0u32;
    let mut i = 0;
    while i < 32 {
        let mask = 0u32.wrapping_sub((vec >> i) & 1);
        sum ^= mat[i] & mask;
        i += 1;
    }
    sum
}

const fn gf2_matrix_square(mat: &[u32; 32]) -> [u32; 32] {
    let mut out = [0u32; 32];
    let mut i = 0;
    while i < 32 {
        out[i] = gf2_matrix_times(mat, mat[i]);
        i += 1;
    }
    out
}

/// `ZERO_BYTE_POW2[k]` advances a CRC-32C state through `2^k` zero bytes (`k = 0..32`).
const ZERO_BYTE_POW2: [[u32; 32]; 32] = {
    let mut bit = [0u32; 32];
    bit[0] = POLY;
    let mut i = 1;
    while i < 32 {
        bit[i] = 1u32 << (i - 1);
        i += 1;
    }
    // 1 bit -> 2 -> 4 -> 8 bits (1 byte).
    let mut byte_mat = gf2_matrix_square(&gf2_matrix_square(&gf2_matrix_square(&bit)));
    let mut table = [[0u32; 32]; 32];
    let mut k = 0;
    while k < 32 {
        table[k] = byte_mat;
        if k + 1 < 32 {
            byte_mat = gf2_matrix_square(&byte_mat);
        }
        k += 1;
    }
    table
};

/// Advances a CRC-32C state `c` through `len` zero bytes in O(log len) matrix multiplies.
#[inline]
fn shift_zeros(mut c: u32, mut len: usize) -> u32 {
    let mut k = 0usize;
    while len != 0 && k < 32 {
        if len & 1 != 0 {
            c = gf2_matrix_times(&ZERO_BYTE_POW2[k], c);
        }
        len >>= 1;
        k += 1;
    }
    if len != 0 {
        let mut mat = gf2_matrix_square(&ZERO_BYTE_POW2[31]);
        while len != 0 {
            if len & 1 != 0 {
                c = gf2_matrix_times(&mat, c);
            }
            len >>= 1;
            if len != 0 {
                mat = gf2_matrix_square(&mat);
            }
        }
    }
    c
}

/// Combines `crc32c(a)` and `crc32c(b)` into `crc32c(a || b)` without reading `b`.
#[inline]
pub(crate) fn crc32c_combine(crc1: u32, crc2: u32, len2: usize) -> u32 {
    shift_zeros(crc1, len2) ^ crc2
}

/// Extracts `crc32c(b)` given `crc32c(a)` and `crc32c(a || b)` without reading `b`.
#[inline]
pub(crate) fn crc32c_uncombine_prefix(prefix_crc: u32, full_crc: u32, suffix_len: usize) -> u32 {
    crc32c_combine(prefix_crc, full_crc, suffix_len)
}

#[cfg(any(
    test,
    miri,
    not(any(
        all(target_arch = "x86_64", target_feature = "sse4.2"),
        all(target_arch = "aarch64", target_feature = "crc")
    ))
))]
mod sw {
    use super::POLY;

    /// `TABLES[0]` is the byte-at-a-time table; `TABLES[k]` advances a byte through `k` more
    /// zero bytes, so eight input bytes are folded per step ("slicing-by-8").
    pub(super) const TABLES: [[u32; 256]; 8] = {
        let mut t = [[0u32; 256]; 8];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 { (c >> 1) ^ POLY } else { c >> 1 };
                k += 1;
            }
            t[0][i] = c;
            i += 1;
        }
        let mut k = 1;
        while k < 8 {
            let mut i = 0;
            while i < 256 {
                let prev = t[k - 1][i];
                t[k][i] = (prev >> 8) ^ t[0][(prev & 0xFF) as usize];
                i += 1;
            }
            k += 1;
        }
        t
    };

    fn crc32c_sw_fold(mut c: u32, data: &[u8]) -> u32 {
        let (chunks, tail) = data.as_chunks::<8>();
        for b in chunks {
            let lo = c ^ u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
            c = TABLES[7][(lo & 0xFF) as usize]
                ^ TABLES[6][((lo >> 8) & 0xFF) as usize]
                ^ TABLES[5][((lo >> 16) & 0xFF) as usize]
                ^ TABLES[4][(lo >> 24) as usize]
                ^ TABLES[3][b[4] as usize]
                ^ TABLES[2][b[5] as usize]
                ^ TABLES[1][b[6] as usize]
                ^ TABLES[0][b[7] as usize];
        }
        tail.iter().fold(c, |c, &b| TABLES[0][((c ^ u32::from(b)) & 0xFF) as usize] ^ (c >> 8))
    }

    pub(super) fn crc32c_sw_append2(crc: u32, a: &[u8], b: &[u8]) -> u32 {
        let c = crc32c_sw_fold(!crc, a);
        !(if b.is_empty() { c } else { crc32c_sw_fold(c, b) })
    }

    #[cfg(test)]
    pub(super) fn crc32c_sw(data: &[u8]) -> u32 {
        crc32c_sw_append2(0, data, &[])
    }
}

#[cfg(all(not(miri), target_arch = "x86_64", not(target_feature = "sse4.2")))]
#[inline]
fn has_sse42() -> bool {
    use core::sync::atomic::{AtomicU8, Ordering};
    static HW_CRC: AtomicU8 = AtomicU8::new(0);
    match HW_CRC.load(Ordering::Relaxed) {
        2 => return true,
        1 => return false,
        _ => {}
    }
    // SAFETY: CPUID leaf 0 and leaf 1 are always safe to query on x86_64 (`unsafe fn` on MSRV 1.89).
    #[allow(unused_unsafe, reason = "__cpuid is unsafe on MSRV 1.89 and safe on newer toolchains")]
    let ok = unsafe {
        let leaf0 = core::arch::x86_64::__cpuid(0);
        leaf0.eax >= 1 && (core::arch::x86_64::__cpuid(1).ecx & (1 << 20)) != 0
    };
    HW_CRC.store(if ok { 2 } else { 1 }, Ordering::Relaxed);
    ok
}

/// 3-way parallel SSE4.2 loop for large buffers (`>= 3 * 256` bytes), kept out-of-line so
/// small wire packets stay compact with zero extra callee-saved register spills.
///
/// # Safety
/// Caller must ensure SSE4.2 instructions are supported on the current CPU.
#[cfg(all(not(miri), target_arch = "x86_64"))]
#[target_feature(enable = "sse4.2")]
#[inline(never)]
unsafe fn fold_sse42_large(mut c: u64, data: &[u8]) -> (u64, &[u8]) {
    use core::arch::x86_64::_mm_crc32_u64;
    const LONG: usize = 1024;
    const SHORT: usize = 256;

    let (long_blocks, rest) = data.as_chunks::<{ 3 * LONG }>();
    for block in long_blocks {
        let (mut c0, mut c1, mut c2) = (c, 0u64, 0u64);
        let (s0, _) = block[..LONG].as_chunks::<8>();
        let (s1, _) = block[LONG..2 * LONG].as_chunks::<8>();
        let (s2, _) = block[2 * LONG..].as_chunks::<8>();
        for i in 0..(LONG / 8) {
            c0 = _mm_crc32_u64(c0, u64::from_le_bytes(s0[i]));
            c1 = _mm_crc32_u64(c1, u64::from_le_bytes(s1[i]));
            c2 = _mm_crc32_u64(c2, u64::from_le_bytes(s2[i]));
        }
        c = u64::from(
            gf2_matrix_times(&ZERO_BYTE_POW2[11], c0 as u32)
                ^ gf2_matrix_times(&ZERO_BYTE_POW2[10], c1 as u32)
                ^ (c2 as u32),
        );
    }

    let (short_blocks, rest) = rest.as_chunks::<{ 3 * SHORT }>();
    for block in short_blocks {
        let (mut c0, mut c1, mut c2) = (c, 0u64, 0u64);
        let (s0, _) = block[..SHORT].as_chunks::<8>();
        let (s1, _) = block[SHORT..2 * SHORT].as_chunks::<8>();
        let (s2, _) = block[2 * SHORT..].as_chunks::<8>();
        for i in 0..(SHORT / 8) {
            c0 = _mm_crc32_u64(c0, u64::from_le_bytes(s0[i]));
            c1 = _mm_crc32_u64(c1, u64::from_le_bytes(s1[i]));
            c2 = _mm_crc32_u64(c2, u64::from_le_bytes(s2[i]));
        }
        c = u64::from(
            gf2_matrix_times(&ZERO_BYTE_POW2[9], c0 as u32)
                ^ gf2_matrix_times(&ZERO_BYTE_POW2[8], c1 as u32)
                ^ (c2 as u32),
        );
    }

    (c, rest)
}

/// # Safety
/// Caller must ensure SSE4.2 instructions are supported on the current CPU.
#[cfg(all(not(miri), target_arch = "x86_64"))]
#[target_feature(enable = "sse4.2")]
#[inline]
unsafe fn fold_sse42(mut c: u64, mut rest: &[u8]) -> u64 {
    use core::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    if rest.len() >= 3 * 256 {
        // SAFETY: caller ensures SSE4.2 support.
        (c, rest) = unsafe { fold_sse42_large(c, rest) };
    }
    let (chunks, tail) = rest.as_chunks::<8>();
    for chunk in chunks {
        c = _mm_crc32_u64(c, u64::from_le_bytes(*chunk));
    }
    let mut c32 = c as u32;
    for &byte in tail {
        c32 = _mm_crc32_u8(c32, byte);
    }
    u64::from(c32)
}

/// # Safety
/// Caller must ensure SSE4.2 instructions are supported on the current CPU.
#[cfg(all(not(miri), target_arch = "x86_64"))]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42_append2(crc: u32, a: &[u8], b: &[u8]) -> u32 {
    // SAFETY: caller ensures SSE4.2 support.
    let mut c = unsafe { fold_sse42(u64::from(!crc), a) };
    if !b.is_empty() {
        // SAFETY: caller ensures SSE4.2 support.
        c = unsafe { fold_sse42(c, b) };
    }
    !(c as u32)
}

/// # Safety
/// Caller must ensure ARMv8 CRC instructions are supported on the current CPU.
#[cfg(all(not(miri), target_arch = "aarch64", target_feature = "crc"))]
#[target_feature(enable = "crc")]
#[inline]
unsafe fn fold_aarch64(mut c: u32, data: &[u8]) -> u32 {
    use core::arch::aarch64::{__crc32cb, __crc32cd};
    let (chunks, tail) = data.as_chunks::<8>();
    for chunk in chunks {
        // SAFETY: caller ensures ARMv8 CRC instructions are enabled; `#[allow(unused_unsafe)]` spans MSRV/stable.
        #[allow(
            unused_unsafe,
            reason = "ARMv8 CRC intrinsics are unsafe on MSRV 1.89 and safe on newer toolchains"
        )]
        {
            c = unsafe { __crc32cd(c, u64::from_le_bytes(*chunk)) };
        }
    }
    for &byte in tail {
        // SAFETY: caller ensures ARMv8 CRC instructions are enabled; `#[allow(unused_unsafe)]` spans MSRV/stable.
        #[allow(
            unused_unsafe,
            reason = "ARMv8 CRC intrinsics are unsafe on MSRV 1.89 and safe on newer toolchains"
        )]
        {
            c = unsafe { __crc32cb(c, byte) };
        }
    }
    c
}

/// # Safety
/// Caller must ensure ARMv8 CRC instructions are supported on the current CPU.
#[cfg(all(not(miri), target_arch = "aarch64", target_feature = "crc"))]
#[target_feature(enable = "crc")]
unsafe fn crc32c_aarch64_append2(crc: u32, a: &[u8], b: &[u8]) -> u32 {
    // SAFETY: caller ensures ARMv8 CRC instructions are enabled.
    let mut c = unsafe { fold_aarch64(!crc, a) };
    if !b.is_empty() {
        // SAFETY: caller ensures ARMv8 CRC instructions are enabled.
        c = unsafe { fold_aarch64(c, b) };
    }
    !c
}

#[inline]
pub(crate) fn crc32c_append2(crc: u32, a: &[u8], b: &[u8]) -> u32 {
    #[cfg(all(not(miri), target_arch = "x86_64", target_feature = "sse4.2"))]
    {
        // SAFETY: target_feature sse4.2 is statically enabled.
        unsafe { crc32c_sse42_append2(crc, a, b) }
    }
    #[cfg(all(not(miri), target_arch = "x86_64", not(target_feature = "sse4.2")))]
    {
        if has_sse42() {
            // SAFETY: has_sse42 confirmed CPUID leaf 1 ECX bit 20 (SSE4.2).
            unsafe { crc32c_sse42_append2(crc, a, b) }
        } else {
            sw::crc32c_sw_append2(crc, a, b)
        }
    }
    #[cfg(all(not(miri), target_arch = "aarch64", target_feature = "crc"))]
    {
        // SAFETY: target_feature crc is statically enabled.
        unsafe { crc32c_aarch64_append2(crc, a, b) }
    }
    #[cfg(any(miri, not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_feature = "crc")))))]
    {
        sw::crc32c_sw_append2(crc, a, b)
    }
}

#[inline]
pub(crate) fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
    crc32c_append2(crc, data, &[])
}

#[inline]
pub(crate) fn crc32c(data: &[u8]) -> u32 {
    crc32c_append2(0, data, &[])
}

#[cfg(test)]
mod tests {
    use super::{crc32c, sw};

    // Check values from RFC 3720 appendix B.4 and the CRC catalogue.
    #[test]
    fn matches_standard_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn matches_rfc3720_zero_vector() {
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
    }

    #[test]
    fn matches_rfc3720_additional_vectors() {
        assert_eq!(crc32c(&[0xFFu8; 32]), 0x62A8_AB43);
        let inc: [u8; 32] = core::array::from_fn(|i| i as u8);
        assert_eq!(crc32c(&inc), 0x46DD_794E);
        let dec: [u8; 32] = core::array::from_fn(|i| (31 - i) as u8);
        assert_eq!(crc32c(&dec), 0x113F_DB5C);
    }

    #[test]
    fn matches_software_and_bytewise_across_chunk_boundaries() {
        let data: [u8; 48] = core::array::from_fn(|i| (i as u8).wrapping_mul(37).wrapping_add(11));
        for len in 0..=33 {
            for offset in 0..=7 {
                let slice = &data[offset..offset + len];
                let expected = bytewise(slice);
                assert_eq!(sw::crc32c_sw(slice), expected, "sw len={len} offset={offset}");
                assert_eq!(crc32c(slice), expected, "hw/sw len={len} offset={offset}");
            }
        }
    }

    fn bytewise(data: &[u8]) -> u32 {
        !data.iter().fold(!0u32, |c, &b| sw::TABLES[0][((c ^ u32::from(b)) & 0xFF) as usize] ^ (c >> 8))
    }

    #[test]
    fn append_matches_contiguous_across_splits() {
        let data: [u8; 48] = core::array::from_fn(|i| (i as u8).wrapping_mul(53).wrapping_add(7));
        let full = super::crc32c(&data);
        for split in 0..=data.len() {
            let prefix = super::crc32c(&data[..split]);
            let combined = super::crc32c_append(prefix, &data[split..]);
            assert_eq!(combined, full, "split={split}");
            assert_eq!(sw::crc32c_sw_append2(sw::crc32c_sw(&data[..split]), &data[split..], &[]), full);
            if split <= 24 {
                assert_eq!(super::crc32c_append2(prefix, &data[split..24], &data[24..]), full);
            }
        }
        assert_eq!(super::crc32c_append2(0, &data[..19], &data[19..]), full);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(128))]
        #[test]
        fn slicing_matches_bytewise(data in proptest::collection::vec(proptest::num::u8::ANY, 0..100)) {
            proptest::prop_assert_eq!(sw::crc32c_sw(&data), bytewise(&data));
        }

        #[test]
        fn hw_matches_software_for_unaligned_and_multi_kib(
            data in proptest::collection::vec(proptest::num::u8::ANY, 0..8192),
            offset in 0usize..16,
            split in 0usize..8192,
        ) {
            let full = crc32c(&data);
            proptest::prop_assert_eq!(full, sw::crc32c_sw(&data));
            let slice = data.get(offset..).unwrap_or(&[]);
            proptest::prop_assert_eq!(crc32c(slice), sw::crc32c_sw(slice));
            let s = split.min(data.len());
            let c1 = crc32c(&data[..s]);
            let c2 = crc32c(&data[s..]);
            proptest::prop_assert_eq!(super::crc32c_combine(c1, c2, data.len() - s), full);
            proptest::prop_assert_eq!(super::crc32c_uncombine_prefix(c1, full, data.len() - s), c2);
        }
    }

    #[test]
    fn hw_three_way_matches_software_at_64k_boundaries() {
        let mut buf = alloc::vec![0u8; 65_600];
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (i.wrapping_mul(131).wrapping_add(17)) as u8;
        }
        for len in [767, 768, 769, 3071, 3072, 3073, 4096, 65_536, 65_537, 65_600] {
            let s = &buf[..len];
            let hw = crc32c(s);
            assert_eq!(hw, sw::crc32c_sw(s), "len={len}");
            let p = crc32c(&s[..80]);
            let t = crc32c(&s[80..]);
            assert_eq!(super::crc32c_combine(p, t, len - 80), hw, "combine len={len}");
            assert_eq!(super::crc32c_uncombine_prefix(p, hw, len - 80), t, "uncombine len={len}");
        }
    }
}
