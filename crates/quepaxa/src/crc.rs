//! CRC-32C (Castagnoli) for durable records: hardware-accelerated on x86_64 (SSE4.2)
//! and aarch64 (CRC), with slicing-by-8 software fallback and no external dependency.

#[cfg(any(
    test,
    miri,
    not(any(
        all(target_arch = "x86_64", target_feature = "sse4.2"),
        all(target_arch = "aarch64", target_feature = "crc")
    ))
))]
mod sw {
    const POLY: u32 = 0x82F6_3B78;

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

    pub(super) fn crc32c_sw_append(crc: u32, data: &[u8]) -> u32 {
        !crc32c_sw_fold(!crc, data)
    }

    pub(super) fn crc32c_sw_append2(crc: u32, a: &[u8], b: &[u8]) -> u32 {
        let c = crc32c_sw_fold(!crc, a);
        !(if b.is_empty() { c } else { crc32c_sw_fold(c, b) })
    }

    #[cfg(test)]
    pub(super) fn crc32c_sw(data: &[u8]) -> u32 {
        crc32c_sw_append(0, data)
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

/// # Safety
/// Caller must ensure SSE4.2 instructions are supported on the current CPU.
#[cfg(all(not(miri), target_arch = "x86_64"))]
#[target_feature(enable = "sse4.2")]
#[inline]
unsafe fn fold_sse42(mut c: u64, data: &[u8]) -> u64 {
    use core::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let (chunks, tail) = data.as_chunks::<8>();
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
unsafe fn crc32c_sse42_append(crc: u32, data: &[u8]) -> u32 {
    // SAFETY: caller ensures SSE4.2 support.
    !(unsafe { fold_sse42(u64::from(!crc), data) } as u32)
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
unsafe fn crc32c_aarch64_append(crc: u32, data: &[u8]) -> u32 {
    // SAFETY: caller ensures ARMv8 CRC instructions are enabled.
    !unsafe { fold_aarch64(!crc, data) }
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
    #[cfg(all(not(miri), target_arch = "x86_64", target_feature = "sse4.2"))]
    {
        // SAFETY: target_feature sse4.2 is statically enabled.
        unsafe { crc32c_sse42_append(crc, data) }
    }
    #[cfg(all(not(miri), target_arch = "x86_64", not(target_feature = "sse4.2")))]
    {
        if has_sse42() {
            // SAFETY: has_sse42 confirmed CPUID leaf 1 ECX bit 20 (SSE4.2).
            unsafe { crc32c_sse42_append(crc, data) }
        } else {
            sw::crc32c_sw_append(crc, data)
        }
    }
    #[cfg(all(not(miri), target_arch = "aarch64", target_feature = "crc"))]
    {
        // SAFETY: target_feature crc is statically enabled.
        unsafe { crc32c_aarch64_append(crc, data) }
    }
    #[cfg(any(miri, not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_feature = "crc")))))]
    {
        sw::crc32c_sw_append(crc, data)
    }
}

#[inline]
pub(crate) fn crc32c(data: &[u8]) -> u32 {
    crc32c_append(0, data)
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
            assert_eq!(sw::crc32c_sw_append(sw::crc32c_sw(&data[..split]), &data[split..]), full);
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
            data in proptest::collection::vec(proptest::num::u8::ANY, 0..4200),
            offset in 0usize..16,
        ) {
            proptest::prop_assert_eq!(crc32c(&data), sw::crc32c_sw(&data));
            let slice = data.get(offset..).unwrap_or(&[]);
            proptest::prop_assert_eq!(crc32c(slice), sw::crc32c_sw(slice));
        }
    }
}
