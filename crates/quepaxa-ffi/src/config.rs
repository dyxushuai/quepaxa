//! The replica configuration: an opaque object built with setters, so no configuration
//! layout is part of the ABI and a new setting is a new option, not a new struct.

use core::time::Duration;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;

use quepaxa::{Config, NodeId, PlacementConfig, RttSource};

use crate::{QPX_ERR_INVALID_ARGUMENT, QPX_OK, ffi_guard, ids_from, invalid, set_last_error, valid_mut};

/// Replica configuration: create it with `qpx_config_new`, adjust it with `qpx_config_set`
/// and `qpx_config_set_leader_order`, pass it to `qpx_replica_bootstrap` or
/// `qpx_replica_new` (which copies it), and release it with `qpx_config_free`.
#[derive(Debug)]
pub struct qpx_config {
    pub(crate) config: Config,
    pub(crate) placement_enabled: bool,
    pub(crate) placement_cfg: PlacementConfig,
}

impl qpx_config {
    fn sync_placement(&mut self) {
        self.config.placement = self.placement_enabled.then_some(self.placement_cfg);
    }
}

macro_rules! apply_config_kind {
    (u32, $cfg:expr, $field:ident, $value:expr) => {
        narrow(&mut $cfg.config.$field, $value)
    };
    (opt_u32, $cfg:expr, $field:ident, $value:expr) => {
        if $value == 0 {
            $cfg.config.$field = None;
            true
        } else {
            u32::try_from($value).map(|v| $cfg.config.$field = Some(v)).is_ok()
        }
    };
    (bool, $cfg:expr, $field:ident, $value:expr) => {
        if $value <= 1 {
            $cfg.config.$field = $value == 1;
            true
        } else {
            false
        }
    };
    (duration, $cfg:expr, $field:ident, $value:expr) => {{
        $cfg.config.$field = Duration::from_nanos($value);
        true
    }};
    (opt_duration, $cfg:expr, $field:ident, $value:expr) => {{
        $cfg.config.$field = ($value > 0).then(|| Duration::from_nanos($value));
        true
    }};
    (placement_bool, $cfg:expr, $field:ident, $value:expr) => {
        if $value <= 1 {
            $cfg.placement_enabled = $value == 1;
            $cfg.sync_placement();
            true
        } else {
            false
        }
    };
    (placement_duration, $cfg:expr, $field:ident, $value:expr) => {{
        $cfg.placement_cfg.$field = Duration::from_nanos($value);
        $cfg.sync_placement();
        true
    }};
    (placement_rtt_source, $cfg:expr, $field:ident, $value:expr) => {
        if $value <= 1 {
            $cfg.placement_cfg.$field = if $value == 1 { RttSource::Probe } else { RttSource::Injected };
            $cfg.sync_placement();
            true
        } else {
            false
        }
    };
}

/// Largest batch of entries per slot, bytes (`u32`).
pub const QPX_CONFIG_MAX_BATCH_BYTES: u32 = 1;
/// Largest accepted message, bytes (`u32`).
pub const QPX_CONFIG_MAX_MESSAGE_BYTES: u32 = 2;
/// Concurrent slots driven by this replica (`u32`, at most 64).
pub const QPX_CONFIG_MAX_IN_FLIGHT_SLOTS: u32 = 3;
/// Outstanding proposals before `QPX_ERR_BUSY` (`u32`).
pub const QPX_CONFIG_MAX_OUTSTANDING_PROPOSALS: u32 = 4;
/// Record request retransmission interval, nanoseconds.
pub const QPX_CONFIG_RETRANSMIT_INTERVAL_NS: u32 = 5;
/// Lower bound of the hedge delay, nanoseconds.
pub const QPX_CONFIG_HEDGE_MIN_NS: u32 = 6;
/// Upper bound of the hedge delay, nanoseconds.
pub const QPX_CONFIG_HEDGE_MAX_NS: u32 = 7;
/// Leader placement on this member: 1 on, 0 off (the default). Enable it on every member
/// (ABI 0.10).
pub const QPX_CONFIG_PLACEMENT: u32 = 8;
/// How long a member must keep a 20% gain before placement moves the leader to it,
/// nanoseconds (ABI 0.10).
pub const QPX_CONFIG_PLACEMENT_SUSTAIN_NS: u32 = 9;
/// How long placement leaves any change of the leader order alone, nanoseconds (ABI 0.10).
pub const QPX_CONFIG_PLACEMENT_HOLD_NS: u32 = 10;
/// Largest forwarded chunk that travels inline, bytes (`u32`, at least 64; default `1024`;
/// set to `u32::MAX` to keep every chunk inline). Larger chunks travel by reference as data
/// batches (ABI 0.11).
pub const QPX_CONFIG_INLINE_BATCH_BYTES: u32 = 11;
/// Online `in_flight_slots` tuning while leading: 1 on, 0 off (the default) (ABI 0.12).
pub const QPX_CONFIG_TUNE_IN_FLIGHT_SLOTS: u32 = 12;
/// Per-origin byte budget for unpinned data batches in the content store (`u32`, at least
/// `max_batch_bytes`; `0` resets to the default `2 * max_batch_bytes * max_in_flight_slots`)
/// (ABI 0.13).
pub const QPX_CONFIG_CONTENT_CACHE_BYTES: u32 = 13;
/// Polling interval in nanoseconds for a non-voting/joining replica outside the latest epoch
/// (`0` disables, the default) (ABI 1.2).
pub const QPX_CONFIG_FOLLOW_INTERVAL_NS: u32 = 14;
/// Per-group RTT probe emission when `QPX_CONFIG_PLACEMENT` is enabled: 1 on (the default),
/// 0 off (ABI 1.2).
pub const QPX_CONFIG_PROBE_PEER_RTT: u32 = 15;
/// Maximum total bytes of queued local proposals and forwarded entries (`u32`, at least
/// `max_batch_bytes`; `0` resets to the default `16 * max_batch_bytes`) (ABI 1.2).
pub const QPX_CONFIG_MAX_OUTSTANDING_BYTES: u32 = 17;

macro_rules! config_options {
    ($($name:ident : $kind:ident => $field:ident),* $(,)?) => {
        /// cbindgen:ignore
        #[doc(hidden)]
        pub const QPX_CONFIG_OPTION_IDS: &[u32] = &[$($name),*];

        const _: () = {
            const IDS: &[u32] = &[$($name),*];
            let mut i = 0;
            while i < IDS.len() {
                let mut j = i + 1;
                while j < IDS.len() {
                    assert!(IDS[i] != IDS[j], "duplicate config option id");
                    j += 1;
                }
                i += 1;
            }
        };

        fn apply_config_option(cfg: &mut qpx_config, option: u32, value: u64) -> Result<bool, ()> {
            match option {
                $(
                    $name => Ok(apply_config_kind!($kind, cfg, $field, value)),
                )*
                _ => Err(()),
            }
        }
    };
}

config_options! {
    QPX_CONFIG_MAX_BATCH_BYTES : u32 => max_batch_bytes,
    QPX_CONFIG_MAX_MESSAGE_BYTES : u32 => max_message_bytes,
    QPX_CONFIG_MAX_IN_FLIGHT_SLOTS : u32 => max_in_flight_slots,
    QPX_CONFIG_MAX_OUTSTANDING_PROPOSALS : u32 => max_outstanding_proposals,
    QPX_CONFIG_RETRANSMIT_INTERVAL_NS : duration => retransmit_interval,
    QPX_CONFIG_HEDGE_MIN_NS : duration => hedge_min,
    QPX_CONFIG_HEDGE_MAX_NS : duration => hedge_max,
    QPX_CONFIG_PLACEMENT : placement_bool => placement,
    QPX_CONFIG_PLACEMENT_SUSTAIN_NS : placement_duration => sustain,
    QPX_CONFIG_PLACEMENT_HOLD_NS : placement_duration => hold,
    QPX_CONFIG_INLINE_BATCH_BYTES : u32 => inline_batch_bytes,
    QPX_CONFIG_TUNE_IN_FLIGHT_SLOTS : bool => tune_in_flight_slots,
    QPX_CONFIG_CONTENT_CACHE_BYTES : opt_u32 => content_cache_bytes,
    QPX_CONFIG_FOLLOW_INTERVAL_NS : opt_duration => follow_interval,
    QPX_CONFIG_PROBE_PEER_RTT : placement_rtt_source => rtt_source,
    QPX_CONFIG_MAX_OUTSTANDING_BYTES : opt_u32 => max_outstanding_bytes,
}

/// Creates a configuration with default settings: `cluster_id` (16 bytes; messages from
/// other clusters are dropped), this replica's `id`, the `members_len` configured members at
/// `members` (including this one; a joining replica lists the original members), and
/// `seed` (32 bytes of fresh CSPRNG output on every start; never reuse it).
///
/// # Safety
/// `cluster_id` must point to 16 readable bytes, `seed` to 32, `members` to `members_len`
/// ids (or be null when it is 0); `out` must be writable. On success `*out` owns a
/// configuration to release with `qpx_config_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_config_new(
    cluster_id: *const u8,
    id: u32,
    members: *const u32,
    members_len: usize,
    seed: *const u8,
    out: *mut *mut qpx_config,
) -> i32 {
    ffi_guard(|| {
        if cluster_id.is_null() || seed.is_null() || !valid_mut(out) {
            return invalid();
        }
        // SAFETY: guaranteed by the caller.
        let Some(members) = (unsafe { ids_from(members, members_len) }) else { return invalid() };
        let (mut c, mut s) = ([0u8; 16], [0u8; 32]);
        // SAFETY: the caller guarantees 16 and 32 readable bytes.
        unsafe {
            ptr::copy_nonoverlapping(cluster_id, c.as_mut_ptr(), c.len());
            ptr::copy_nonoverlapping(seed, s.as_mut_ptr(), s.len());
        }
        let cfg = Box::new(qpx_config {
            config: Config::new(c, NodeId(id), members, s),
            placement_enabled: false,
            placement_cfg: PlacementConfig::default(),
        });
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(Box::into_raw(cfg)) };
        QPX_OK
    })
}

fn narrow(field: &mut u32, value: u64) -> bool {
    u32::try_from(value).map(|v| *field = v).is_ok()
}

/// Sets option `option` (`QPX_CONFIG_*`) to `value`. An unknown option, or a value too large
/// for it, is `QPX_ERR_INVALID_ARGUMENT`; whether the settings are consistent is checked by
/// `qpx_replica_bootstrap` / `qpx_replica_new` (`QPX_ERR_INVALID_CONFIG`).
///
/// # Safety
/// `cfg` must come from `qpx_config_new` and not be used concurrently.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_config_set(cfg: *mut qpx_config, option: u32, value: u64) -> i32 {
    ffi_guard(|| {
        if !valid_mut(cfg) {
            return invalid();
        }
        // SAFETY: checked non-null and aligned; guaranteed live and exclusive by the caller.
        let Some(cfg) = (unsafe { cfg.as_mut() }) else { return invalid() };
        let Ok(fits) = apply_config_option(cfg, option, value) else {
            set_last_error(&format!("unknown config option {option}"));
            return QPX_ERR_INVALID_ARGUMENT;
        };
        if !fits {
            set_last_error(&format!("value {value} is out of range for config option {option}"));
            return QPX_ERR_INVALID_ARGUMENT;
        }
        QPX_OK
    })
}

/// Sets the preferred leaders, first to last: every member once, or none (`len` 0) for
/// "by id". Every member must use the same order.
///
/// # Safety
/// `cfg` must come from `qpx_config_new` and not be used concurrently; `order` must point
/// to `len` ids (or be null when it is 0).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_config_set_leader_order(
    cfg: *mut qpx_config,
    order: *const u32,
    len: usize,
) -> i32 {
    ffi_guard(|| {
        if !valid_mut(cfg) {
            return invalid();
        }
        // SAFETY: checked non-null and aligned; guaranteed by the caller.
        let (Some(cfg), Some(order)) = (unsafe { cfg.as_mut() }, unsafe { ids_from(order, len) }) else {
            return invalid();
        };
        cfg.config.leader_order = order;
        QPX_OK
    })
}

/// Releases a configuration (null is ignored). Replicas created from it are unaffected.
///
/// # Safety
/// `cfg` must come from `qpx_config_new` and not be used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_config_free(cfg: *mut qpx_config) {
    if valid_mut(cfg) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: the caller hands back ownership of a configuration from `qpx_config_new`.
            drop(unsafe { Box::from_raw(cfg) });
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_options_map_placement_durations_and_outstanding_bytes() {
        let mut cfg_ptr = ptr::null_mut();
        let members = [0u32, 1];
        let seed = [5u8; 32];
        // SAFETY: valid test buffers and output pointer.
        let rc = unsafe {
            qpx_config_new(b"cfg-mapping-test".as_ptr(), 0, members.as_ptr(), 2, seed.as_ptr(), &mut cfg_ptr)
        };
        assert_eq!(rc, QPX_OK);

        // Placement options set before enabling placement are retained when placement turns on.
        // SAFETY: `cfg_ptr` is live and uniquely accessed.
        unsafe {
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_PLACEMENT_SUSTAIN_NS, 111), QPX_OK);
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_PLACEMENT_HOLD_NS, 222), QPX_OK);
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_PROBE_PEER_RTT, 0), QPX_OK);
            assert!((&*cfg_ptr).config.placement.is_none());

            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_PLACEMENT, 1), QPX_OK);
            let p = (&*cfg_ptr).config.placement.expect("placement enabled");
            assert_eq!(p.sustain, Duration::from_nanos(111));
            assert_eq!(p.hold, Duration::from_nanos(222));
            assert_eq!(p.rtt_source, RttSource::Injected);

            // Subsequent placement updates propagate immediately, and disabling clears `placement`.
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_PROBE_PEER_RTT, 1), QPX_OK);
            assert_eq!((&*cfg_ptr).config.placement.unwrap().rtt_source, RttSource::Probe);
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_PLACEMENT, 0), QPX_OK);
            assert!((&*cfg_ptr).config.placement.is_none());

            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_RETRANSMIT_INTERVAL_NS, 333), QPX_OK);
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_HEDGE_MIN_NS, 444), QPX_OK);
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_HEDGE_MAX_NS, 555), QPX_OK);
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_FOLLOW_INTERVAL_NS, 666), QPX_OK);
            assert_eq!((&*cfg_ptr).config.retransmit_interval, Duration::from_nanos(333));
            assert_eq!((&*cfg_ptr).config.hedge_min, Duration::from_nanos(444));
            assert_eq!((&*cfg_ptr).config.hedge_max, Duration::from_nanos(555));
            assert_eq!((&*cfg_ptr).config.follow_interval, Some(Duration::from_nanos(666)));
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_FOLLOW_INTERVAL_NS, 0), QPX_OK);
            assert_eq!((&*cfg_ptr).config.follow_interval, None);

            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_MAX_OUTSTANDING_BYTES, 2_097_152), QPX_OK);
            assert_eq!((&*cfg_ptr).config.max_outstanding_bytes, Some(2_097_152));
            assert_eq!(qpx_config_set(cfg_ptr, QPX_CONFIG_MAX_OUTSTANDING_BYTES, 0), QPX_OK);
            assert_eq!((&*cfg_ptr).config.max_outstanding_bytes, None);
            assert_eq!(
                qpx_config_set(cfg_ptr, QPX_CONFIG_MAX_OUTSTANDING_BYTES, u64::from(u32::MAX) + 1),
                QPX_ERR_INVALID_ARGUMENT
            );

            qpx_config_free(cfg_ptr);
        }
    }
}
