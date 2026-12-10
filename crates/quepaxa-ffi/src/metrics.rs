//! Observability metrics (`QPX_METRIC_*`) and [`qpx_metric`].

use crate::{QPX_ERR_INVALID_ARGUMENT, QPX_OK, invalid, qpx_replica, set_last_error, valid_mut, with};

/// Network messages rejected (malformed, foreign or from non-members).
pub const QPX_METRIC_MESSAGES_REJECTED: u32 = 1;
/// Record requests re-sent.
pub const QPX_METRIC_RETRANSMITS: u32 = 2;
/// Catch-up requests re-sent.
pub const QPX_METRIC_CATCH_UP_RETRIES: u32 = 3;
/// Slots learned as decided.
pub const QPX_METRIC_SLOTS_DECIDED: u32 = 4;
/// Own decisions on the leader fast path.
pub const QPX_METRIC_FAST_PATH_DECISIONS: u32 = 5;
/// Decided batches that failed to decode.
pub const QPX_METRIC_CORRUPT_BATCHES: u32 = 6;
/// Batches forwarded to the leader.
pub const QPX_METRIC_FORWARDED: u32 = 7;
/// Own entries proposed directly after the leader was too slow.
pub const QPX_METRIC_HEDGED: u32 = 8;
/// Gauge: decided slots held in memory.
pub const QPX_METRIC_RETAINED_SLOTS: u32 = 9;
/// Gauge: recorder registers held in memory.
pub const QPX_METRIC_LIVE_REGISTERS: u32 = 10;
/// Times this replica stepped aside because a write waited too long on its disk.
pub const QPX_METRIC_STEPPED_ASIDE: u32 = 11;
/// Times this replica suspected the member it hands entries to of being silent (ABI 0.10).
pub const QPX_METRIC_SUSPICIONS: u32 = 12;
/// Leader-order changes leader placement proposed from this replica (ABI 0.10).
pub const QPX_METRIC_PLACEMENT_MOVES: u32 = 13;
/// Gauge: membership epoch in force (ABI 0.10).
pub const QPX_METRIC_EPOCH: u32 = 14;
/// Gauge: this replica's position in the leader order in force, 0 when it leads (ABI 0.10).
pub const QPX_METRIC_LEADER_POSITION: u32 = 15;
/// Data batches sent to members as their origin, one per member (ABI 0.11).
pub const QPX_METRIC_DATA_SENT: u32 = 16;
/// Data batches asked of a holder (ABI 0.11).
pub const QPX_METRIC_FETCHES: u32 = 17;
/// Data-batch fetches retried on the next holder (ABI 0.11).
pub const QPX_METRIC_FETCH_RETRIES: u32 = 18;
/// Data batches served to a fetching member (ABI 0.11).
pub const QPX_METRIC_FETCHES_SERVED: u32 = 19;
/// Record requests held back until referenced content arrived (ABI 0.11).
pub const QPX_METRIC_PARKED_REQUESTS: u32 = 20;
/// Gauge: active in-flight slot limit (ABI 0.12).
pub const QPX_METRIC_IN_FLIGHT_SLOTS: u32 = 21;
/// Times the online pipeline tuner adjusted `in_flight_slots` (ABI 0.12).
pub const QPX_METRIC_PIPELINE_ADJUSTMENTS: u32 = 22;
/// Hedges emitted only because 4 · `hedge_max` elapsed since the forward (ABI 0.13).
pub const QPX_METRIC_HEDGES_AT_BOUND: u32 = 23;
/// Forwards sent again because the target had not acknowledged them (ABI 0.13).
pub const QPX_METRIC_FORWARD_RESENDS: u32 = 24;
/// Bytes of entries carried by resent forwards (ABI 0.13).
pub const QPX_METRIC_FORWARD_RESENT_BYTES: u32 = 25;

macro_rules! metrics_table {
    ($($name:ident => $field:ident),* $(,)?) => {
        /// cbindgen:ignore
        #[doc(hidden)]
        pub const QPX_METRIC_IDS: &[u32] = &[$($name),*];

        const _: () = {
            const IDS: &[u32] = &[$($name),*];
            let mut i = 0;
            while i < IDS.len() {
                let mut j = i + 1;
                while j < IDS.len() {
                    assert!(IDS[i] != IDS[j], "duplicate metric id");
                    j += 1;
                }
                i += 1;
            }
        };

        fn read_metric(m: &quepaxa::Metrics, metric: u32) -> Option<u64> {
            match metric {
                $(
                    $name => Some(m.$field),
                )*
                _ => None,
            }
        }
    };
}

metrics_table! {
    QPX_METRIC_MESSAGES_REJECTED => messages_rejected,
    QPX_METRIC_RETRANSMITS => retransmits,
    QPX_METRIC_CATCH_UP_RETRIES => catch_up_retries,
    QPX_METRIC_SLOTS_DECIDED => slots_decided,
    QPX_METRIC_FAST_PATH_DECISIONS => fast_path_decisions,
    QPX_METRIC_CORRUPT_BATCHES => corrupt_batches,
    QPX_METRIC_FORWARDED => forwarded,
    QPX_METRIC_HEDGED => hedged,
    QPX_METRIC_RETAINED_SLOTS => retained_slots,
    QPX_METRIC_LIVE_REGISTERS => live_registers,
    QPX_METRIC_STEPPED_ASIDE => stepped_aside,
    QPX_METRIC_SUSPICIONS => suspicions,
    QPX_METRIC_PLACEMENT_MOVES => placement_moves,
    QPX_METRIC_EPOCH => epoch,
    QPX_METRIC_LEADER_POSITION => leader_position,
    QPX_METRIC_DATA_SENT => data_sent,
    QPX_METRIC_FETCHES => fetches,
    QPX_METRIC_FETCH_RETRIES => fetch_retries,
    QPX_METRIC_FETCHES_SERVED => fetches_served,
    QPX_METRIC_PARKED_REQUESTS => parked_requests,
    QPX_METRIC_IN_FLIGHT_SLOTS => in_flight_slots,
    QPX_METRIC_PIPELINE_ADJUSTMENTS => pipeline_adjustments,
    QPX_METRIC_HEDGES_AT_BOUND => hedges_at_bound,
    QPX_METRIC_FORWARD_RESENDS => forward_resends,
    QPX_METRIC_FORWARD_RESENT_BYTES => forward_resent_bytes,
}

/// Reads counter or gauge `metric` (`QPX_METRIC_*`, see the Rust `Metrics`) into `out`; an
/// unknown metric is `QPX_ERR_INVALID_ARGUMENT`.
///
/// # Safety
/// `h` must be a live handle; `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn qpx_metric(h: *mut qpx_replica, metric: u32, out: *mut u64) -> i32 {
    if !valid_mut(out) {
        return invalid();
    }
    with(h, |h| {
        let Some(v) = read_metric(h.replica.metrics(), metric) else {
            set_last_error(&format!("unknown metric {metric}"));
            return QPX_ERR_INVALID_ARGUMENT;
        };
        // SAFETY: checked non-null and aligned; the caller guarantees it is writable.
        unsafe { out.write(v) };
        QPX_OK
    })
}
