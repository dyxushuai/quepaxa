//! Status code descriptions and error mapping.

use quepaxa::Error;

use crate::{
    QPX_BUFFER_TOO_SMALL, QPX_EMPTY, QPX_ERR_BUSY, QPX_ERR_CONCURRENT_CALL, QPX_ERR_CORRUPT_RECORD,
    QPX_ERR_FENCED, QPX_ERR_INVALID_ARGUMENT, QPX_ERR_INVALID_CONFIG, QPX_ERR_INVALID_CORE_STATE,
    QPX_ERR_NOT_DRAINED, QPX_ERR_PANIC, QPX_ERR_PAYLOAD_TOO_LARGE, QPX_ERR_POISONED,
    QPX_ERR_RECONFIGURATION_PENDING, QPX_ERR_REQUEST_ID_EXHAUSTED, QPX_ERR_UNKNOWN_PERSIST_ID, QPX_IGNORED,
    QPX_OK, set_last_error,
};

pub(crate) fn code(e: Error) -> i32 {
    set_last_error(&e.to_string());
    match e {
        Error::InvalidConfig(_) | Error::InvalidMembership(_) => QPX_ERR_INVALID_CONFIG,
        Error::OutOfRange(_) => QPX_ERR_INVALID_ARGUMENT,
        Error::CorruptRecord { .. } => QPX_ERR_CORRUPT_RECORD,
        Error::Busy => QPX_ERR_BUSY,
        Error::PayloadTooLarge => QPX_ERR_PAYLOAD_TOO_LARGE,
        Error::Fenced => QPX_ERR_FENCED,
        Error::NotDrained => QPX_ERR_NOT_DRAINED,
        Error::UnknownPersistId => QPX_ERR_UNKNOWN_PERSIST_ID,
        Error::InvalidCoreState => QPX_ERR_INVALID_CORE_STATE,
        Error::ReconfigurationPending => QPX_ERR_RECONFIGURATION_PENDING,
        Error::RequestIdExhausted => QPX_ERR_REQUEST_ID_EXHAUSTED,
        _ => QPX_ERR_INVALID_ARGUMENT,
    }
}

pub(crate) fn status_str(status: i32) -> *const std::ffi::c_char {
    let s: &'static [u8] = match status {
        QPX_OK => b"ok\0",
        QPX_EMPTY => b"empty\0",
        QPX_BUFFER_TOO_SMALL => b"buffer too small\0",
        QPX_IGNORED => b"ignored: snapshot older than the emitted prefix\0",
        QPX_ERR_INVALID_ARGUMENT => b"invalid argument\0",
        QPX_ERR_INVALID_CONFIG => b"invalid config\0",
        QPX_ERR_CORRUPT_RECORD => b"corrupt durable record\0",
        QPX_ERR_BUSY => b"busy: too many outstanding proposals\0",
        QPX_ERR_PAYLOAD_TOO_LARGE => b"payload too large\0",
        QPX_ERR_FENCED => b"replica fenced after a storage failure\0",
        QPX_ERR_NOT_DRAINED => b"actions not drained\0",
        QPX_ERR_UNKNOWN_PERSIST_ID => b"unknown persist id\0",
        QPX_ERR_INVALID_CORE_STATE => b"invalid core state\0",
        QPX_ERR_RECONFIGURATION_PENDING => b"a membership change has not taken effect yet\0",
        QPX_ERR_REQUEST_ID_EXHAUSTED => b"request id space exhausted; restart from durable records\0",
        QPX_ERR_CONCURRENT_CALL => b"concurrent call on the same handle\0",
        QPX_ERR_PANIC => b"internal panic; handle poisoned\0",
        QPX_ERR_POISONED => b"handle poisoned by an earlier panic\0",
        _ => b"unknown status\0",
    };
    s.as_ptr().cast()
}
