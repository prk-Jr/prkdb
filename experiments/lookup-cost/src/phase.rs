//! Callgrind client requests only. A native run exercises the same operations.
use std::ffi::CStr;

#[inline(always)]
pub fn begin() {
    #[cfg(feature = "callgrind")]
    valgrind_requests::callgrind::zero_stats();
}

#[inline(always)]
pub fn end(label: &CStr) {
    #[cfg(feature = "callgrind")]
    valgrind_requests::callgrind::dump_stats_at(label);
    #[cfg(not(feature = "callgrind"))]
    let _ = label;
}
