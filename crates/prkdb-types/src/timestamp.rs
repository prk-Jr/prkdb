//! Stable textual timestamps shared by JSON messages and SQL adapters.

/// Preserve the UTC offset and 0/3/6/9 fractional digits used by existing records.
pub fn rfc3339(timestamp: jiff::Timestamp) -> String {
    let n = timestamp.subsec_nanosecond();
    let precision = if n == 0 {
        0
    } else if n % 1_000_000 == 0 {
        3
    } else if n % 1_000 == 0 {
        6
    } else {
        9
    };
    let mut s = format!("{timestamp:.precision$}");
    // Timestamp's Display implementation always ends in UTC 'Z'.
    s.pop();
    s.push_str("+00:00");
    s
}

/// Current UTC wall clock in the persisted RFC 3339 representation.
pub fn now_rfc3339() -> String {
    rfc3339(jiff::Timestamp::now())
}
