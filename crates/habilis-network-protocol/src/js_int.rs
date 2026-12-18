//! Integers that a `JavaScript` number holds exactly.
//!
//! A JSON integer above 2^53 - 1 loses its low bits in `JSON.parse`, so a value that leaves Rust as JSON, on the wire or in the API, stays at or
//! below [`MAX_SAFE_INTEGER`]. A counter stops or saturates at the bound, never at the end of its Rust type. A hash that names something is masked to
//! the bound. A reader refuses a value above it. Honest values below the bound keep the same bytes.
//!
//! The `serde` helpers [`bounded_u64`], [`bounded_usize`] and [`bounded_i64`] go on a field with `#[serde(with = "...")]`.

pub mod bounded_i64;
pub mod bounded_u64;
pub mod bounded_usize;

/// The largest integer that a `JavaScript` number holds exactly: 2^53 - 1, `Number.MAX_SAFE_INTEGER`.
///
/// Above it two integers can read as the same number, so a JSON integer of the wire or of the API is at most this value.
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// `value`, or [`MAX_SAFE_INTEGER`] when it is larger: a counter of the API that saturates at the bound.
///
/// ```
/// use habilis_network_protocol::js_int;
///
/// assert_eq!(js_int::saturating(7), 7);
/// assert_eq!(js_int::saturating(u64::MAX), js_int::MAX_SAFE_INTEGER);
/// ```
#[must_use]
pub fn saturating(value: u64) -> u64 {
    value.min(MAX_SAFE_INTEGER)
}

#[cfg(test)]
mod tests {
    use super::{MAX_SAFE_INTEGER, saturating};

    #[test]
    fn the_bound_is_the_largest_exact_javascript_integer() {
        assert_eq!(
            MAX_SAFE_INTEGER,
            (1_u64 << 53) - 1,
            "Number.MAX_SAFE_INTEGER is 2^53 - 1"
        );
    }

    #[test]
    fn saturating_keeps_a_value_up_to_the_bound_and_clamps_above_it() {
        assert_eq!(saturating(0), 0, "zero");
        assert_eq!(
            saturating(MAX_SAFE_INTEGER),
            MAX_SAFE_INTEGER,
            "at the bound"
        );
        assert_eq!(
            saturating(MAX_SAFE_INTEGER + 1),
            MAX_SAFE_INTEGER,
            "past the bound"
        );
        assert_eq!(saturating(u64::MAX), MAX_SAFE_INTEGER, "the end of u64");
    }
}
