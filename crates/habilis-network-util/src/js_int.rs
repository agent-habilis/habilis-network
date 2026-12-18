//! Integers that a `JavaScript` number holds exactly.
//!
//! A JSON integer above 2^53 - 1 loses its low bits in `JSON.parse`, so a value that leaves Rust as JSON, on the wire or in the API, stays at or
//! below [`MAX_SAFE_INTEGER`]. A counter stops or saturates at the bound, never at the end of its Rust type. A hash that names something is masked to
//! the bound. A reader refuses a value above it. Honest values below the bound keep the same bytes.
//!
//! The `serde` helpers [`bounded_u64`], [`bounded_usize`] and [`bounded_i64`] go on a field with `#[serde(with = "...")]`.

use serde::Serializer;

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
/// use habilis_network_util::js_int;
///
/// assert_eq!(js_int::saturating(7), 7);
/// assert_eq!(js_int::saturating(u64::MAX), js_int::MAX_SAFE_INTEGER);
/// ```
#[must_use]
pub fn saturating(value: u64) -> u64 {
    value.min(MAX_SAFE_INTEGER)
}

/// Write `value` as an integer, clamped to [`MAX_SAFE_INTEGER`], for `#[serde(serialize_with = "js_int::serialize_saturating_u64")]`: a counter of the
/// API that a JS number must hold.
///
/// # Errors
/// The serializer's error.
///
/// ```
/// use habilis_network_util::js_int;
/// use serde::Serialize;
///
/// #[derive(Serialize)]
/// struct Counters {
///     #[serde(serialize_with = "js_int::serialize_saturating_u64")]
///     sent: u64,
/// }
///
/// let text = serde_json::to_string(&Counters { sent: u64::MAX }).unwrap_or_default();
/// assert_eq!(text, r#"{"sent":9007199254740991}"#);
/// ```
pub fn serialize_saturating_u64<S: Serializer>(
    value: &u64,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(saturating(*value))
}

/// Write `value` as an integer, clamped to [`MAX_SAFE_INTEGER`], for `#[serde(serialize_with = "js_int::serialize_saturating_usize")]`.
///
/// # Errors
/// The serializer's error.
pub fn serialize_saturating_usize<S: Serializer>(
    value: &usize,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(saturating(u64::try_from(*value).unwrap_or(u64::MAX)))
}

/// Write an optional counter, `null` for none and the integer clamped to [`MAX_SAFE_INTEGER`] for one, for
/// `#[serde(serialize_with = "js_int::serialize_saturating_option_u64")]`.
///
/// # Errors
/// The serializer's error.
pub fn serialize_saturating_option_u64<S: Serializer>(
    value: &Option<u64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(count) => serializer.serialize_some(&saturating(*count)),
        None => serializer.serialize_none(),
    }
}

#[cfg(test)]
mod tests {
    use serde::Serialize;

    use super::{MAX_SAFE_INTEGER, saturating};

    #[derive(Serialize)]
    struct Counters {
        #[serde(serialize_with = "super::serialize_saturating_u64")]
        wide: u64,
        #[serde(serialize_with = "super::serialize_saturating_usize")]
        count: usize,
        #[serde(serialize_with = "super::serialize_saturating_option_u64")]
        maybe: Option<u64>,
    }

    fn text(wide: u64, count: usize, maybe: Option<u64>) -> String {
        serde_json::to_string(&Counters { wide, count, maybe }).expect("a counter serializes")
    }

    #[test]
    fn the_saturating_serializers_keep_an_honest_value_and_clamp_a_wide_one() {
        assert_eq!(
            text(7, 8, Some(9)),
            r#"{"wide":7,"count":8,"maybe":9}"#,
            "honest values keep their bytes"
        );
        assert_eq!(
            text(MAX_SAFE_INTEGER, 0, None),
            r#"{"wide":9007199254740991,"count":0,"maybe":null}"#,
            "the bound itself and none"
        );
        assert_eq!(
            text(u64::MAX, usize::MAX, Some(u64::MAX)),
            r#"{"wide":9007199254740991,"count":9007199254740991,"maybe":9007199254740991}"#,
            "the ends of the types clamp to the bound"
        );
        assert_eq!(
            text(MAX_SAFE_INTEGER + 1, 1, Some(MAX_SAFE_INTEGER + 1)),
            r#"{"wide":9007199254740991,"count":1,"maybe":9007199254740991}"#,
            "bound + 1 clamps"
        );
    }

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
