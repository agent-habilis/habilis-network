//! A `usize` that serializes and deserializes only at or below [`MAX_SAFE_INTEGER`], for `#[serde(with = "js_int::bounded_usize")]`.
//!
//! A count of the wire is a `usize` in Rust and a JS number on the wire. A value above the bound is a refusal, and so is a value that does not
//! fit the `usize` of the target, which a cast would wrap.
//!
//! ```
//! use habilis_network_protocol::js_int;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! struct Pages {
//!     #[serde(with = "js_int::bounded_usize")]
//!     total: usize,
//! }
//!
//! let text = serde_json::to_string(&Pages { total: 3 }).unwrap_or_default();
//! assert_eq!(text, r#"{"total":3}"#);
//! assert!(serde_json::from_str::<Pages>(r#"{"total":9007199254740992}"#).is_err());
//! ```

use serde::de::{Deserialize, Deserializer, Error as DeError};
use serde::ser::{Error as SerError, Serializer};

use super::MAX_SAFE_INTEGER;

/// Write `value` as an integer, or fail when it is above [`MAX_SAFE_INTEGER`].
///
/// # Errors
/// The serializer's error, with a message that names the bound, when `value` is above it.
pub fn serialize<S: Serializer>(value: &usize, serializer: S) -> Result<S::Ok, S::Error> {
    let wide = u64::try_from(*value).unwrap_or(u64::MAX);
    if wide > MAX_SAFE_INTEGER {
        return Err(S::Error::custom(format!(
            "{value} is above the largest integer that JavaScript holds exactly, {MAX_SAFE_INTEGER}"
        )));
    }
    serializer.serialize_u64(wide)
}

/// Read an integer, or fail when it is above [`MAX_SAFE_INTEGER`] or does not fit a `usize`.
///
/// # Errors
/// The deserializer's error when the value is above the bound or too wide for this target.
pub fn deserialize<'de, Input: Deserializer<'de>>(
    deserializer: Input,
) -> Result<usize, Input::Error> {
    let value = u64::deserialize(deserializer)?;
    if value > MAX_SAFE_INTEGER {
        return Err(Input::Error::custom(format!(
            "{value} is above the largest integer that JavaScript holds exactly, {MAX_SAFE_INTEGER}"
        )));
    }
    usize::try_from(value)
        .map_err(|_| Input::Error::custom(format!("{value} does not fit a usize")))
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use crate::js_int::{self, MAX_SAFE_INTEGER};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Count {
        #[serde(with = "js_int::bounded_usize")]
        value: usize,
    }

    #[test]
    fn a_small_count_keeps_its_plain_bytes_and_round_trips() {
        let text = serde_json::to_string(&Count { value: 3 }).expect("a small count serializes");
        assert_eq!(text, r#"{"value":3}"#, "a plain integer");
        let back: Count = serde_json::from_str(&text).expect("it parses");
        assert_eq!(back.value, 3, "the count survives");
    }

    #[test]
    fn a_count_past_the_bound_is_refused_both_ways() {
        let parsed: serde_json::Result<Count> =
            serde_json::from_str(&format!(r#"{{"value":{}}}"#, MAX_SAFE_INTEGER + 1));
        assert!(parsed.is_err(), "2^53 does not parse");
        let widest: serde_json::Result<Count> =
            serde_json::from_str(r#"{"value":18446744073709551615}"#);
        assert!(widest.is_err(), "u64::MAX does not parse");
        assert!(
            serde_json::to_string(&Count { value: usize::MAX }).is_err(),
            "usize::MAX does not serialize"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn the_bound_itself_passes_on_a_wide_target() {
        let bound = usize::try_from(MAX_SAFE_INTEGER).expect("a 64-bit usize holds the bound");
        let text = serde_json::to_string(&Count { value: bound }).expect("the bound serializes");
        let back: Count = serde_json::from_str(&text).expect("the bound parses");
        assert_eq!(back.value, bound, "the bound survives");
    }
}
