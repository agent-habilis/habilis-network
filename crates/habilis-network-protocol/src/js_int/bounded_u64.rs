//! A `u64` that serializes and deserializes only at or below [`MAX_SAFE_INTEGER`], for `#[serde(with = "js_int::bounded_u64")]`.
//!
//! ```
//! use habilis_network_protocol::js_int;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! struct Counter {
//!     #[serde(with = "js_int::bounded_u64")]
//!     version: u64,
//! }
//!
//! let at_bound = Counter { version: js_int::MAX_SAFE_INTEGER };
//! let text = serde_json::to_string(&at_bound).unwrap_or_default();
//! assert_eq!(text, r#"{"version":9007199254740991}"#);
//! assert_eq!(serde_json::from_str::<Counter>(&text).ok(), Some(at_bound));
//! assert!(serde_json::to_string(&Counter { version: js_int::MAX_SAFE_INTEGER + 1 }).is_err());
//! assert!(serde_json::from_str::<Counter>(r#"{"version":9007199254740992}"#).is_err());
//! ```

use serde::de::{Deserialize, Deserializer, Error as DeError};
use serde::ser::{Error as SerError, Serializer};

use super::MAX_SAFE_INTEGER;

/// Write `value` as an integer, or fail when it is above [`MAX_SAFE_INTEGER`].
///
/// # Errors
/// The serializer's error, with a message that names the bound, when `value` is above it.
pub fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    if *value > MAX_SAFE_INTEGER {
        return Err(S::Error::custom(format!(
            "{value} is above the largest integer that JavaScript holds exactly, {MAX_SAFE_INTEGER}"
        )));
    }
    serializer.serialize_u64(*value)
}

/// Read an integer, or fail when it is above [`MAX_SAFE_INTEGER`].
///
/// # Errors
/// The deserializer's error, with a message that names the bound, when the value is above it.
pub fn deserialize<'de, Input: Deserializer<'de>>(
    deserializer: Input,
) -> Result<u64, Input::Error> {
    let value = u64::deserialize(deserializer)?;
    if value > MAX_SAFE_INTEGER {
        return Err(Input::Error::custom(format!(
            "{value} is above the largest integer that JavaScript holds exactly, {MAX_SAFE_INTEGER}"
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use crate::js_int::{self, MAX_SAFE_INTEGER};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Counter {
        #[serde(with = "js_int::bounded_u64")]
        value: u64,
    }

    fn written(value: u64) -> serde_json::Result<String> {
        serde_json::to_string(&Counter { value })
    }

    #[test]
    fn a_value_at_the_bound_passes_both_ways_with_plain_bytes() {
        let text = written(MAX_SAFE_INTEGER).expect("the bound serializes");
        assert_eq!(
            text, r#"{"value":9007199254740991}"#,
            "an honest value is a plain integer"
        );
        let back: Counter = serde_json::from_str(&text).expect("the bound deserializes");
        assert_eq!(back.value, MAX_SAFE_INTEGER, "the value survives");
    }

    #[test]
    fn a_value_past_the_bound_is_refused_both_ways() {
        let error = written(MAX_SAFE_INTEGER + 1).expect_err("past the bound does not serialize");
        assert!(
            error.to_string().contains("9007199254740991"),
            "the message names the bound: {error}"
        );
        let parsed: serde_json::Result<Counter> =
            serde_json::from_str(r#"{"value":9007199254740992}"#);
        let refusal = parsed.expect_err("past the bound does not deserialize");
        assert!(
            refusal.to_string().contains("9007199254740991"),
            "the message names the bound: {refusal}"
        );
    }

    #[test]
    fn the_end_of_u64_is_refused_both_ways() {
        assert!(written(u64::MAX).is_err(), "u64::MAX does not serialize");
        let parsed: serde_json::Result<Counter> =
            serde_json::from_str(r#"{"value":18446744073709551615}"#);
        assert!(parsed.is_err(), "u64::MAX does not deserialize");
    }

    #[test]
    fn zero_and_a_small_value_keep_their_bytes() {
        assert_eq!(written(0).as_deref().ok(), Some(r#"{"value":0}"#), "zero");
        assert_eq!(
            written(42).as_deref().ok(),
            Some(r#"{"value":42}"#),
            "small"
        );
    }
}
