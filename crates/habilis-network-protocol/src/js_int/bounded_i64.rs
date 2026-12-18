//! An `i64` that serializes and deserializes only when its magnitude is at most [`MAX_SAFE_INTEGER`], for `#[serde(with = "js_int::bounded_i64")]`.
//!
//! ```
//! use habilis_network_protocol::js_int;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! struct Offset {
//!     #[serde(with = "js_int::bounded_i64")]
//!     seconds: i64,
//! }
//!
//! let text = serde_json::to_string(&Offset { seconds: -5 }).unwrap_or_default();
//! assert_eq!(text, r#"{"seconds":-5}"#);
//! assert!(serde_json::from_str::<Offset>(r#"{"seconds":-9007199254740992}"#).is_err());
//! ```

use serde::de::{Deserialize, Deserializer, Error as DeError};
use serde::ser::{Error as SerError, Serializer};

use super::MAX_SAFE_INTEGER;

/// Whether `value` is within the bound on either side of zero.
fn is_safe(value: i64) -> bool {
    value.unsigned_abs() <= MAX_SAFE_INTEGER
}

/// Write `value` as an integer, or fail when its magnitude is above [`MAX_SAFE_INTEGER`].
///
/// # Errors
/// The serializer's error, with a message that names the bound, when `value` is outside it.
pub fn serialize<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    if !is_safe(*value) {
        return Err(S::Error::custom(format!(
            "{value} is beyond the largest integer that JavaScript holds exactly, {MAX_SAFE_INTEGER}"
        )));
    }
    serializer.serialize_i64(*value)
}

/// Read an integer, or fail when its magnitude is above [`MAX_SAFE_INTEGER`].
///
/// # Errors
/// The deserializer's error, with a message that names the bound, when the value is outside it.
pub fn deserialize<'de, Input: Deserializer<'de>>(
    deserializer: Input,
) -> Result<i64, Input::Error> {
    let value = i64::deserialize(deserializer)?;
    if !is_safe(value) {
        return Err(Input::Error::custom(format!(
            "{value} is beyond the largest integer that JavaScript holds exactly, {MAX_SAFE_INTEGER}"
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use crate::js_int::{self, MAX_SAFE_INTEGER};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Offset {
        #[serde(with = "js_int::bounded_i64")]
        value: i64,
    }

    fn written(value: i64) -> serde_json::Result<String> {
        serde_json::to_string(&Offset { value })
    }

    fn bound() -> i64 {
        i64::try_from(MAX_SAFE_INTEGER).expect("the bound fits an i64")
    }

    #[test]
    fn a_value_at_either_bound_passes_both_ways_with_plain_bytes() {
        for value in [bound(), -bound(), 0, -1] {
            let text = written(value).expect("a value in range serializes");
            assert_eq!(
                text,
                format!(r#"{{"value":{value}}}"#),
                "an honest value is a plain integer"
            );
            let back: Offset = serde_json::from_str(&text).expect("it deserializes");
            assert_eq!(back.value, value, "the value survives");
        }
    }

    #[test]
    fn a_value_past_either_bound_is_refused_both_ways() {
        for value in [bound() + 1, -bound() - 1] {
            let error = written(value).expect_err("past the bound does not serialize");
            assert!(
                error.to_string().contains("9007199254740991"),
                "the message names the bound: {error}"
            );
            let parsed: serde_json::Result<Offset> =
                serde_json::from_str(&format!(r#"{{"value":{value}}}"#));
            assert!(parsed.is_err(), "{value} does not deserialize");
        }
    }

    #[test]
    fn the_ends_of_i64_are_refused_both_ways() {
        for value in [i64::MAX, i64::MIN] {
            assert!(written(value).is_err(), "{value} does not serialize");
            let parsed: serde_json::Result<Offset> =
                serde_json::from_str(&format!(r#"{{"value":{value}}}"#));
            assert!(parsed.is_err(), "{value} does not deserialize");
        }
    }
}
