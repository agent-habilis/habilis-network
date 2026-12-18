//! A `usize` that serializes and deserializes only at or below [`MAX_SAFE_INTEGER`], for `#[serde(with = "js_int::bounded_usize")]`.
//!
//! ```
//! use habilis_network_util::js_int;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! struct Page {
//!     #[serde(with = "js_int::bounded_usize")]
//!     index: usize,
//! }
//!
//! let text = serde_json::to_string(&Page { index: 3 }).unwrap_or_default();
//! assert_eq!(text, r#"{"index":3}"#);
//! assert_eq!(serde_json::from_str::<Page>(&text).ok(), Some(Page { index: 3 }));
//! assert!(serde_json::from_str::<Page>(r#"{"index":9007199254740992}"#).is_err());
//! ```

use serde::de::{Deserialize, Deserializer, Error as DeError};
use serde::ser::{Error as SerError, Serializer};

use super::MAX_SAFE_INTEGER;

/// Write `value` as an integer, or fail when it is above [`MAX_SAFE_INTEGER`].
///
/// # Errors
/// The serializer's error, with a message that names the bound, when `value` is above it.
pub fn serialize<S: Serializer>(value: &usize, serializer: S) -> Result<S::Ok, S::Error> {
    match u64::try_from(*value) {
        Ok(wide) if wide <= MAX_SAFE_INTEGER => serializer.serialize_u64(wide),
        Ok(_) | Err(_) => Err(S::Error::custom(format!(
            "{value} is above the largest integer that JavaScript holds exactly, {MAX_SAFE_INTEGER}"
        ))),
    }
}

/// Read an integer, or fail when it is above [`MAX_SAFE_INTEGER`] or does not fit a `usize` of this target.
///
/// # Errors
/// The deserializer's error, with a message that names the bound, when the value is above it.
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
        .map_err(|_| Input::Error::custom(format!("{value} does not fit a usize on this target")))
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

    fn written(value: usize) -> serde_json::Result<String> {
        serde_json::to_string(&Count { value })
    }

    #[test]
    fn a_value_at_the_bound_passes_both_ways_with_plain_bytes() {
        let at_bound = usize::try_from(MAX_SAFE_INTEGER);
        let Ok(at_bound) = at_bound else {
            return;
        };
        let text = written(at_bound).expect("the bound serializes");
        assert_eq!(text, r#"{"value":9007199254740991}"#, "a plain integer");
        let back: Count = serde_json::from_str(&text).expect("the bound deserializes");
        assert_eq!(back.value, at_bound, "the value survives");
    }

    #[test]
    fn a_value_past_the_bound_is_refused_both_ways() {
        let parsed: serde_json::Result<Count> =
            serde_json::from_str(r#"{"value":9007199254740992}"#);
        let refusal = parsed.expect_err("past the bound does not deserialize");
        assert!(
            refusal.to_string().contains("9007199254740991"),
            "the message names the bound: {refusal}"
        );
        if let Ok(past) = usize::try_from(MAX_SAFE_INTEGER + 1) {
            let error = written(past).expect_err("past the bound does not serialize");
            assert!(
                error.to_string().contains("9007199254740991"),
                "the message names the bound: {error}"
            );
        }
        assert!(
            written(usize::MAX).is_err(),
            "usize::MAX does not serialize"
        );
        let end: serde_json::Result<Count> =
            serde_json::from_str(r#"{"value":18446744073709551615}"#);
        assert!(end.is_err(), "u64::MAX does not deserialize");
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
