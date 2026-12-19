//! A signed integer that a `JavaScript` number holds exactly: `-(2^53 - 1)..=2^53 - 1`.

use std::fmt;

use serde::de::{Deserialize, Deserializer, Error as DeError};
use serde::ser::{Serialize, Serializer};

use super::JsRangeError;

/// The bound as an `i64`: 2^53 - 1 fits, so no conversion can fail.
const BOUND: i64 = 9_007_199_254_740_991;

/// A signed integer whose magnitude is at most [`super::MAX_SAFE_INTEGER`]: a timestamp that leaves Rust as JSON.
///
/// [`Self::new`] and `TryFrom` refuse a value past the bound, and [`Self::saturating`] clamps one to it. It writes as a JSON
/// integer, and a reader refuses one past the bound or a float.
///
/// ```
/// use habilis_network_util::js_number::JsInt;
///
/// assert_eq!(JsInt::new(-5).map(JsInt::get), Some(-5));
/// assert_eq!(JsInt::new(i64::MIN), None);
/// assert_eq!(JsInt::saturating(i64::MAX), JsInt::MAX);
///
/// let past: Result<JsInt, serde_json::Error> = serde_json::from_str("-9007199254740992");
/// assert!(past.is_err());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct JsInt(i64);

impl JsInt {
    /// Zero: the epoch, for a timestamp.
    pub const ZERO: Self = Self(0);
    /// The largest value: [`super::MAX_SAFE_INTEGER`].
    pub const MAX: Self = Self(BOUND);
    /// The smallest value: the negative of [`super::MAX_SAFE_INTEGER`].
    pub const MIN: Self = Self(-BOUND);

    /// `value`, or `None` when its magnitude is above [`super::MAX_SAFE_INTEGER`].
    #[must_use]
    pub fn new(value: i64) -> Option<Self> {
        if (-BOUND..=BOUND).contains(&value) {
            Some(Self(value))
        } else {
            None
        }
    }

    /// `value`, or the nearer of [`Self::MIN`] and [`Self::MAX`] when it is past them.
    #[must_use]
    pub fn saturating(value: i64) -> Self {
        if value > BOUND {
            Self::MAX
        } else if value < -BOUND {
            Self::MIN
        } else {
            Self(value)
        }
    }

    /// The `i64` inside, for arithmetic or a codec that is not JSON.
    #[must_use]
    pub fn get(self) -> i64 {
        self.0
    }
}

impl From<i32> for JsInt {
    fn from(value: i32) -> Self {
        Self(i64::from(value))
    }
}

impl TryFrom<i64> for JsInt {
    type Error = JsRangeError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        Self::new(value).ok_or_else(|| JsRangeError::new(i128::from(value)))
    }
}

impl From<JsInt> for i64 {
    fn from(value: JsInt) -> Self {
        value.0
    }
}

impl fmt::Display for JsInt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

impl Serialize for JsInt {
    fn serialize<Output: Serializer>(
        &self,
        serializer: Output,
    ) -> Result<Output::Ok, Output::Error> {
        serializer.serialize_i64(self.0)
    }
}

impl<'de> Deserialize<'de> for JsInt {
    fn deserialize<Input: Deserializer<'de>>(deserializer: Input) -> Result<Self, Input::Error> {
        let value = i64::deserialize(deserializer)?;
        Self::try_from(value).map_err(Input::Error::custom)
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{BOUND, JsInt};
    use crate::js_number::MAX_SAFE_INTEGER;

    #[test]
    fn the_bound_matches_the_unsigned_one() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            u64::try_from(BOUND).ok(),
            Some(MAX_SAFE_INTEGER),
            "one bound for both types"
        );
    }

    #[test]
    fn both_ends_write_and_read_back() {
        let _guard = ::habilis_network_test_tracing::init();
        for value in [JsInt::MIN, JsInt::ZERO, JsInt::MAX] {
            let text = serde_json::to_string(&value).unwrap_or_default();
            let read: Result<JsInt, serde_json::Error> = serde_json::from_str(&text);
            assert_eq!(read.ok(), Some(value), "{text} reads back as itself");
        }
    }

    #[test]
    fn a_reader_refuses_past_either_end_and_a_float() {
        let _guard = ::habilis_network_test_tracing::init();
        for text in [
            "9007199254740992",
            "-9007199254740992",
            "9223372036854775807",
            "1.5",
        ] {
            let read: Result<JsInt, serde_json::Error> = serde_json::from_str(text);
            assert!(
                read.is_err(),
                "{text} is not an integer that a JavaScript number holds"
            );
        }
    }

    #[test]
    fn saturating_clamps_to_the_nearer_end() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(JsInt::saturating(i64::MAX), JsInt::MAX, "the top");
        assert_eq!(JsInt::saturating(i64::MIN), JsInt::MIN, "the bottom");
        assert_eq!(JsInt::saturating(-3).get(), -3, "a value inside");
    }
}
