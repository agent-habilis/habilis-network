//! An unsigned integer that a `JavaScript` number holds exactly: `0..=2^53 - 1`.

use std::fmt;

use serde::de::{Deserialize, Deserializer, Error as DeError};
use serde::ser::{Serialize, Serializer};

use super::{JsRangeError, MAX_SAFE_INTEGER};

/// An unsigned integer of at most [`MAX_SAFE_INTEGER`]: a counter, a version, a size or a hash that leaves Rust as JSON.
///
/// It can only be built through a constructor that says what happens at the bound: [`Self::new`] and `TryFrom` refuse a value
/// above it, [`Self::saturating`] stops a counter there, and [`Self::masked`] keeps the low 53 bits of a hash. It writes as a
/// JSON integer, and a reader refuses one above the bound, a negative one or a float.
///
/// ```
/// use habilis_network_util::js_number::{JsUint, MAX_SAFE_INTEGER};
///
/// let version = JsUint::new(41).and_then(|version| version.checked_add(1));
/// assert_eq!(version.map(JsUint::get), Some(42));
/// assert_eq!(JsUint::MAX.checked_add(1), None);
/// assert_eq!(JsUint::masked(u64::MAX).get(), MAX_SAFE_INTEGER);
///
/// let text = serde_json::to_string(&JsUint::MAX).unwrap_or_default();
/// assert_eq!(text, "9007199254740991");
/// let past: Result<JsUint, serde_json::Error> = serde_json::from_str("9007199254740992");
/// assert!(past.is_err());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct JsUint(u64);

impl JsUint {
    /// Zero: the first version, or a count of nothing.
    pub const ZERO: Self = Self(0);
    /// The largest value: [`MAX_SAFE_INTEGER`].
    pub const MAX: Self = Self(MAX_SAFE_INTEGER);

    /// `value`, or `None` when it is above [`MAX_SAFE_INTEGER`].
    #[must_use]
    pub fn new(value: u64) -> Option<Self> {
        if value <= MAX_SAFE_INTEGER {
            Some(Self(value))
        } else {
            None
        }
    }

    /// `value`, or [`Self::MAX`] when it is larger: a counter that stops at the bound.
    #[must_use]
    pub fn saturating(value: u64) -> Self {
        if value <= MAX_SAFE_INTEGER {
            Self(value)
        } else {
            Self::MAX
        }
    }

    /// The low 53 bits of `value`: a hash that names something, which no counter compares.
    #[must_use]
    pub fn masked(value: u64) -> Self {
        Self(value & MAX_SAFE_INTEGER)
    }

    /// `value`, or `None` when it is above [`MAX_SAFE_INTEGER`] or does not fit a `u64`.
    #[must_use]
    pub fn from_usize(value: usize) -> Option<Self> {
        u64::try_from(value).ok().and_then(Self::new)
    }

    /// `value`, or [`Self::MAX`] when it is larger: a count of the API that stops at the bound.
    #[must_use]
    pub fn saturating_usize(value: usize) -> Self {
        u64::try_from(value).map_or(Self::MAX, Self::saturating)
    }

    /// The `u64` inside, for arithmetic or a codec that is not JSON.
    #[must_use]
    pub fn get(self) -> u64 {
        self.0
    }

    /// The value as a `usize`, or `None` on a target where it does not fit (a 32-bit target, above 2^32 - 1).
    #[must_use]
    pub fn to_usize(self) -> Option<usize> {
        usize::try_from(self.0).ok()
    }

    /// `self + addend`, or `None` past [`MAX_SAFE_INTEGER`]: the next version, which stops at the bound.
    #[must_use]
    pub fn checked_add(self, addend: u64) -> Option<Self> {
        self.0.checked_add(addend).and_then(Self::new)
    }

    /// `self + addend`, or [`Self::MAX`] past it.
    #[must_use]
    pub fn saturating_add(self, addend: u64) -> Self {
        Self::saturating(self.0.saturating_add(addend))
    }
}

impl From<u32> for JsUint {
    fn from(value: u32) -> Self {
        Self(u64::from(value))
    }
}

impl TryFrom<u64> for JsUint {
    type Error = JsRangeError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::new(value).ok_or_else(|| JsRangeError::new(i128::from(value)))
    }
}

impl From<JsUint> for u64 {
    fn from(value: JsUint) -> Self {
        value.0
    }
}

impl fmt::Display for JsUint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

/// Hexadecimal, as [`u64`] writes it: a checksum or a hash reads best in hex (`{:x}`, `{:#x}`).
impl fmt::LowerHex for JsUint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::LowerHex::fmt(&self.0, formatter)
    }
}

/// Hexadecimal in capitals, as [`u64`] writes it (`{:X}`).
impl fmt::UpperHex for JsUint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::UpperHex::fmt(&self.0, formatter)
    }
}

impl Serialize for JsUint {
    fn serialize<Output: Serializer>(
        &self,
        serializer: Output,
    ) -> Result<Output::Ok, Output::Error> {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for JsUint {
    fn deserialize<Input: Deserializer<'de>>(deserializer: Input) -> Result<Self, Input::Error> {
        let value = u64::deserialize(deserializer)?;
        Self::try_from(value).map_err(Input::Error::custom)
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{JsUint, MAX_SAFE_INTEGER};

    #[test]
    fn the_bound_writes_and_reads_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let text = serde_json::to_string(&JsUint::MAX).unwrap_or_default();
        assert_eq!(
            text, "9007199254740991",
            "the bound is a plain JSON integer"
        );
        let read: Result<JsUint, serde_json::Error> = serde_json::from_str(&text);
        assert_eq!(read.ok(), Some(JsUint::MAX), "and reads back as itself");
    }

    #[test]
    fn a_reader_refuses_past_the_bound_a_negative_and_a_float() {
        let _guard = ::habilis_network_test_tracing::init();
        for text in [
            "9007199254740992",
            "18446744073709551615",
            "-1",
            "1.0",
            "1e3",
        ] {
            let read: Result<JsUint, serde_json::Error> = serde_json::from_str(text);
            assert!(
                read.is_err(),
                "{text} is not an integer that a JavaScript number holds"
            );
        }
    }

    #[test]
    fn hex_reads_as_the_integer_does() {
        let _guard = ::habilis_network_test_tracing::init();
        let value = JsUint::masked(0xdead_beef);
        assert_eq!(
            format!("{value:#x}"),
            "0xdeadbeef",
            "lower hex with its prefix"
        );
        assert_eq!(format!("{value:X}"), "DEADBEEF", "upper hex");
    }

    #[test]
    fn the_constructors_say_what_happens_at_the_bound() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            JsUint::new(MAX_SAFE_INTEGER),
            Some(JsUint::MAX),
            "the bound is a value"
        );
        assert_eq!(
            JsUint::new(MAX_SAFE_INTEGER + 1),
            None,
            "one past it is refused"
        );
        assert_eq!(
            JsUint::saturating(u64::MAX),
            JsUint::MAX,
            "a counter stops at the bound"
        );
        assert_eq!(
            JsUint::masked(1_u64 << 53).get(),
            0,
            "a hash keeps its low 53 bits"
        );
        assert_eq!(
            JsUint::saturating_usize(usize::MAX),
            JsUint::MAX,
            "a count of the API stops at the bound"
        );
        assert_eq!(
            JsUint::MAX.saturating_add(1),
            JsUint::MAX,
            "the sum stops at the bound"
        );
    }
}
