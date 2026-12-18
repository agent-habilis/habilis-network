//! The refusal of an integer that a `JavaScript` number does not hold exactly.

use std::{error, fmt};

use super::MAX_SAFE_INTEGER;

/// An integer whose magnitude is above [`MAX_SAFE_INTEGER`], refused by [`super::JsUint`] or [`super::JsInt`].
///
/// ```
/// use habilis_network_util::js_number::{JsRangeError, JsUint};
///
/// let refused: Result<JsUint, JsRangeError> = JsUint::try_from(u64::MAX);
/// assert!(refused.is_err());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct JsRangeError {
    /// The refused value, widened so that one type holds both a `u64` and an `i64`.
    value: i128,
}

impl JsRangeError {
    /// The refusal of `value`.
    pub(crate) fn new(value: i128) -> Self {
        Self { value }
    }
}

impl fmt::Display for JsRangeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} is outside the integers that JavaScript holds exactly, -{MAX_SAFE_INTEGER}..={MAX_SAFE_INTEGER}",
            self.value
        )
    }
}

impl error::Error for JsRangeError {}
