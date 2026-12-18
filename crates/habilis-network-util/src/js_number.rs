//! Integers that a `JavaScript` number holds exactly, as types.
//!
//! `JSON.parse` reads every number as a 64-bit float, so an integer above 2^53 - 1 loses its low bits in a browser or Bun peer. A
//! value that leaves Rust as JSON, on the wire or in the API, is a [`JsUint`] or a [`JsInt`]: neither can hold more than
//! [`MAX_SAFE_INTEGER`], so no field can carry such an integer by mistake. A counter saturates or stops at the bound, a hash that
//! names something is masked to it, and a reader refuses a value above it.
//!
//! ```
//! use habilis_network_util::js_number::{JsUint, MAX_SAFE_INTEGER};
//!
//! assert_eq!(JsUint::new(7).map(JsUint::get), Some(7));
//! assert_eq!(JsUint::new(MAX_SAFE_INTEGER + 1), None);
//! assert_eq!(JsUint::saturating(u64::MAX).get(), MAX_SAFE_INTEGER);
//! ```

mod js_int;
mod js_range_error;
mod js_uint;

/// The largest integer that a `JavaScript` number holds exactly: 2^53 - 1, `Number.MAX_SAFE_INTEGER`.
///
/// Above it two integers can read as the same number, so a JSON integer of the wire or of the API is at most this value.
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub use js_int::JsInt;
pub use js_range_error::JsRangeError;
pub use js_uint::JsUint;
