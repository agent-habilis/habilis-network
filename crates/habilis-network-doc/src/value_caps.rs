//! The caps of one value of a slice, and the verdict of a value against them.

use habilis_network_util::consts::MAX_MESSAGE_SIZE;
use habilis_network_util::tuning;

use crate::slice_store::SliceError;

/// A frame is at most `MAX_MESSAGE_SIZE` bytes and a unit takes one byte at least, so the units of an inline value
/// stay below the unit cap and a receiver checks an inline value by its bytes alone.
const MESSAGE_UNITS_BELOW_CAP: () = assert!(
    MAX_MESSAGE_SIZE <= tuning::SLICE_VALUE_UNITS_MAX,
    "a frame can carry more units than the unit cap"
);

/// The most bytes and the most structure units that the value of one slice can take.
///
/// The writer checks a value against it before any chunk is made, and the receiver checks a pointer against it before
/// any chunk is fetched, so every member gives the same verdict for one value.
///
/// # Examples
///
/// A value at a cap passes, and a value past it does not.
///
/// ```
/// use habilis_network_doc::{SliceError, ValueCaps};
///
/// let caps = ValueCaps::new(64, 8);
/// assert!(caps.verdict(64, 8).is_ok());
/// assert_eq!(caps.verdict(65, 0), Err(SliceError::ValueTooLarge { bytes: 65, limit: 64 }));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ValueCaps {
    max_bytes: usize,
    max_units: usize,
}

impl ValueCaps {
    /// The caps of `max_bytes` bytes and `max_units` structure units.
    #[must_use]
    pub fn new(max_bytes: usize, max_units: usize) -> Self {
        let () = MESSAGE_UNITS_BELOW_CAP;
        Self {
            max_bytes,
            max_units,
        }
    }

    /// Whether a value of `bytes` bytes and `units` units fits: bytes are checked first, and a value at a cap passes.
    ///
    /// # Errors
    ///
    /// `ValueTooLarge` for more bytes than the cap, and `ValueTooComplex` for more units.
    pub fn verdict(self, bytes: usize, units: usize) -> Result<(), SliceError> {
        if bytes > self.max_bytes {
            return Err(SliceError::ValueTooLarge {
                bytes,
                limit: self.max_bytes,
            });
        }
        if units > self.max_units {
            return Err(SliceError::ValueTooComplex {
                units,
                limit: self.max_units,
            });
        }
        Ok(())
    }
}

#[cfg(kani)]
mod proofs;
