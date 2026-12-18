//! The caps of one value of a slice, and the verdict of a value against them.

use habilis_network_util::consts::MAX_MESSAGE_SIZE;
use habilis_network_util::tuning;

use crate::slice_store::SliceError;

/// `Message::serialize` refuses a frame of more than `MAX_MESSAGE_SIZE` bytes, and a unit takes one byte at least, so the
/// units of an inline value stay below the unit cap and a receiver checks an inline value by its bytes alone.
const _: () = assert!(
    MAX_MESSAGE_SIZE <= tuning::SLICE_VALUE_UNITS_MAX,
    "a frame can carry more units than the unit cap"
);

/// The bytes and the structure units of a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ValueSize {
    /// The bytes of the encoded value.
    pub(crate) bytes: usize,
    /// The structure units of the encoded value.
    pub(crate) units: usize,
}

/// The most bytes and the most structure units that the value of one slice can take.
///
/// The writer checks a value against it before any chunk is made, and the receiver checks a pointer against it before
/// any chunk is fetched, so every member gives the same verdict for one value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ValueCaps {
    /// The most bytes.
    pub(crate) max_bytes: usize,
    /// The most structure units.
    pub(crate) max_units: usize,
}

impl ValueCaps {
    /// Whether a value of `size` fits: bytes are checked first, and a value at a cap passes.
    ///
    /// # Errors
    ///
    /// `ValueTooLarge` for more bytes than the cap, and `ValueTooComplex` for more units.
    pub(crate) fn verdict(self, size: ValueSize) -> Result<(), SliceError> {
        if size.bytes > self.max_bytes {
            return Err(SliceError::ValueTooLarge {
                bytes: size.bytes,
                limit: self.max_bytes,
            });
        }
        if size.units > self.max_units {
            return Err(SliceError::ValueTooComplex {
                units: size.units,
                limit: self.max_units,
            });
        }
        Ok(())
    }
}

#[cfg(kani)]
mod proofs;
