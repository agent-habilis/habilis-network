//! Kani proofs of the value caps.

use crate::slice_store::SliceError;
use crate::value_caps::{ValueCaps, ValueSize};

/// A value passes exactly when it is at or under both caps, and the error names the cap that it is past, bytes first.
#[kani::proof]
fn a_value_passes_exactly_when_it_is_at_or_under_both_caps() {
    let max_bytes: usize = kani::any();
    let max_units: usize = kani::any();
    let bytes: usize = kani::any();
    let units: usize = kani::any();
    let verdict = ValueCaps {
        max_bytes,
        max_units,
    }
    .verdict(ValueSize { bytes, units });
    assert!(
        verdict.is_ok() == (bytes <= max_bytes && units <= max_units),
        "the verdict disagrees with the caps"
    );
    if bytes > max_bytes {
        assert!(
            verdict
                == Err(SliceError::ValueTooLarge {
                    bytes,
                    limit: max_bytes
                }),
            "bytes past the cap are not named first"
        );
    } else if units > max_units {
        assert!(
            verdict
                == Err(SliceError::ValueTooComplex {
                    units,
                    limit: max_units
                }),
            "units past the cap are not named"
        );
    }
    kani::cover!(
        bytes == max_bytes && units == max_units,
        "a value at both caps"
    );
    kani::cover!(
        bytes > max_bytes && units > max_units,
        "a value past both caps"
    );
    kani::cover!(
        bytes <= max_bytes && units > max_units,
        "a value past the unit cap only"
    );
}
