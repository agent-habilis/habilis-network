//! Kani proofs of the framing of a cell.

use crate::cell;

/// A prefix announces a length, and the length is accepted exactly when it is within the bound: no cast wraps it, and
/// nothing is allocated for a length past the bound.
#[kani::proof]
fn a_length_prefix_is_accepted_exactly_within_the_bound() {
    let prefix: [u8; 4] = [kani::any(), kani::any(), kani::any(), kani::any()];
    let announced = u32::from_be_bytes(prefix);

    let framed = cell::frame_len(prefix);

    match framed {
        Ok(len) => {
            assert_eq!(
                u64::try_from(len).expect("a length fits a u64"),
                u64::from(announced),
                "the length is the one announced"
            );
            assert!(
                len <= cell::MAX_CELL_BYTES,
                "an accepted length is within the bound"
            );
        }
        Err(_) => assert!(
            u64::from(announced)
                > u64::try_from(cell::MAX_CELL_BYTES).expect("the bound fits a u64"),
            "a length is refused only past the bound"
        ),
    }
    kani::cover!(framed.is_ok(), "a length that is accepted");
    kani::cover!(framed.is_err(), "a length past the bound");
}
