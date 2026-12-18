//! Kani proofs of the length bound of a sealed body.

use crate::seal_error;

/// The Base58 bound is never below the count, for any count of the width of the target, the largest
/// ones included: a bound that fell below the count would let an oversize body through.
#[kani::proof]
fn the_base58_bound_is_never_below_the_count() {
    let bytes: usize = kani::any();

    assert!(
        seal_error::base58_bound(bytes) >= bytes,
        "the bound of a count is below the count"
    );
    kani::cover!(bytes == usize::MAX, "the largest count is reachable");
}

/// The bound never falls when the count grows, up to 64 KiB.
#[kani::proof]
fn the_base58_bound_grows_with_the_count() {
    let small: usize = kani::any_where(|small: &usize| *small <= 1 << 16);
    let large: usize = kani::any_where(|large: &usize| *large <= 1 << 16);
    kani::assume(small <= large);

    assert!(
        seal_error::base58_bound(small) <= seal_error::base58_bound(large),
        "a longer text never has a lower bound"
    );
    kani::cover!(small < large, "a strictly longer count is reachable");
}

/// The bound equals the exact 138 percent formula up to 64 KiB, far past the wire cap of a message.
#[kani::proof]
fn the_base58_bound_is_the_138_percent_formula_where_it_fits() {
    let bytes: usize = kani::any();
    kani::assume(bytes <= 1 << 16);

    assert_eq!(
        seal_error::base58_bound(bytes),
        bytes * 138 / 100 + 1,
        "the summed form is the product form"
    );
    kani::cover!(bytes > 100, "a count past one hundred is reachable");
}
