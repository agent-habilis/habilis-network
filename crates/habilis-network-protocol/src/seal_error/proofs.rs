//! Kani proofs of the length of a Base64 text, which the bound of a sealed body adds up.

use crate::base64url;

/// The length is never below the count, for any count of the width of the target, the largest
/// ones included: a bound that fell below the count would let an oversize body through.
#[kani::proof]
fn the_base64_length_is_never_below_the_count() {
    let bytes: usize = kani::any();

    assert!(
        base64url::encoded_len(bytes) >= bytes,
        "the length of a count is below the count"
    );
    kani::cover!(bytes == usize::MAX, "the largest count is reachable");
}

/// The length never falls when the count grows, up to 64 KiB.
#[kani::proof]
fn the_base64_length_grows_with_the_count() {
    let small: usize = kani::any_where(|small: &usize| *small <= 1 << 16);
    let large: usize = kani::any_where(|large: &usize| *large <= 1 << 16);
    kani::assume(small <= large);

    assert!(
        base64url::encoded_len(small) <= base64url::encoded_len(large),
        "a longer text never has a lower length"
    );
    kani::cover!(small < large, "a strictly longer count is reachable");
}

/// The length equals 4 thirds of the count, rounded up, up to 64 KiB, far past the wire cap of a
/// message.
#[kani::proof]
fn the_base64_length_is_4_thirds_of_the_count_rounded_up() {
    let bytes: usize = kani::any();
    kani::assume(bytes <= 1 << 16);

    assert_eq!(
        base64url::encoded_len(bytes),
        (bytes * 4).div_ceil(3),
        "the summed form is the product form"
    );
    kani::cover!(bytes > 100, "a count past one hundred is reachable");
}
