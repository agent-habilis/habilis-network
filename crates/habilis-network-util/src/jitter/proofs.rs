//! Kani proofs of the jitter of a wait, for every draw and every fraction.

use crate::jitter;

/// The factor is a number from zero to two for every spread and every fraction, the values that are not a
/// number and the infinite ones included: `mul_f64` panics on a factor that is not a number or is negative.
#[kani::proof]
fn the_factor_is_a_number_between_zero_and_two_for_every_draw() {
    let fraction: f64 = kani::any();
    let spread: f64 = kani::any();

    let factor = jitter::jitter_factor(fraction, spread);

    assert!(
        !factor.is_nan() && (0.0..=2.0).contains(&factor),
        "a factor outside 0..=2, or not a number, would panic a conversion into a duration"
    );
    kani::cover!(spread.is_nan(), "a draw that is not a number");
    kani::cover!(spread.is_infinite() && fraction == 0.5, "an infinite draw");
    kani::cover!(
        !fraction.is_nan() && fraction > 1.0 && spread == 1.0,
        "a fraction above one is taken at one"
    );
}
