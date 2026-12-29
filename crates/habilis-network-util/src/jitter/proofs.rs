//! Kani proofs of the jitter of a wait, for every draw and every fraction.

use std::time::Duration;

use crate::jitter::{self, JitterFraction, Spread};

/// A fraction in range, for every value of `f64` that is accepted.
fn any_fraction() -> JitterFraction {
    let fraction: f64 = kani::any();
    kani::assume(fraction >= 0.0 && fraction <= 1.0);
    JitterFraction::new(fraction)
}

/// The contract of `new`: each fraction outside the range, and one that is not a number, always panics, and no other
/// one does. What it makes is in the range.
#[kani::proof_for_contract(JitterFraction::new)]
fn a_fraction_panics_exactly_outside_its_range() {
    let fraction: f64 = kani::any();

    let made = JitterFraction::new(fraction);

    kani::cover!(made.get() == 0.0, "the least fraction");
    kani::cover!(made.get() == 1.0, "the greatest fraction");
}

/// Whatever the draw (a number that is not one and the infinite ones included), a spread is a number in
/// `-1.0..=1.0`, and the factor of every fraction is a number from zero to two: `Duration::mul_f64` and the
/// conversion of seconds panic on a factor that is not a number or is negative.
#[kani::proof]
fn the_factor_is_a_number_between_zero_and_two_for_every_draw() {
    let draw: f64 = kani::any();
    let fraction = any_fraction();

    let spread = Spread::new(draw);
    let factor = jitter::jitter_factor(fraction, spread);

    assert!(
        !spread.get().is_nan() && (-1.0..=1.0).contains(&spread.get()),
        "a spread is a number inside its range"
    );
    assert!(
        !factor.is_nan() && (0.0..=2.0).contains(&factor),
        "a factor outside 0..=2, or not a number, would panic a conversion into a duration"
    );
    kani::cover!(draw.is_nan(), "a draw that is not a number");
    kani::cover!(draw.is_infinite(), "an infinite draw");
    kani::cover!(factor == 0.0, "the shortest wait: nothing");
    kani::cover!(factor == 2.0, "the longest wait: twice the base");
}

/// A wait of a bounded base never panics and is at most twice the base, or the longest wait.
#[kani::proof]
fn a_jittered_wait_is_between_nothing_and_twice_the_base() {
    let seconds: u16 = kani::any();
    let base = Duration::from_secs(u64::from(seconds));
    let draw: f64 = kani::any();

    let wait = jitter::jittered(base, any_fraction(), Spread::new(draw));

    assert!(
        wait <= base * 2 + Duration::from_millis(1),
        "a wait is no more than twice the base, a rounding of a nanosecond aside"
    );
    kani::cover!(wait > base, "a wait above the base");
    kani::cover!(wait < base, "a wait below the base");
}
