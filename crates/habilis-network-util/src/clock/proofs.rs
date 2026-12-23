//! Kani proofs of the clock helpers.

use std::time::Duration;

use crate::clock;

/// The milliseconds are the exact count rounded down, and the largest `u64` when the count does not
/// fit, for every span.
#[kani::proof]
fn the_millisecond_count_is_exact_and_saturates() {
    let secs: u64 = kani::any();
    let nanos: u32 = kani::any_where(|nanos: &u32| *nanos < 1_000_000_000);
    let duration = Duration::new(secs, nanos);

    let millis = clock::millis_saturating(duration);

    let exact = u128::from(secs) * 1000 + u128::from(nanos / 1_000_000);
    assert_eq!(
        u128::from(millis),
        exact.min(u128::from(u64::MAX)),
        "the count is the exact one, clamped at the top of u64"
    );
    kani::cover!(exact > u128::from(u64::MAX), "a huge span saturates");
    kani::cover!(
        exact <= u128::from(u64::MAX) && secs > 0,
        "a normal span is exact"
    );
}
