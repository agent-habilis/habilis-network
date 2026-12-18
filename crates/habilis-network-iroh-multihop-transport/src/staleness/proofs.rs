//! Kani proofs of the boundary of the max age, for every age and every max age.

use std::time::Duration;

use crate::staleness::Staleness;

/// A symbolic span.
fn any_span() -> Duration {
    let seconds: u64 = kani::any();
    let nanoseconds: u32 = kani::any();
    kani::assume(nanoseconds < 1_000_000_000);
    Duration::new(seconds, nanoseconds)
}

/// The age of the max age is fresh, one nanosecond more is stale, and an age that is stale stays stale as it
/// grows: a vector and a tombstone cross the same boundary at the same moment, and never come back.
#[kani::proof]
fn the_max_age_is_the_last_fresh_age_and_staleness_never_reverts() {
    let max_age = any_span();
    let age = any_span();
    let older = any_span();
    kani::assume(older >= age);

    assert_eq!(
        Staleness::of(max_age, max_age),
        Staleness::Fresh,
        "an age equal to the max age is still fresh"
    );
    if let Some(past) = max_age.checked_add(Duration::from_nanos(1)) {
        assert_eq!(
            Staleness::of(past, max_age),
            Staleness::Stale,
            "one nanosecond past the max age is stale"
        );
    }
    if Staleness::of(age, max_age) == Staleness::Stale {
        assert_eq!(
            Staleness::of(older, max_age),
            Staleness::Stale,
            "a stale age stays stale as it grows"
        );
    }
    kani::cover!(
        Staleness::of(age, max_age) == Staleness::Stale,
        "a stale age"
    );
    kani::cover!(
        Staleness::of(age, max_age) == Staleness::Fresh && age < max_age,
        "a fresh age under the max"
    );
}
