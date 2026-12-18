//! Kani proofs of the wall-clock resume of a heal tick.

use std::time::Duration;

use crate::daemon::heal;

/// A symbolic span.
fn any_span() -> Duration {
    let seconds: u64 = kani::any();
    let nanoseconds: u32 = kani::any();
    kani::assume(nanoseconds < 1_000_000_000);
    Duration::new(seconds, nanoseconds)
}

/// A wall clock that did not move further than the monotonic clock is never a resume, and a wall clock that moved
/// ahead by more than the threshold is one: the suspend that the monotonic clock cannot see.
#[kani::proof]
fn a_resume_needs_the_wall_clock_ahead_of_the_monotonic_one_by_more_than_the_threshold() {
    let wall = any_span();
    let mono = any_span();
    let threshold = any_span();

    let resume = heal::is_wall_resume(wall, mono, threshold);

    if wall <= mono {
        assert!(
            !resume,
            "a wall clock that did not pass the monotonic one is no suspend"
        );
    }
    if let Some(limit) = mono.checked_add(threshold) {
        assert_eq!(
            resume,
            wall > limit,
            "a resume is a wall clock past the monotonic one plus the threshold"
        );
    }
    kani::cover!(resume, "a suspend");
    kani::cover!(wall > mono && !resume, "a gap within the threshold");
}
