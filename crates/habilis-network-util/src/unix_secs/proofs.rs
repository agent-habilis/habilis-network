//! Kani proofs of the unix-seconds arithmetic.

use std::time::Duration;

use crate::unix_secs::UnixSecs;

/// Adding a span never moves a point back, and subtracting never moves it forward. Both stop at the
/// ends of the range instead of wrapping.
#[kani::proof]
fn adding_and_subtracting_a_span_saturate_at_the_ends_of_the_range() {
    let count: i64 = kani::any();
    let span_secs: u64 = kani::any();
    let span = Duration::from_secs(span_secs);
    let point = UnixSecs::from_secs(count);

    let later = point + span;
    let earlier = point - span;

    assert!(later >= point, "a sum never wraps to an earlier point");
    assert!(
        earlier <= point,
        "a difference never wraps to a later point"
    );
    let exact = i128::from(count) + i128::from(span_secs);
    assert_eq!(
        i128::from(later.as_secs()),
        exact.min(i128::from(i64::MAX)),
        "the sum is exact until the top of the range"
    );
    let exact_before = i128::from(count) - i128::from(span_secs);
    assert_eq!(
        i128::from(earlier.as_secs()),
        exact_before.max(i128::from(i64::MIN)),
        "the difference is exact until the bottom of the range"
    );
    kani::cover!(
        later == UnixSecs::MAX && count < i64::MAX,
        "a sum saturates"
    );
    kani::cover!(
        earlier.as_secs() == i64::MIN && count > i64::MIN,
        "a difference saturates"
    );
}

/// The span between two points is exact when it is not negative, and zero otherwise, so a clock set
/// back gives no panic and no negative span.
#[kani::proof]
fn the_span_between_two_points_is_exact_or_zero() {
    let later_count: i64 = kani::any();
    let earlier_count: i64 = kani::any();

    let span = UnixSecs::from_secs(later_count).since(UnixSecs::from_secs(earlier_count));

    let exact = i128::from(later_count) - i128::from(earlier_count);
    assert_eq!(
        i128::from(span.as_secs()),
        exact.max(0),
        "the span is the exact gap, or zero when the clock went back"
    );
    assert_eq!(
        span.subsec_nanos(),
        0,
        "a span of whole seconds has no fraction"
    );
    kani::cover!(later_count < earlier_count, "a clock set back");
    kani::cover!(later_count > earlier_count, "a clock that moved on");
}

/// A deadline is the first whole second at or after the exact time, for every span since the epoch.
#[kani::proof]
fn a_deadline_is_the_first_whole_second_at_or_after_the_exact_time() {
    let secs: u64 = kani::any();
    let nanos: u32 = kani::any_where(|nanos: &u32| *nanos < 1_000_000_000);
    let since_epoch = Duration::new(secs, nanos);

    let deadline = UnixSecs::first_second_at_or_after(since_epoch);

    let deadline_secs =
        u64::try_from(deadline.as_secs()).expect("a deadline is not before the epoch");
    if secs < i64::MAX.unsigned_abs() {
        assert!(
            Duration::from_secs(deadline_secs) >= since_epoch,
            "the deadline is not before the time"
        );
        assert!(
            deadline_secs == 0 || Duration::from_secs(deadline_secs - 1) < since_epoch,
            "no earlier whole second is at or after the time"
        );
    } else {
        assert_eq!(
            deadline.as_secs(),
            i64::MAX,
            "a time at the top of the range stops at the top of it"
        );
    }
    kani::cover!(nanos > 0 && secs < 100, "a fraction rounds up");
    kani::cover!(nanos == 0, "a whole second stays");
}

/// A point survives its eight little-endian bytes.
#[kani::proof]
fn a_point_survives_its_bytes() {
    let count: i64 = kani::any();
    let point = UnixSecs::from_secs(count);

    assert_eq!(
        UnixSecs::from_bytes(point.to_le_bytes()),
        point,
        "the wire form loses nothing"
    );
    kani::cover!(count < 0, "a point before the epoch");
    kani::cover!(count > 0, "a point after the epoch");
}
