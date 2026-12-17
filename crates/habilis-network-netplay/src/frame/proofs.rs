//! Kani proofs of the frame arithmetic.

use crate::frame::Frame;

/// Adding a count and subtracting a count or a frame never overflow, for every number: the result is
/// the exact one where it fits, and the nearest end of the range where it does not.
#[kani::proof]
fn frame_arithmetic_is_exact_or_stops_at_the_ends_of_the_range() {
    let number: i32 = kani::any();
    let other: i32 = kani::any();
    let count: i32 = kani::any();
    let frame = Frame::new(number);

    let later = frame + count;
    let earlier = frame - count;
    let span = frame - Frame::new(other);
    let mut stepped = frame;
    stepped += count;

    assert_eq!(
        i64::from(later.get()),
        (i64::from(number) + i64::from(count)).clamp(i64::from(i32::MIN), i64::from(i32::MAX)),
        "a sum is exact until the top of the range"
    );
    assert_eq!(
        i64::from(earlier.get()),
        (i64::from(number) - i64::from(count)).clamp(i64::from(i32::MIN), i64::from(i32::MAX)),
        "a difference is exact until the bottom of the range"
    );
    assert_eq!(
        i64::from(span),
        (i64::from(number) - i64::from(other)).clamp(i64::from(i32::MIN), i64::from(i32::MAX)),
        "a span between frames is exact until the end of the range"
    );
    assert_eq!(stepped, later, "adding in place is adding");
    kani::cover!(
        later == Frame::MAX && count > 0,
        "a sum stops at the last frame"
    );
    kani::cover!(span == i32::MAX, "the span from no frame to the last frame");
    kani::cover!(
        count > 0 && i64::from(later.get()) == i64::from(number) + i64::from(count),
        "an ordinary step"
    );
}
