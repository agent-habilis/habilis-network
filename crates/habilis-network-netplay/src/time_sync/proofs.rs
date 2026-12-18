//! Kani proofs of the pace correction.

use crate::frame::Frame;
use std::array;

use crate::time_sync;

/// The advantage of two frames is the exact span, for every pair, the extremes included.
#[kani::proof]
fn the_advantage_of_two_frames_is_their_span_without_overflow() {
    let current: i32 = kani::any();
    let received: i32 = kani::any();

    let advantage = time_sync::frame_advantage(Frame::new(current), Frame::new(received));

    assert_eq!(
        i64::from(advantage),
        (i64::from(current) - i64::from(received)).clamp(i64::from(i32::MIN), i64::from(i32::MAX)),
        "the advantage is the exact span, stopping at the ends of the range"
    );
    kani::cover!(
        current == i32::MAX && received == -1,
        "the largest frame against no frame"
    );
    kani::cover!(advantage < 0, "behind the peer");
}

/// The total of a window of any advantages fits in an `i64` with room to spare, for every sample.
#[kani::proof]
#[kani::unwind(42)]
fn a_window_total_cannot_overflow() {
    let samples: [i32; time_sync::WINDOW] = array::from_fn(|_| kani::any());

    let total = time_sync::sum(&samples);

    let bound = i64::from(i32::MAX) * 40 + 40;
    assert!(
        total >= -bound && total <= bound,
        "a window of 40 samples stays within forty times the largest sample"
    );
    kani::cover!(total > i64::from(i32::MAX), "a total past one sample");
    kani::cover!(
        total < i64::from(i32::MIN),
        "a negative total past one sample"
    );
}

/// The skip is between zero and the most that is allowed, for any pair of window totals, and two peers
/// that measure the same pair from opposite sides never both yield.
#[kani::proof]
fn the_skip_is_bounded_and_two_peers_never_both_yield() {
    let bound = i64::from(i32::MAX) * 40 + 40;
    let mine: i64 = kani::any_where(|total: &i64| *total >= -bound && *total <= bound);
    let theirs: i64 = kani::any_where(|total: &i64| *total >= -bound && *total <= bound);

    let my_skip = time_sync::skip_for(mine, theirs);
    let their_skip = time_sync::skip_for(theirs, mine);

    assert!(
        my_skip <= time_sync::MAX_SKIP,
        "a skip is at most the maximum"
    );
    assert!(
        their_skip <= time_sync::MAX_SKIP,
        "a skip is at most the maximum"
    );
    assert!(
        my_skip == 0 || their_skip == 0,
        "two peers never both yield, or neither would gain"
    );
    kani::cover!(my_skip == time_sync::MAX_SKIP, "the largest skip");
    kani::cover!(
        my_skip > 0 && my_skip < time_sync::MAX_SKIP,
        "a partial skip"
    );
    kani::cover!(my_skip == 0 && their_skip == 0, "neither yields");
}
