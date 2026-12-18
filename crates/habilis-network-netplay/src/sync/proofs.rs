//! Kani proofs of the prediction window.

use crate::frame::Frame;
use crate::sync;

/// The next frame to simulate and the last confirmed one, as the session can have them: the current
/// frame is not negative, and the confirmed frame is `Frame::NULL` or a frame up to the current one.
fn any_position() -> (Frame, Frame) {
    let current: i32 = kani::any_where(|number: &i32| *number >= 0);
    let confirmed: i32 = kani::any_where(|number: &i32| *number >= -1 && *number <= current);
    (Frame::new(current), Frame::new(confirmed))
}

/// The frames ahead are exactly the frames that are simulated and after the confirmed one: the frames
/// numbered between the two, and none when the confirmed frame is the current one.
#[kani::proof]
fn the_frames_ahead_are_the_simulated_frames_after_the_confirmed_one() {
    let (current, confirmed) = any_position();

    let ahead = sync::frames_ahead(current, confirmed);
    let ahead_count = i64::try_from(ahead).expect("a frame count fits an i64");

    let simulated_after = i64::from(current.get()) - i64::from(confirmed.get()) - 1;
    assert_eq!(
        ahead_count,
        simulated_after.max(0),
        "the frames after the confirmed one and before the current one"
    );
    if confirmed == Frame::NULL {
        assert_eq!(
            ahead_count,
            i64::from(current.get()),
            "with nothing confirmed every simulated frame counts"
        );
    }
    kani::cover!(
        confirmed == Frame::NULL && current.get() > 0,
        "nothing confirmed yet"
    );
    kani::cover!(
        confirmed.get() >= 0 && ahead > 0,
        "a confirmed frame and frames after it"
    );
    kani::cover!(
        confirmed == current,
        "everything through the current frame is confirmed"
    );
}

/// A frame may be simulated exactly when it leaves at most `max_prediction` simulated frames
/// unconfirmed. With no prediction a frame runs exactly when it is confirmed; with one, the frame
/// right after a confirmed one runs.
#[kani::proof]
fn a_frame_runs_when_it_leaves_at_most_the_allowed_frames_unconfirmed() {
    let (current, confirmed) = any_position();
    let max_prediction: usize = kani::any_where(|allowed: &usize| *allowed <= 8);

    let runs = sync::may_simulate(current, confirmed, max_prediction);

    // The frames numbered after the confirmed one, up to and including the current one.
    let unconfirmed_after = (i64::from(current.get()) - i64::from(confirmed.get())).max(0);
    assert_eq!(
        runs,
        unconfirmed_after <= i64::try_from(max_prediction).expect("a window fits an i64"),
        "the frame runs when the unconfirmed frames, with it, are within the allowed"
    );
    if max_prediction == 0 {
        assert_eq!(
            runs,
            confirmed == current,
            "lockstep runs a frame only when it is confirmed"
        );
    }
    if max_prediction == 1
        && confirmed.get() >= 0
        && i64::from(current.get()) == i64::from(confirmed.get()) + 1
    {
        assert!(
            runs,
            "one predicted frame is allowed right after a confirmed one"
        );
    }
    kani::cover!(
        runs && max_prediction == 0,
        "lockstep runs a confirmed frame"
    );
    kani::cover!(
        !runs && max_prediction == 0,
        "lockstep waits for an unconfirmed frame"
    );
    kani::cover!(
        runs && max_prediction == 1 && current.get() == 1 && confirmed.get() == 0,
        "one prediction after frame 0"
    );
    kani::cover!(!runs && max_prediction > 0, "the window is full");
}

/// A confirmation never moves the confirmed frame back, never passes the current frame, and is the
/// reported frame when that lies between the two.
#[kani::proof]
fn a_confirmation_moves_forward_and_stops_at_the_current_frame() {
    let (current, confirmed) = any_position();
    let reported: i32 = kani::any();

    let after = sync::confirmed_after(confirmed, Frame::new(reported), current);

    assert!(after >= confirmed, "a confirmation never moves back");
    assert!(
        after <= current,
        "no frame past the current one is confirmed"
    );
    if Frame::new(reported) >= confirmed && Frame::new(reported) <= current {
        assert_eq!(
            after,
            Frame::new(reported),
            "a report between the two is taken"
        );
    }
    kani::cover!(
        Frame::new(reported) > current,
        "a report past the current frame"
    );
    kani::cover!(Frame::new(reported) < confirmed, "an old report");
    kani::cover!(after > confirmed, "the confirmation advances");
}

/// The gate keeps the ring able to roll back: when a frame may be simulated, every frame after the confirmed one and up to
/// the current one has its state in a ring of `max_prediction + 2` cells. A miss can only be at such a frame, since a peer's
/// input through the confirmed frame is all in.
#[kani::proof]
fn a_frame_that_may_be_simulated_leaves_every_unconfirmed_frame_in_the_ring() {
    let (current, confirmed) = any_position();
    let max_prediction: usize = kani::any_where(|window: &usize| *window <= 8);
    kani::assume(sync::may_simulate(current, confirmed, max_prediction));
    let seek_to: i32 =
        kani::any_where(|number: &i32| *number > confirmed.get() && *number <= current.get());

    let saved = sync::target_is_saved(current, Frame::new(seek_to), max_prediction + 2);

    assert!(
        saved,
        "a frame after the confirmed one is saved when the current one may be simulated"
    );
    kani::cover!(
        confirmed == Frame::NULL && current.get() > 0,
        "nothing confirmed"
    );
    kani::cover!(
        confirmed != Frame::NULL && seek_to < current.get(),
        "a miss before the current frame"
    );
}

/// A frame past the window, or one after the current frame, or no frame, has no state to load.
#[kani::proof]
fn a_target_older_than_the_ring_or_after_the_current_frame_is_not_saved() {
    let current: i32 = kani::any_where(|number: &i32| *number >= 0);
    let seek_to: i32 = kani::any();
    let cells: usize = kani::any_where(|cells: &usize| *cells >= 2 && *cells <= 10);

    let saved = sync::target_is_saved(Frame::new(current), Frame::new(seek_to), cells);

    let back = i64::from(current) - i64::from(seek_to);
    assert_eq!(
        saved,
        seek_to != -1 && back >= 0 && back < i64::try_from(cells).expect("small"),
        "saved exactly within the last cells frames, and never the null frame"
    );
    kani::cover!(saved, "a saved target");
    kani::cover!(!saved && back >= 0, "a target older than the ring");
    kani::cover!(!saved && back < 0, "a target after the current frame");
}
