//! Kani proofs of the run of live frames, for every stamp over `i64` and every wait.

use std::time::Duration;

use crate::lifecycle::membership_update::{STEP_BACK_FRAMES, step_back_spacing, step_back_window};
use crate::lifecycle::run_step::RunStep;

/// A symbolic span.
fn any_span() -> Duration {
    let seconds: u64 = kani::any();
    let nanoseconds: u32 = kani::any();
    kani::assume(nanoseconds < 1_000_000_000);
    Duration::new(seconds, nanoseconds)
}

/// For every pair of stamps over the whole of `i64` and every wait, the step is one of the three and nothing
/// overflows. A frame that waits past the window breaks the run, a frame that comes before the spacing leaves it,
/// and a stamp that goes back breaks it, however far.
#[kani::proof]
fn a_step_is_total_over_every_stamp_and_every_wait() {
    let last: i64 = kani::any();
    let stamp: i64 = kani::any();
    let waited = any_span();

    let step = RunStep::of(last, stamp, waited);

    if waited > step_back_window() {
        assert_eq!(
            step,
            RunStep::Restart,
            "a frame past the window breaks the run"
        );
    } else if waited < step_back_spacing() {
        assert_eq!(
            step,
            RunStep::Hold,
            "a frame inside the spacing counts for nothing"
        );
    }
    if waited >= step_back_spacing() && waited <= step_back_window() && stamp < last {
        assert_eq!(
            step,
            RunStep::Restart,
            "a stamp that goes back breaks the run"
        );
    }
    kani::cover!(step == RunStep::Advance, "a frame that advances the run");
    kani::cover!(step == RunStep::Hold, "a frame held");
    kani::cover!(
        step == RunStep::Restart && waited >= step_back_spacing() && waited <= step_back_window(),
        "a frame in its window that breaks the run by its stamp"
    );
}

/// A run is ready only after `STEP_BACK_FRAMES` frames: the count starts at one, only an advance raises it by one and
/// no further than that number, and so no fewer than `STEP_BACK_FRAMES - 1` advances in a row make a run ready.
#[kani::proof]
#[kani::unwind(5)]
fn a_run_needs_the_step_back_frames_to_be_ready() {
    let mut count: u8 = 1;
    let advances: u8 = kani::any();
    kani::assume(advances <= 4);

    for _ in 0..advances {
        count = RunStep::grown(count);
    }

    assert!(
        count <= STEP_BACK_FRAMES,
        "the count never passes the number of frames that makes a run ready"
    );
    assert_eq!(
        count >= STEP_BACK_FRAMES,
        advances >= STEP_BACK_FRAMES - 1,
        "a run is ready after the step back frames less the first, and not before"
    );
    kani::cover!(count >= STEP_BACK_FRAMES, "a ready run");
    kani::cover!(count < STEP_BACK_FRAMES && advances > 0, "a run on its way");
}
