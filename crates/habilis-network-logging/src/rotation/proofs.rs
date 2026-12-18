//! Kani proofs of the rotation of the log file and of the pending buffer, for every count of bytes.

use crate::rotation::{PendingStep, is_due, written_after_failure};

/// A file rotates at the cap and not before, and never when rotation is off. After a failed rotation the next attempt
/// needs at least one more byte and at most an eighth of the cap, rounded up, so a failure never retries on the next line
/// and a cap of any size is retried in the end.
#[kani::proof]
fn a_failed_rotation_waits_some_bytes_and_at_most_an_eighth_of_the_cap() {
    let max: u64 = kani::any_where(|max: &u64| *max > 0);
    let written: u64 = kani::any();

    let after = written_after_failure(max);

    assert!(
        after < max,
        "after a failure the cap is not reached, so the next line does not retry"
    );
    assert!(
        max - after <= max / 8 + 1,
        "the wait is an eighth of the cap, rounded up"
    );
    assert!(max - after >= 1, "the wait is at least one byte");
    assert_eq!(
        is_due(written, max),
        written >= max,
        "a file is due at the cap"
    );
    assert!(!is_due(written, 0), "rotation is off at a cap of 0");
    assert!(
        !is_due(after, max),
        "a failed rotation is not due again before the wait"
    );
    kani::cover!(max < 8, "a cap under eight bytes");
    kani::cover!(is_due(written, max), "a file at the cap");
}

/// The buffer spills exactly when the bytes do not fit under the cap, and a buffer that already passes the cap spills
/// everything: no sum of the two overflows, for any lengths.
#[kani::proof]
fn the_pending_buffer_spills_exactly_when_the_bytes_do_not_fit_under_the_cap() {
    let buffered: usize = kani::any();
    let incoming: usize = kani::any();
    let cap: usize = kani::any();

    let step = PendingStep::of(buffered, incoming, cap);

    let fits = buffered
        .checked_add(incoming)
        .is_some_and(|total| total <= cap);
    assert_eq!(
        step == PendingStep::Keep,
        fits,
        "the bytes are kept exactly when they fit under the cap"
    );
    kani::cover!(step == PendingStep::Keep, "kept");
    kani::cover!(
        step == PendingStep::Spill && buffered <= cap,
        "spilled by the bytes"
    );
    kani::cover!(buffered > cap, "a buffer over the cap");
}
