//! Kani proofs of the answer cap of the proof book, for every size of roster.

use crate::daemon::state::proof_book::{self, ANSWERS_PER_MINUTE, ANSWERS_PER_MINUTE_MAX};

/// The answers per minute never fall below the documented floor, whatever the roster, never pass the ceiling of
/// the list that holds them, and never fall as the roster grows.
#[kani::proof]
fn the_answer_cap_is_between_the_floor_and_the_ceiling_and_grows_with_the_roster() {
    let small: usize = kani::any();
    let large: usize = kani::any();
    kani::assume(small <= large);

    let low = proof_book::answer_cap(small);
    let high = proof_book::answer_cap(large);

    assert!(
        (ANSWERS_PER_MINUTE..=ANSWERS_PER_MINUTE_MAX).contains(&low),
        "the cap of a small roster is at least the floor and at most the ceiling"
    );
    assert!(low <= high, "a larger roster is never answered less");
    kani::cover!(small < ANSWERS_PER_MINUTE, "a roster under the floor");
    kani::cover!(large > ANSWERS_PER_MINUTE_MAX, "a roster over the ceiling");
}
