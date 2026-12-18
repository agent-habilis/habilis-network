//! Kani proofs of the admission of a link vector, for every `seq`, age and held state.

use crate::admission::{Admission, Limits, Standing};

/// A symbolic held state.
fn any_held() -> Standing {
    let has_seq: bool = kani::any();
    let seq: u64 = kani::any();
    let has_gone: bool = kani::any();
    let gone: u64 = kani::any();
    Standing {
        seq: has_seq.then_some(seq),
        same_content: kani::any(),
        gone_seq: has_gone.then_some(gone),
    }
}

/// A vector is taken exactly when it is inside the max age and the clock-ahead bound, above the tombstone of its origin, and above
/// the vector held: last writer wins by `seq`, and a removed origin cannot come back with an old vector.
#[kani::proof]
fn a_vector_is_taken_only_when_fresh_above_the_tombstone_and_newer_than_the_held() {
    let seq: u64 = kani::any();
    let wall_ms: u64 = kani::any();
    let limits = Limits {
        max_age_ms: kani::any(),
        max_ahead_ms: kani::any(),
    };
    let held = any_held();

    let admission = Admission::of(seq, wall_ms, limits, held);

    let fresh = u128::from(wall_ms.saturating_sub(seq)) <= limits.max_age_ms
        && u128::from(seq.saturating_sub(wall_ms)) <= limits.max_ahead_ms;
    let above_tombstone = held.gone_seq.is_none_or(|gone| seq > gone);
    let newer = held.seq.is_none_or(|known| seq > known);
    assert_eq!(
        admission.is_taken(),
        fresh && above_tombstone && newer,
        "a vector is kept exactly when it is fresh, above the tombstone, and newer than the one held"
    );
    kani::cover!(
        admission == Admission::Renewal,
        "a newer vector with the same content renews"
    );
    kani::cover!(
        admission == Admission::Gone,
        "a vector at or below the tombstone is refused"
    );
}

/// Only a vector that differs from the held one, or a first one, changes the routes: a renewal never does,
/// so the generation, and the next hops cached for it, stay.
#[kani::proof]
fn only_a_different_or_first_vector_changes_the_routes() {
    let seq: u64 = kani::any();
    let wall_ms: u64 = kani::any();
    let limits = Limits {
        max_age_ms: kani::any(),
        max_ahead_ms: kani::any(),
    };
    let held = any_held();

    let admission = Admission::of(seq, wall_ms, limits, held);

    if admission == Admission::Change {
        assert!(
            held.seq.is_none() || !held.same_content,
            "a change is a first vector or one whose address or links differ"
        );
    }
    if admission == Admission::Renewal {
        assert!(
            held.seq.is_some() && held.same_content,
            "a renewal is a newer vector with the content already held"
        );
    }
    kani::cover!(
        admission == Admission::Change && held.seq.is_some(),
        "a different vector replaces the held one"
    );
    kani::cover!(
        admission == Admission::Renewal,
        "a renewal changes no route"
    );
}
