//! Kani proofs of the state of one origin, for every `seq`, clock and max age.

use std::time::Duration;

use crate::admission::Admission;
use crate::origin_state::{Expiry, OriginState};

/// A state of the proof: the vector is its `seq`, and the arrival of a vector is a count of ticks.
type State = OriginState<u64, u8>;

/// A millisecond count below 2^10: the rules compare counts, so a small domain proves them for all, and the
/// division inside `Duration` stays cheap.
fn millis() -> u64 {
    kani::any_where(|count: &u64| *count < 1 << 10)
}

/// A vector at or below the `seq` of a gone origin is never taken, at any wall clock: while the memory is kept
/// it is refused for the memory, and once the memory is forgotten it is refused for its skew. A removal of a
/// held origin keeps its `seq`, and the memory is forgotten only when the wall clock is more than the max age
/// past it.
#[kani::proof]
fn a_vector_of_a_removed_origin_is_never_taken_again_after_its_memory_is_forgotten() {
    let held_seq = millis();
    let held: State = OriginState::Held {
        vector: held_seq,
        received: kani::any(),
    };
    let gone = held.removed().expect("a held origin is removed");
    let max_age_ms = millis();
    let wall_ms = millis();
    let seq = millis();
    kani::assume(seq <= held_seq);

    let expiry = gone.expiry(Duration::ZERO, wall_ms, Duration::from_millis(max_age_ms));

    let standing = if expiry == Expiry::Forget {
        State::standing(None, |_| false)
    } else {
        State::standing(Some(&gone), |_| false)
    };
    let admission = Admission::of(seq, wall_ms.abs_diff(seq), u128::from(max_age_ms), standing);
    assert!(
        !admission.is_taken(),
        "a vector at or below the removed seq is refused, whether the memory is kept or forgotten"
    );
    assert!(
        matches!(gone, OriginState::Gone { seq: kept } if kept == held_seq),
        "a removal keeps the seq of the vector that was held"
    );
    kani::cover!(expiry == Expiry::Keep, "the memory is kept");
    kani::cover!(expiry == Expiry::Forget, "the memory is forgotten");
    kani::cover!(
        expiry == Expiry::Forget && admission == Admission::Skewed,
        "a forgotten memory leaves the refusal to the skew"
    );
    kani::cover!(
        expiry == Expiry::Keep && admission == Admission::Gone,
        "a kept memory refuses the vector itself"
    );
    kani::cover!(
        wall_ms < held_seq,
        "an origin whose clock is ahead of the wall clock"
    );
}

/// A held origin is removed and a gone one is not, and a held vector is stale exactly when its age is more than
/// the max age, with the memory of a removal never asked to be removed again.
#[kani::proof]
fn only_a_held_origin_is_removed_and_only_a_stale_vector_expires() {
    let vector = millis();
    let is_held: bool = kani::any();
    let state: State = if is_held {
        OriginState::Held {
            vector,
            received: kani::any(),
        }
    } else {
        OriginState::Gone { seq: vector }
    };
    let age_ms = millis();
    let max_age_ms = millis();
    let wall_ms = millis();

    let expiry = state.expiry(
        Duration::from_millis(age_ms),
        wall_ms,
        Duration::from_millis(max_age_ms),
    );

    assert_eq!(
        state.removed().is_some(),
        is_held,
        "only a held origin is removed"
    );
    if is_held {
        assert_eq!(
            expiry == Expiry::Remove,
            age_ms > max_age_ms,
            "a vector is removed exactly when its age is more than the max age"
        );
        assert!(expiry != Expiry::Forget, "a held vector is never forgotten");
    } else {
        assert!(
            expiry != Expiry::Remove,
            "a gone origin is never removed again"
        );
    }
    kani::cover!(is_held && expiry == Expiry::Remove, "a stale vector");
    kani::cover!(is_held && expiry == Expiry::Keep, "a fresh vector");
    kani::cover!(
        !is_held && expiry == Expiry::Forget,
        "a memory that is forgotten"
    );
}
