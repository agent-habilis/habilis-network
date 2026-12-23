//! Kani proofs of the state of one origin, for every `seq`, clock and max age.

use std::time::Duration;

use crate::admission::{Admission, Limits, Skew};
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
    let gone = held.removed(kani::any()).expect("a held origin is removed");
    let max_age_ms = millis();
    // Two readings of the wall clock, as the node takes them: one when the sweep decides to forget the memory, and
    // a later one when the vector comes. A wall clock that steps back between them is outside the proof (the memory
    // is judged by the wall clock alone, and a step back after the forget can take a vector it refused before).
    let forget_wall_ms = millis();
    let wall_ms = kani::any_where(|reading: &u64| *reading >= forget_wall_ms && *reading < 1 << 10);
    let seq = millis();
    kani::assume(seq <= held_seq);
    let limits = Limits {
        max_age: Duration::from_millis(max_age_ms),
        max_ahead: Duration::from_millis(millis()),
    };
    let since_removal = Duration::from_millis(millis());

    let expiry = gone.expiry(
        since_removal,
        forget_wall_ms,
        Duration::from_millis(max_age_ms),
    );

    let standing = if expiry == Expiry::Forget {
        State::standing(None, |_| false)
    } else {
        State::standing(Some(&gone), |_| false)
    };
    let admission = Admission::of(seq, Skew::between(seq, wall_ms), limits, standing);
    assert!(
        !admission.is_taken(),
        "a vector at or below the removed seq is refused, whether the memory is kept or forgotten"
    );
    assert!(
        matches!(gone, OriginState::Gone { seq: kept, .. } if kept == held_seq),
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
    kani::cover!(
        wall_ms > forget_wall_ms,
        "the vector comes after the memory was judged"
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
        OriginState::Gone {
            seq: vector,
            at: kani::any(),
        }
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
        state.removed(kani::any()).is_some(),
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

/// The memory of a removed origin is bounded: a vector that was taken has a `seq` at most the clock-ahead bound
/// past the wall clock of that moment, so the memory of its removal is forgotten once the wall clock is the
/// bound and the max age past that moment, and no origin pins it for longer.
#[kani::proof]
fn the_memory_of_a_removed_origin_is_forgotten_within_the_ahead_bound_and_the_max_age() {
    let seq = millis();
    let wall_then = millis();
    let max_age_ms = millis();
    let max_ahead_ms = millis();
    let wall_now = kani::any_where(|wall: &u64| *wall < 1 << 12);
    let limits = Limits {
        max_age: Duration::from_millis(max_age_ms),
        max_ahead: Duration::from_millis(max_ahead_ms),
    };
    let none = State::standing(None, |_| false);
    kani::assume(Admission::of(seq, Skew::between(seq, wall_then), limits, none).is_taken());
    let held: State = OriginState::Held {
        vector: seq,
        received: kani::any(),
    };
    let gone = held.removed(kani::any()).expect("a held origin is removed");
    kani::assume(wall_now > wall_then + max_ahead_ms + max_age_ms);

    let monotonic_age = Duration::from_millis(max_age_ms + 1);

    let expiry = gone.expiry(monotonic_age, wall_now, Duration::from_millis(max_age_ms));

    assert_eq!(
        expiry,
        Expiry::Forget,
        "the memory of a removal is forgotten once the clock is the ahead bound and the max age past the moment the vector was taken"
    );
    kani::cover!(seq > wall_then, "an origin whose clock runs ahead");
}

/// Each clock can keep the memory of a removal on its own: until a max age has passed on the monotonic clock since
/// the removal, whatever our wall clock reads (a step forward does not forget it early), and until the wall clock is
/// more than the max age past its `seq`, however old the removal is. Only both together forget it.
#[kani::proof]
fn the_memory_of_a_removal_is_forgotten_only_when_both_clocks_say_so() {
    let seq = millis();
    let wall_ms = millis();
    let max_age = Duration::from_millis(millis());
    let since_removal = Duration::from_millis(millis());
    let gone: State = OriginState::Gone {
        seq,
        at: kani::any(),
    };

    let expiry = gone.expiry(since_removal, wall_ms, max_age);

    let monotonic_stale = since_removal > max_age;
    let wall_stale = Duration::from_millis(wall_ms.saturating_sub(seq)) > max_age;
    assert_eq!(
        expiry == Expiry::Forget,
        monotonic_stale && wall_stale,
        "the memory is forgotten exactly when both clocks are past the max age"
    );
    assert!(
        expiry != Expiry::Remove,
        "a gone origin is never removed again"
    );
    kani::cover!(expiry == Expiry::Forget, "forgotten");
    kani::cover!(
        !monotonic_stale && wall_stale,
        "a wall clock that stepped forward does not forget it early"
    );
    kani::cover!(
        monotonic_stale && !wall_stale,
        "a removal that is old but whose seq is ahead is kept"
    );
}
