//! Kani proofs of the epoch of a round: a stale guard never holds a newer round.

use crate::transport::admission::round_epoch::RoundEpoch;

/// A symbolic epoch below the top of `u64`, as one that `next` can follow: more rounds than that do not
/// happen in the life of a node.
fn any_epoch() -> RoundEpoch {
    let value: u64 = kani::any();
    kani::assume(value < u64::MAX);
    RoundEpoch(value)
}

/// After any round is taken or given up, the guard of the round before it does not hold the slot, and the
/// guard of the new round does.
#[kani::proof]
fn a_guard_of_an_older_round_never_holds_a_newer_one() {
    let older = any_epoch();
    let newer = older.next();

    assert!(
        !newer.holds(older),
        "a release or a track by the guard of an older round must find that the slot has moved on"
    );
    assert!(
        newer.holds(newer),
        "the guard of the round that holds the slot holds it"
    );
    kani::cover!(
        older == RoundEpoch::FIRST,
        "the first round gives way to the second"
    );
    kani::cover!(
        older != RoundEpoch::FIRST,
        "a later round gives way to the next"
    );
}
