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

/// A guard that was taken some rounds ago never holds the round of now, however many rounds have taken or given up the
/// slot since, and the slot never goes back to an epoch that it had: the epochs of a run of rounds are all different.
/// `holds` compares two epochs, so it is symmetric: what a stale guard can never do is the claim of this proof, and no
/// order of the two arguments changes it.
#[kani::proof]
#[kani::unwind(6)]
fn a_guard_never_holds_a_round_that_is_any_number_of_rounds_after_it() {
    let start: u64 = kani::any_where(|value: &u64| *value < u64::MAX - 4);
    let guard = RoundEpoch(start);
    let rounds: u32 = kani::any_where(|count: &u32| (1..=4).contains(count));

    let mut now = guard;
    for _ in 0..rounds {
        let before = now;
        now = now.next();
        assert!(
            !now.holds(before),
            "the next epoch does not hold the one before it"
        );
        assert!(
            !before.holds(now),
            "the epoch before does not hold the next one"
        );
    }

    assert!(
        !now.holds(guard) && !guard.holds(now),
        "a guard of an older round holds no later round, whichever side is asked"
    );
    kani::cover!(rounds == 1, "one round later");
    kani::cover!(rounds == 4, "four rounds later");
}
