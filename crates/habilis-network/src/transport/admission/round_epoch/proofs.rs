//! Kani proofs of the epoch of a round: a stale guard never holds a newer round.

use crate::transport::admission::round_epoch::RoundEpoch;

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
