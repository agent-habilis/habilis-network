//! Kani proofs of the verdict of a walk down the ladder of relays.

use crate::lookup::relay::{self, WalkVerdict};

/// The verdict of the answers so far: the walk picks the lowest rung that answered, and only once every
/// rung below it said no; it waits while a rung below the first yes has not answered; and with every
/// rung a no it finds none. Each answer is a yes, a no, or not yet.
#[kani::proof]
#[kani::unwind(6)]
fn a_walk_picks_the_lowest_rung_that_answered_once_every_lower_rung_said_no() {
    let answers: [Option<bool>; 4] = [
        if kani::any() { Some(kani::any()) } else { None },
        if kani::any() { Some(kani::any()) } else { None },
        if kani::any() { Some(kani::any()) } else { None },
        if kani::any() { Some(kani::any()) } else { None },
    ];
    let length: usize = kani::any_where(|length: &usize| *length <= answers.len());
    let seen = &answers[..length];

    let verdict = relay::lowest_reachable(seen);

    match verdict {
        WalkVerdict::Rung(at) => {
            assert_eq!(seen[at], Some(true), "the rung that is picked answered yes");
            assert!(
                seen[..at].iter().all(|answer| *answer == Some(false)),
                "every rung below it said no"
            );
        }
        WalkVerdict::Waiting => {
            assert!(
                seen.iter().any(|answer| *answer != Some(false)),
                "a walk that waits has a rung that has not said no"
            );
            let first_open = seen.iter().position(|answer| *answer != Some(false));
            assert_eq!(
                first_open.and_then(|at| seen[at]),
                None,
                "it waits on the first rung that has not answered"
            );
        }
        WalkVerdict::NoRung => {
            assert!(
                seen.iter().all(|answer| *answer == Some(false)),
                "every rung said no"
            );
        }
    }
    kani::cover!(
        matches!(verdict, WalkVerdict::Rung(at) if at > 0),
        "a rung above a no is reachable"
    );
    kani::cover!(verdict == WalkVerdict::Waiting, "a wait is reachable");
    kani::cover!(
        verdict == WalkVerdict::NoRung && length > 0,
        "every rung a no is reachable"
    );
}
