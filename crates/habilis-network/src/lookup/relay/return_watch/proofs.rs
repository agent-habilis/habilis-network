//! Kani proofs of the watch of the lower rungs that a member can return to.

use std::time::Duration;

use crate::lookup::relay::return_watch::ReturnWatch;
use crate::util::moment::Moment;

/// A second on a clock that starts at zero, so a proof needs no `Instant`.
#[derive(Clone, Copy)]
struct Second(u32);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

const HOLD: Duration = Duration::from_secs(1);
const MAX_GAP: Duration = Duration::from_secs(2);

/// The rungs of a round, lowest first: rung 1 if it answered, then rung 2 if it did.
fn round(first: bool, second: bool) -> ([u8; 2], usize) {
    match (first, second) {
        (true, true) => ([1, 2], 2),
        (true, false) => ([1, 0], 1),
        (false, true) => ([2, 0], 1),
        (false, false) => ([0, 0], 0),
    }
}

/// Over two rounds, a second apart, with a hold of a second, of two rungs that each answer or not: the watch returns a rung only
/// when that rung answered every round of the hold, and it returns the one that did when only one
/// did. A rung that flaps never holds back a steady one.
#[kani::proof]
#[kani::unwind(8)]
fn a_rung_is_returned_only_when_it_answered_every_round_of_the_hold() {
    let answers: [[bool; 2]; 2] = [[kani::any(), kani::any()], [kani::any(), kani::any()]];
    let mut watch: ReturnWatch<u8, Second> = ReturnWatch::default();
    let mut returned = None;

    for (second, flags) in (0..).zip(&answers) {
        let (rungs, count) = round(flags[0], flags[1]);
        returned = watch.observe(&rungs[..count], Second(second), HOLD, MAX_GAP);
    }

    let steady = |rung: usize| answers.iter().all(|flags| flags[rung]);
    match returned {
        Some(rung) => assert!(
            steady(usize::from(rung) - 1),
            "a returned rung answered every round"
        ),
        None => assert!(
            !steady(0) && !steady(1),
            "no rung that answered every round is held back"
        ),
    }
    if steady(1) && !steady(0) {
        assert_eq!(
            returned,
            Some(2),
            "a steady rung is returned even when a lower one flaps"
        );
    }
    kani::cover!(
        returned == Some(2) && !steady(0),
        "a steady rung above a flapping one is reachable"
    );
    kani::cover!(returned == Some(1), "the lowest steady rung is reachable");
    kani::cover!(
        returned.is_none() && answers[1][0],
        "a rung that answered the last round and is held back is reachable"
    );
}

/// A round more than the longest gap after the one before it starts every wait again: a rung that
/// answered every round before the gap is not returned on the strength of them.
#[kani::proof]
#[kani::unwind(6)]
fn a_gap_between_rounds_starts_every_wait_again() {
    let rung: u8 = kani::any();
    let gap: u32 = kani::any_where(|gap: &u32| (3..=1000).contains(gap));
    let mut watch: ReturnWatch<u8, Second> = ReturnWatch::default();
    watch.observe(&[rung], Second(0), HOLD, MAX_GAP);
    watch.observe(&[rung], Second(1), HOLD, MAX_GAP);

    let after_gap = watch.observe(&[rung], Second(1 + gap), HOLD, MAX_GAP);

    assert_eq!(after_gap, None, "the gap is no evidence for the hold");
    let held_since_the_gap = watch.observe(&[rung], Second(1 + gap + 1), HOLD, MAX_GAP);
    assert_eq!(
        held_since_the_gap,
        Some(rung),
        "the hold counts again from the round after the gap"
    );
    kani::cover!(after_gap.is_none(), "a round after a gap is reachable");
}
