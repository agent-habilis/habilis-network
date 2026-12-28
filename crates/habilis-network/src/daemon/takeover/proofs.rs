//! Kani proofs of the turns of the members that claim the rendezvous.

use std::time::Duration;

use crate::daemon::takeover;
use crate::util::tuning::{CLAIM_TURN_RANKS, CLAIM_TURN_STEP};

/// A draw of the spread, in whole milliseconds, also past the longest one that counts.
fn any_spread() -> Duration {
    Duration::from_millis(u64::from(kani::any_where(|millis: &u16| *millis <= 4000)))
}

/// The lowest member never waits, and no member waits longer than one step past the last turn.
#[kani::proof]
fn the_lowest_member_never_waits_and_every_wait_is_bounded() {
    let lower: usize = kani::any();
    let wait = takeover::turn_wait(lower, any_spread());

    assert_eq!(
        wait == Duration::ZERO,
        lower == 0,
        "only the lowest member claims at once"
    );
    assert!(
        wait <= CLAIM_TURN_STEP * (CLAIM_TURN_RANKS + 1),
        "every wait is bounded"
    );
    kani::cover!(lower == 0, "the lowest member");
    kani::cover!(lower > 1000, "a member far past the last turn");
}

/// Two members with one view of the roster have different ranks. Below the last turn, their waits
/// are at least one step apart.
#[kani::proof]
fn two_members_below_the_last_turn_are_a_step_apart() {
    let lower: u32 = kani::any();
    let higher: u32 = kani::any();
    kani::assume(lower < higher && lower < CLAIM_TURN_RANKS);

    let first = takeover::turn_wait(lower as usize, any_spread());
    let second = takeover::turn_wait(higher as usize, any_spread());

    assert!(
        second >= first + CLAIM_TURN_STEP,
        "the next member waits a step longer"
    );
    kani::cover!(
        higher > CLAIM_TURN_RANKS,
        "the later one shares the last turn"
    );
}
