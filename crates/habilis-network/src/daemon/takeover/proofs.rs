//! Kani proofs of the turns of the members that claim the rendezvous.

use std::time::Duration;

use crate::beacon::ClaimEpoch;
use crate::daemon::takeover::{self, Ended, Refusal, Refusals, Takeover, Turn};
use crate::util::clock::SystemTime;
use crate::util::moment::Moment;
use crate::util::tuning::{CLAIM_TURN_RANKS, CLAIM_TURN_STEP, REFUSED_LONG_ENOUGH};

/// A second on a clock that starts at zero, so a proof needs no `Instant`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Second(u8);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// Any second, or none.
fn any_second() -> Option<Second> {
    let is_set: bool = kani::any();
    is_set.then(|| Second(kani::any()))
}

/// Any takeover, also one that the loop never makes.
fn any_takeover() -> Takeover<Second> {
    let since = any_second();
    let last = Second(kani::any());
    let ended = [None, Some(Ended::Turn), Some(Ended::NoTurn)];
    let came: usize = kani::any_where(|index: &usize| *index < 3);
    Takeover {
        refusals: since.map(|since| Refusals { since, last }),
        next_probe: any_second(),
        turn: any_second().map(|at| Turn {
            at,
            began: SystemTime::UNIX_EPOCH,
            wait: CLAIM_TURN_STEP,
        }),
        holder_came: ended[came],
        epoch: kani::any(),
    }
}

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

/// A takeover never stalls: while no probe may start, the loop has a time to look again, and with
/// no such time a probe may start.
#[kani::proof]
fn a_held_probe_always_has_a_time_to_look_again() {
    let takeover = any_takeover();

    assert_eq!(
        takeover.holds_probe(),
        takeover.due_at().is_some(),
        "a probe is held only until a known time"
    );
    kani::cover!(takeover.holds_probe(), "a probe is held");
    kani::cover!(!takeover.holds_probe(), "a probe may start");
}

/// A new holder leaves nothing of a claim, whatever this member had read.
#[kani::proof]
fn a_new_holder_leaves_nothing_of_a_claim() {
    let mut takeover = any_takeover();
    let had_turn = takeover.turn.is_some();

    takeover.holder_came();

    assert!(takeover.due_at().is_none(), "nothing is due");
    assert!(takeover.refusals.is_none(), "the refusals start over");
    assert!(
        !had_turn || takeover.take_holder_came() == Some(Ended::Turn),
        "the loop learns that a turn ended"
    );
    kani::cover!(had_turn, "a turn ended");
}

/// Each reset and each new holder ends the epoch: the answer of a probe that started before does
/// not count, and the answer of one that starts after does. No other step ends it. The steps that
/// need an `Instant` are in the test `only_a_probe_that_started_after_the_last_reset_counts`.
#[kani::proof]
fn only_a_probe_of_the_current_epoch_counts() {
    let mut takeover = any_takeover();
    let before = takeover.epoch();
    let started: ClaimEpoch = kani::any();
    assert_eq!(
        takeover.counts(started),
        started == before,
        "a probe of another epoch counts"
    );

    let resets: bool = kani::any();
    if resets {
        takeover.reset();
    } else {
        takeover.holder_came();
    }

    assert!(!takeover.counts(before), "the probe started before");
    assert!(takeover.counts(takeover.epoch()), "the probe starts after");

    let after = takeover.epoch();
    let _ = takeover.note_refusal(Second(kani::any()));
    takeover.end_refusals();
    let _ = takeover.take_holder_came();
    assert!(takeover.counts(after), "a step that resets nothing");
    kani::cover!(resets, "a reopened arbitration");
    kani::cover!(!resets, "a new holder");
}

/// Refusals are enough only when the first one is older than the close of a beacon.
#[kani::proof]
fn refusals_are_enough_only_after_the_close_of_a_beacon() {
    let mut takeover = any_takeover();
    let since = takeover.refusals.map(|row| row.since);
    let now = Second(kani::any());

    let refusal = takeover.note_refusal(now);

    assert!(
        refusal == Refusal::TooEarly
            || since.is_some_and(|since| now.since(since) >= REFUSED_LONG_ENOUGH),
        "a quick row is never enough"
    );
    kani::cover!(refusal == Refusal::LongEnough, "a long row is enough");
    kani::cover!(refusal == Refusal::TooEarly, "a quick row is not");
}
