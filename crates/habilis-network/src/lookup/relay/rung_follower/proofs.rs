//! Kani proofs of the follower of a list of rungs, on a clock of seconds and rungs that are numbers.

use std::ops::Add;
use std::time::Duration;

use crate::lookup::relay::HomingTimes;
use crate::lookup::relay::peer_follower::Jitter;
use crate::lookup::relay::rung_follower::RungFollower;
use crate::util::moment::Moment;
use crate::util::tuning::RELAY_LIVENESS_FAILS_TO_EVICT;

/// A second on a clock that starts at zero.
#[derive(Debug, Clone, Copy)]
struct Second(u32);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

impl Add<Duration> for Second {
    type Output = Self;

    fn add(self, span: Duration) -> Self {
        Self(
            self.0
                .saturating_add(u32::try_from(span.as_secs()).unwrap_or(u32::MAX)),
        )
    }
}

const TIMES: HomingTimes = HomingTimes {
    probe: Duration::from_secs(1),
    interval: Duration::from_secs(1),
    return_every: Duration::from_secs(2),
    return_backoff_max: Duration::from_secs(8),
    return_hold: Duration::from_secs(4),
    settle: Duration::from_secs(1),
    remeasure: Duration::from_mins(5),
    jitter: Jitter::OFF,
};

/// The list of the proofs: rung 0 is the best, and the follower is on rung 2.
const LIST: [u8; 3] = [0, 1, 2];

/// A follower on rung 2 that connected, with one failed read after another: the walk is due exactly when the failed
/// reads in a row reach the threshold, it resets the count, and a read that is alive resets it too.
#[kani::proof]
#[kani::unwind(8)]
fn a_walk_is_due_exactly_at_the_threshold_and_resets_it() {
    let mut follower: RungFollower<'_, u8, Second> =
        RungFollower::new(&LIST, 2, TIMES, true, Second(0));
    let failed: u32 = kani::any_where(|count: &u32| *count <= RELAY_LIVENESS_FAILS_TO_EVICT + 1);

    for _ in 0..failed {
        follower.read(false, Second(1));
    }
    let walk = follower.walk_due();

    assert_eq!(
        walk.is_some(),
        failed >= RELAY_LIVENESS_FAILS_TO_EVICT,
        "a walk is due exactly when the failed reads reach the threshold"
    );
    assert!(
        follower.walk_due().is_none(),
        "a walk resets the count, so no second walk follows at once"
    );
    follower.read(false, Second(2));
    follower.read(true, Second(3));
    assert!(
        follower.walk_due().is_none(),
        "an alive read resets the failed reads"
    );
    kani::cover!(walk.is_some(), "a walk");
    kani::cover!(walk.is_none(), "no walk before the threshold");
}

/// No return round starts while a read failed or while one runs, a round that starts is not followed by a second,
/// and the wait of the rounds stays between the return interval and its longest, whichever rounds answer.
#[kani::proof]
#[kani::unwind(4)]
fn a_return_round_waits_for_a_live_rung_and_its_wait_stays_in_its_bounds() {
    let mut follower: RungFollower<'_, u8, Second> =
        RungFollower::new(&LIST, 2, TIMES, true, Second(0));
    let late = Second(kani::any_where(|second: &u32| *second > 2 && *second < 100));

    follower.read(false, Second(1));
    assert!(
        follower.round_due(late).is_none(),
        "no round while a read failed"
    );
    follower.read(true, Second(2));

    let rungs = follower.round_due(late);
    assert!(
        rungs.is_some(),
        "a round is due on a live rung once its wait ended"
    );
    assert!(
        follower.round_due(late).is_none(),
        "no second round while one runs"
    );
    let answered: [u8; 1] = [kani::any_where(|rung: &u8| *rung < 2)];
    let mut at = late;
    let mut every_round_empty = true;
    let mut ever_returned = false;
    for round in 0..3 {
        if round > 0 {
            // The next round starts when its wait and the longest gap of the hold allow: one wait, a read interval and a
            // probe after the one before, which is also the longest gap that keeps the credit of a rung.
            let gap = follower.return_wait + TIMES.interval + TIMES.probe;
            at = Second(at.0 + u32::try_from(gap.as_secs()).unwrap_or(0));
            assert!(
                follower.round_due(at).is_some(),
                "a round is due again once its wait ended"
            );
        }
        let answers: &[u8] = if kani::any() { &answered } else { &[] };
        every_round_empty &= answers.is_empty();
        let returned = follower.round_ended(answers, at, at);

        assert!(
            follower.return_wait >= TIMES.return_every
                && follower.return_wait <= TIMES.return_backoff_max,
            "the wait of the rounds stays between the return interval and its longest"
        );
        if let Some(rung) = returned {
            ever_returned = true;
            assert!(
                rung < 2 && answers.contains(&rung),
                "a rung that is returned to is a lower rung that answered"
            );
        }
    }
    if every_round_empty {
        assert_eq!(
            follower.return_wait, TIMES.return_backoff_max,
            "three rounds that nobody answered reach the longest wait, and no further"
        );
    }
    kani::cover!(every_round_empty, "three rounds that nobody answered");
    kani::cover!(
        ever_returned,
        "a lower rung that answered every round of the hold is returned to"
    );
}

/// A walk that finds no rung, or the same rung, moves nowhere; one that finds another rung is told to move there, and
/// after it the watch of the lower rungs is empty.
#[kani::proof]
fn a_walk_moves_only_to_another_rung() {
    let mut follower: RungFollower<'_, u8, Second> =
        RungFollower::new(&LIST, 2, TIMES, true, Second(0));
    let selected: Option<u8> = if kani::any() {
        Some(kani::any_where(|rung: &u8| *rung < 3))
    } else {
        None
    };

    let moved = follower.walked(selected, Second(5));

    match (selected, moved) {
        (Some(rung), Some(to)) => assert!(
            to == rung && rung != 2,
            "the member moves to the rung that the walk picked"
        ),
        (Some(rung), None) => {
            assert_eq!(rung, 2, "the member stays only on the rung that it is on")
        }
        (None, moved) => assert!(moved.is_none(), "a walk that found no rung moves nowhere"),
    }
    kani::cover!(moved.is_some(), "a move");
    kani::cover!(selected == Some(2), "the same rung");
}
