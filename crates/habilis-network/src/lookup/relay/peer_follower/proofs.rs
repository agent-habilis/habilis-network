//! Kani proof of the follower of a peer endpoint, on a clock of seconds and rungs that are numbers.

use std::ops::Add;
use std::time::Duration;

use crate::lookup::HomePolicy;
use crate::lookup::relay::peer_follower::{Cause, Health, Jitter, Measuring, PeerFollower};
use crate::lookup::relay::rung_speed::RungSpeed;
use crate::lookup::relay::{self, HomingTimes};
use crate::util::jitter::Spread;
use crate::util::moment::Moment;
use crate::util::tuning::RELAY_FAILURE_BACKOFF_MAX;

/// A second on a clock that starts at zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// Reads so far apart that the wait reaches its cap in 2 tries.
const TIMES: HomingTimes = HomingTimes {
    probe: Duration::from_secs(1),
    interval: Duration::from_secs(40),
    return_every: Duration::from_mins(1),
    return_backoff_max: Duration::from_mins(5),
    return_hold: Duration::from_mins(3),
    settle: Duration::from_secs(40),
    remeasure: Duration::from_mins(5),
    jitter: Jitter::OFF,
};

/// The events of a run.
const EVENTS: u8 = 4;

/// A rung that answered or not.
fn speed(rung: u8, millis: u64) -> RungSpeed<u8> {
    let answered: bool = kani::any();
    RungSpeed {
        rung,
        tunnel: false,
        took: answered.then(|| Duration::from_millis(millis)),
    }
}

/// Under either policy, after any reads and ends of measurements, a home with 2 or more failed reads in a row has a
/// measurement for its failure that is due or running, and the wait stays under its cap.
#[kani::proof]
#[kani::unwind(6)]
fn a_failed_home_has_a_failure_measurement_and_the_wait_stays_under_its_cap() {
    let connected: bool = kani::any();
    let policy: HomePolicy = kani::any();
    let mut follower: PeerFollower<u8, Second> =
        PeerFollower::new(0, TIMES, policy, connected, Second(0), Spread::ZERO);
    let mut now = Second(0);

    for _ in 0..EVENTS {
        let later: u32 = kani::any_where(|seconds: &u32| *seconds <= 200);
        now = Second(now.0 + later);
        let event: u8 = kani::any_where(|event: &u8| *event < 3);
        if event == 0 {
            follower.read(kani::any(), true, now, Spread::ZERO);
        } else if event == 1 {
            follower.measure(now);
        } else {
            let speeds = [speed(0, 300), speed(1, 100)];
            let verdict = follower.measured(Some(&speeds), now, Spread::ZERO);
            kani::cover!(verdict.next.is_some(), "a move");
        }

        let failed = matches!(
            follower.health,
            Health::Failing { reads, .. } if relay::should_evict_rung(reads)
        );
        let measures_for_it = matches!(
            follower.measuring,
            Measuring::Due {
                cause: Cause::Failure { .. },
                ..
            } | Measuring::Running {
                cause: Cause::Failure { .. }
            }
        );
        assert!(
            !failed || measures_for_it,
            "a failed home would wait for the end of a period"
        );
        assert!(
            follower.wait <= RELAY_FAILURE_BACKOFF_MAX,
            "a member with no relay would wait too long"
        );
        kani::cover!(failed, "a failed home");
        kani::cover!(
            failed && policy == HomePolicy::KeepUntilFailed,
            "a kept home that failed"
        );
        kani::cover!(
            follower.wait == RELAY_FAILURE_BACKOFF_MAX,
            "the longest wait"
        );
    }
}

/// A follower that keeps its home moves at the end of a measurement only when the home failed,
/// whatever its health and the cause of the measurement.
#[kani::proof]
#[kani::unwind(6)]
fn a_kept_home_is_left_only_once_it_failed() {
    let now = Second(100);
    let mut follower: PeerFollower<u8, Second> = PeerFollower::new(
        0,
        TIMES,
        HomePolicy::KeepUntilFailed,
        true,
        Second(0),
        Spread::ZERO,
    );
    let reads: u32 = kani::any();
    let health: u8 = kani::any_where(|health: &u8| *health < 3);
    follower.health = if health == 0 {
        Health::Alive
    } else if health == 1 {
        Health::Settling { until: now }
    } else {
        Health::Failing {
            since: Second(0),
            reads,
        }
    };
    let cause = if kani::any() {
        Cause::Start
    } else {
        Cause::Failure { since: Second(0) }
    };
    follower.measuring = Measuring::Running { cause };
    let dead = health == 2 && relay::should_evict_rung(reads);

    let speeds = [speed(0, 300), speed(1, 100)];
    let verdict = follower.measured(Some(&speeds), now, Spread::ZERO);

    assert!(
        verdict.next.is_none() || dead,
        "a kept home that is live was left"
    );
    kani::cover!(verdict.next.is_some(), "a failed home is left");
    kani::cover!(
        !dead && speeds[1].took.is_some(),
        "a live home with a faster rung"
    );
}
