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

/// A rung that answered or not.
fn speed(rung: u8, millis: u64) -> RungSpeed<u8> {
    let answered: bool = kani::any();
    RungSpeed {
        rung,
        tunnel: false,
        took: answered.then(|| Duration::from_millis(millis)),
    }
}

fn any_cause() -> Cause<Second> {
    let since = Second(kani::any());
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    if kind == 0 {
        Cause::Start
    } else if kind == 1 {
        Cause::Period { scheduled: since }
    } else {
        Cause::Failure { since }
    }
}

fn any_health() -> Health<Second> {
    let time = Second(kani::any());
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    if kind == 0 {
        Health::Alive
    } else if kind == 1 {
        Health::Settling { until: time }
    } else {
        Health::Failing {
            since: time,
            reads: kani::any(),
        }
    }
}

fn any_measuring() -> Measuring<Second> {
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    if kind == 0 {
        Measuring::Idle
    } else if kind == 1 {
        Measuring::Due {
            at: Second(kani::any()),
            cause: any_cause(),
        }
    } else {
        Measuring::Running { cause: any_cause() }
    }
}

/// Any wait in place of a varied period: the property reads no time, and the real one multiplies floats, which takes
/// CBMC minutes.
#[expect(
    dead_code,
    reason = "only a `kani::stub` attribute names it, and rustc counts no attribute as a use"
)]
fn any_wait(_: Jitter, _: Duration, _: Spread) -> Duration {
    let seconds: u32 = kani::any();
    Duration::from_secs(u64::from(seconds))
}

/// A move or none in place of the best rung: the property does not read which rung it is, and the real one sorts.
#[expect(
    dead_code,
    reason = "only a `kani::stub` attribute names it, and rustc counts no attribute as a use"
)]
fn any_next<Rung: Clone + PartialEq>(_: &[RungSpeed<Rung>], home: &Rung, _: bool) -> Option<Rung> {
    let moves: bool = kani::any();
    moves.then(|| home.clone())
}

/// Whether enough reads in a row failed that the home counts as failed.
fn home_failed(follower: &PeerFollower<u8, Second>) -> bool {
    matches!(
        follower.health,
        Health::Failing { reads, .. } if relay::should_evict_rung(reads)
    )
}

/// What holds between 2 events: a failed home has a measurement for its failure that is due or running, and the wait
/// is not over its cap.
fn outage_is_measured(follower: &PeerFollower<u8, Second>) -> bool {
    let measures_for_it = matches!(
        follower.measuring,
        Measuring::Due {
            cause: Cause::Failure { .. },
            ..
        } | Measuring::Running {
            cause: Cause::Failure { .. }
        }
    );
    (!home_failed(follower) || measures_for_it) && follower.wait <= RELAY_FAILURE_BACKOFF_MAX
}

/// The first step of the induction: under either policy, a new follower measures for a home that did not connect.
#[kani::proof]
#[kani::unwind(6)]
fn a_new_follower_measures_for_a_failed_home() {
    let follower: PeerFollower<u8, Second> = PeerFollower::new(
        0,
        TIMES,
        kani::any(),
        kani::any(),
        Second(kani::any()),
        Spread::ZERO,
    );
    assert!(
        outage_is_measured(&follower),
        "a member whose home never connected would not look for another one"
    );
    kani::cover!(home_failed(&follower), "a start with a failed home");
    kani::cover!(!home_failed(&follower), "a start with a live home");
}

/// The next step: from any state where it holds, reachable or not, a read, a start and an end of a measurement each
/// keep it. So it holds after any number of events.
#[kani::proof]
#[kani::stub(Jitter::vary, any_wait)]
#[kani::stub(crate::lookup::relay::rung_speed::next_home, any_next)]
#[kani::unwind(6)]
fn each_event_keeps_a_measurement_for_a_failed_home_and_the_wait_under_its_cap() {
    let wait: u64 =
        kani::any_where(|seconds: &u64| *seconds <= RELAY_FAILURE_BACKOFF_MAX.as_secs());
    let mut follower: PeerFollower<u8, Second> = PeerFollower {
        rung: 0,
        times: TIMES,
        policy: kani::any(),
        health: any_health(),
        measuring: any_measuring(),
        next_read: Second(kani::any()),
        wait: Duration::from_secs(wait),
    };
    kani::assume(outage_is_measured(&follower));
    let failed_before = home_failed(&follower);
    let now = Second(kani::any());

    let event: u8 = kani::any_where(|event: &u8| *event < 3);
    if event == 0 {
        follower.read(kani::any(), kani::any(), now, Spread::ZERO);
    } else if event == 1 {
        follower.measure(now);
    } else {
        let speeds = [speed(0, 300)];
        let given: bool = kani::any();
        let verdict = follower.measured(given.then_some(&speeds), now, Spread::ZERO);
        kani::cover!(verdict.next.is_some(), "a move");
    }

    let failed = home_failed(&follower);
    assert!(
        outage_is_measured(&follower),
        "a failed home would wait for the end of a period, or a member with no relay for too long"
    );
    kani::cover!(!failed_before && failed, "a home that fails");
    kani::cover!(
        failed_before && !failed,
        "a failed home that is left or comes back"
    );
    kani::cover!(
        failed && follower.policy == HomePolicy::KeepUntilFailed,
        "a kept home that failed"
    );
    kani::cover!(
        Duration::from_secs(wait) < follower.wait && follower.wait == RELAY_FAILURE_BACKOFF_MAX,
        "the wait grows to its cap"
    );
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
