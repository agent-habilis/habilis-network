use std::ops::Add;
use std::time::Duration;

use iroh::RelayUrl;
use n0_future::time::Instant;

use super::rung_speed::{RungSpeed, next_home};
use super::speed_book::Window;
use super::{HomingTimes, should_evict_rung};
use crate::lookup::HomePolicy;
use crate::util::jitter::Spread;
use crate::util::moment::Moment;
use crate::util::tuning::{RELAY_FAILURE_BACKOFF_MAX, RELAY_FAILURE_JITTER, RELAY_SPEED_JITTER};

#[cfg(kani)]
mod proofs;

/// How much the waits of a peer endpoint vary.
#[derive(Debug, Clone, Copy)]
pub(super) struct Jitter {
    /// The part of the period by which it varies, each way.
    period: f64,
    /// The longest wait before a measurement after a failure.
    failure: Duration,
}

impl Jitter {
    /// The jitter of a real member.
    pub(super) const LIVE: Self = Self {
        period: RELAY_SPEED_JITTER,
        failure: RELAY_FAILURE_JITTER,
    };

    /// No jitter, for a test that counts on the times.
    #[cfg(any(test, kani))]
    pub(super) const OFF: Self = Self {
        period: 0.0,
        failure: Duration::ZERO,
    };

    /// A period between 2 measurements, varied by `spread` from -1 to 1.
    fn vary(self, period: Duration, spread: Spread) -> Duration {
        period.mul_f64(1.0 + self.period * spread.get())
    }

    /// The wait before a measurement after a failure, for `spread` from -1 to 1.
    fn failure_wait(self, spread: Spread) -> Duration {
        self.failure.mul_f64(f64::midpoint(spread.get(), 1.0))
    }
}

/// What the liveness reads say about the home of a peer endpoint.
#[derive(Debug, Clone, Copy)]
enum Health<Time> {
    Alive,
    /// The home moved, and the new relay has until `until` to become the home.
    Settling {
        until: Time,
    },
    /// `reads` failed reads in a row, the first one at `since`.
    Failing {
        since: Time,
        reads: u32,
    },
}

/// Why a measurement is made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cause<Time> {
    /// The follower started on a live home.
    Start,
    /// The period ended, scheduled at `scheduled`.
    Period { scheduled: Time },
    /// The home failed, first at `since`.
    Failure { since: Time },
}

/// Where the next measurement of a peer endpoint is.
#[derive(Debug, Clone, Copy)]
enum Measuring<Time> {
    /// None until the home fails: the endpoint keeps a live home.
    Idle,
    Due {
        at: Time,
        cause: Cause<Time>,
    },
    Running {
        cause: Cause<Time>,
    },
}

/// Which kept result of the speed book is good enough for a measurement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Freshness<Time> {
    /// One that started no longer ago than this.
    MaxAge(Duration),
    /// One that started after `after` and no longer ago than `max_age`: newer than what the
    /// member read last.
    Recent { after: Time, max_age: Duration },
    /// One that started at this time or later.
    Since(Time),
}

impl<Time> Freshness<Time> {
    /// How long the measurement waits for the relays.
    pub(super) fn window(&self) -> Window {
        match self {
            // The home is live and the reads go on, so a slow relay gets the time to answer.
            Self::Recent { .. } => Window::Full,
            Self::MaxAge(_) | Self::Since(_) => Window::Short,
        }
    }
}

/// What the end of a measurement says.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Verdict<Rung> {
    /// Whether the measurement was made because the home failed.
    pub(super) after_failure: bool,
    /// The rung to move to, or `None` to stay.
    pub(super) next: Option<Rung>,
}

/// The state of a peer endpoint that watches its home relay and measures its list, with no timer
/// and no I/O. The driver (`follow_peer`) feeds it the liveness reads and the results of the
/// measurements, each with its time, and does what it says: read, measure, move.
#[derive(Debug)]
pub(super) struct PeerFollower<Rung = RelayUrl, Time = Instant> {
    rung: Rung,
    times: HomingTimes,
    policy: HomePolicy,
    health: Health<Time>,
    measuring: Measuring<Time>,
    next_read: Time,
    /// The wait before the next measurement after a failure that moved nothing is twice this.
    wait: Duration,
}

impl<Rung, Time> PeerFollower<Rung, Time>
where
    Rung: Clone + PartialEq,
    Time: Moment + Add<Duration, Output = Time> + PartialEq,
{
    /// A follower on `rung` at `now`. A rung that did not connect in the probe time counts as
    /// failed at once. The `spread` of each call that schedules a measurement draws its jitter.
    pub(super) fn new(
        rung: Rung,
        times: HomingTimes,
        policy: HomePolicy,
        connected: bool,
        now: Time,
        spread: Spread,
    ) -> Self {
        let health = if connected {
            Health::Alive
        } else {
            Health::Failing {
                since: now,
                reads: super::RELAY_LIVENESS_FAILS_TO_EVICT,
            }
        };
        let measuring = if connected {
            match policy {
                HomePolicy::KeepUntilFailed => Measuring::Idle,
                HomePolicy::FollowFastest => Measuring::Due {
                    at: now,
                    cause: Cause::Start,
                },
            }
        } else {
            Measuring::Due {
                at: now + times.jitter.failure_wait(spread),
                cause: Cause::Failure { since: now },
            }
        };
        Self {
            rung,
            times,
            policy,
            health,
            measuring,
            next_read: now + times.interval,
            wait: failed_reads_wait(times),
        }
    }

    /// The home rung.
    pub(super) fn rung(&self) -> &Rung {
        &self.rung
    }

    /// When the driver has something to do next: a read, or a measurement to start.
    pub(super) fn wake_at(&self) -> Time {
        match self.measuring {
            Measuring::Due { at, .. } if self.next_read.since(at) > Duration::ZERO => at,
            Measuring::Due { .. } | Measuring::Running { .. } | Measuring::Idle => self.next_read,
        }
    }

    /// Whether a liveness read is due at `now`.
    pub(super) fn read_due(&self, now: Time) -> bool {
        self.next_read.since(now) == Duration::ZERO
    }

    /// Note a liveness read at `now`: whether the relay connection to the home is up, and whether
    /// the probes of the net report answer. After a move the old relay stays the home until the new
    /// one connects, so a read of the new rung counts as alive until it is connected or the settle
    /// time ends.
    pub(super) fn read(&mut self, connected: bool, probes_answer: bool, now: Time, spread: Spread) {
        self.next_read = now + self.times.interval;
        let settling = match self.health {
            Health::Settling { until } => !connected && until.since(now) > Duration::ZERO,
            Health::Alive | Health::Failing { .. } => false,
        };
        if settling {
            return;
        }
        if connected && probes_answer {
            self.health = Health::Alive;
            self.wait = failed_reads_wait(self.times);
            if let Measuring::Due {
                cause: Cause::Failure { .. },
                ..
            } = self.measuring
            {
                self.measuring = self.next_period(now, spread);
            }
            return;
        }
        let (since, reads) = match self.health {
            Health::Failing { since, reads } => (since, reads.saturating_add(1)),
            Health::Alive | Health::Settling { .. } => (now, 1),
        };
        self.health = Health::Failing { since, reads };
        // A running measurement of a live home says nothing of the failure, and it can take its
        // whole window: the next one starts beside it.
        if should_evict_rung(reads)
            && let Measuring::Idle
            | Measuring::Due {
                cause: Cause::Start | Cause::Period { .. },
                ..
            }
            | Measuring::Running {
                cause: Cause::Start | Cause::Period { .. },
            } = self.measuring
        {
            self.measuring = self.after_failure(since, now, spread);
        }
    }

    /// The measurement to start at `now`, if one is due: which kept result serves it.
    pub(super) fn measure(&mut self, now: Time) -> Option<Freshness<Time>> {
        let Measuring::Due { at, cause } = self.measuring else {
            return None;
        };
        if at.since(now) > Duration::ZERO {
            return None;
        }
        self.measuring = Measuring::Running { cause };
        Some(match cause {
            Cause::Start => Freshness::MaxAge(self.times.remeasure),
            Cause::Period { scheduled } => Freshness::Recent {
                after: scheduled,
                max_age: self.times.remeasure,
            },
            Cause::Failure { since } => Freshness::Since(since),
        })
    }

    /// Note the end of the measurement at `now`, with its speeds, or `None` when it gave none.
    /// One that a failure of the home overtook says nothing.
    pub(super) fn measured(
        &mut self,
        speeds: Option<&[RungSpeed<Rung>]>,
        now: Time,
        spread: Spread,
    ) -> Verdict<Rung> {
        let Measuring::Running { cause } = self.measuring else {
            return Verdict {
                after_failure: false,
                next: None,
            };
        };
        let failed_since = match self.health {
            Health::Failing { since, reads } if should_evict_rung(reads) => Some(since),
            Health::Alive | Health::Settling { .. } | Health::Failing { .. } => None,
        };
        let after_failure = matches!(cause, Cause::Failure { .. });
        // A live home that is kept is not left for a faster one, also when the measurement was
        // made because it failed and it came back.
        let kept = self.policy == HomePolicy::KeepUntilFailed && failed_since.is_none();
        let next = if kept {
            None
        } else {
            speeds.and_then(|speeds| next_home(speeds, &self.rung, failed_since.is_none()))
        };
        if let Some(rung) = &next {
            self.rung = rung.clone();
            self.health = Health::Settling {
                until: now + self.times.settle,
            };
            self.next_read = now + self.times.interval;
            self.wait = failed_reads_wait(self.times);
        }
        self.measuring = if next.is_none() && failed_since.is_some() {
            // Each try that moves nothing waits twice as long, so that a member with no relay does
            // not connect to every relay again and again for the whole outage.
            self.wait = self.wait.saturating_mul(2).min(RELAY_FAILURE_BACKOFF_MAX);
            Measuring::Due {
                at: now + self.times.jitter.vary(self.wait, spread),
                cause: Cause::Failure { since: now },
            }
        } else {
            self.next_period(now, spread)
        };
        Verdict {
            after_failure,
            next,
        }
    }

    fn next_period(&self, now: Time, spread: Spread) -> Measuring<Time> {
        match self.policy {
            HomePolicy::KeepUntilFailed => Measuring::Idle,
            HomePolicy::FollowFastest => Measuring::Due {
                at: now + self.times.jitter.vary(self.times.remeasure, spread),
                cause: Cause::Period { scheduled: now },
            },
        }
    }

    /// The measurement after the home failed, first at `since`.
    fn after_failure(&self, since: Time, now: Time, spread: Spread) -> Measuring<Time> {
        Measuring::Due {
            at: now + self.times.jitter.failure_wait(spread),
            cause: Cause::Failure { since },
        }
    }
}

/// The time that the failed reads of a rung take: the wait of the first try after a failure.
fn failed_reads_wait(times: HomingTimes) -> Duration {
    times
        .interval
        .saturating_mul(super::RELAY_LIVENESS_FAILS_TO_EVICT)
        .min(RELAY_FAILURE_BACKOFF_MAX)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use n0_future::time::Instant;

    use super::{Freshness, Jitter, PeerFollower, Verdict, Window};
    use crate::lookup::HomePolicy;
    use crate::lookup::relay::HomingTimes;
    use crate::lookup::relay::rung_speed::RungSpeed;
    use crate::util::jitter::Spread;

    const TIMES: HomingTimes = HomingTimes {
        probe: Duration::from_secs(2),
        interval: Duration::from_secs(10),
        return_every: Duration::from_mins(1),
        return_backoff_max: Duration::from_mins(5),
        return_hold: Duration::from_mins(3),
        settle: Duration::from_secs(30),
        remeasure: Duration::from_mins(5),
        jitter: Jitter::OFF,
    };

    fn speed(rung: &'static str, millis: Option<u64>) -> RungSpeed<&'static str> {
        RungSpeed {
            rung,
            tunnel: false,
            took: millis.map(Duration::from_millis),
        }
    }

    /// The home is silent and the other rung answers.
    fn silent_home() -> [RungSpeed<&'static str>; 2] {
        [speed("home", None), speed("other", Some(100))]
    }

    fn start(connected: bool) -> (PeerFollower<&'static str>, Instant) {
        let now = Instant::now();
        let mut follower = PeerFollower::new(
            "home",
            TIMES,
            HomePolicy::FollowFastest,
            connected,
            now,
            Spread::ZERO,
        );
        // The measurement of the start of a live home is done, with nothing to say.
        if connected && follower.measure(now).is_some() {
            follower.measured(None, now, Spread::ZERO);
        }
        (follower, now)
    }

    #[test]
    fn a_live_home_measures_at_the_start_and_takes_a_kept_result() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let mut follower = PeerFollower::new(
            "home",
            TIMES,
            HomePolicy::FollowFastest,
            true,
            now,
            Spread::ZERO,
        );
        assert_eq!(
            follower.measure(now),
            Some(Freshness::MaxAge(TIMES.remeasure)),
            "the measurement of the process serves"
        );
    }

    /// 2 failed reads from `now`, one interval apart. Returns the time of the second.
    fn fail(follower: &mut PeerFollower<&'static str>, now: Instant) -> Instant {
        follower.read(false, true, now, Spread::ZERO);
        follower.read(false, true, now + TIMES.interval, Spread::ZERO);
        now + TIMES.interval
    }

    #[test]
    fn a_live_home_measures_each_period_and_takes_any_result_of_that_age() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        assert_eq!(follower.measure(now), None, "nothing is due at the start");
        assert_eq!(
            follower.measure(now + TIMES.remeasure),
            Some(Freshness::Recent {
                after: now,
                max_age: TIMES.remeasure
            }),
            "due at the period"
        );
        assert_eq!(
            follower.measure(now + TIMES.remeasure),
            None,
            "1 measurement at a time"
        );
    }

    #[test]
    fn a_home_that_failed_measures_after_2_reads_with_results_from_after_the_failure() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        follower.read(false, true, now, Spread::ZERO);
        assert_eq!(follower.measure(now), None, "1 failed read is a blip");
        follower.read(false, true, now + TIMES.interval, Spread::ZERO);
        assert_eq!(
            follower.measure(now + TIMES.interval),
            Some(Freshness::Since(now)),
            "no result from before the first failed read"
        );
    }

    #[test]
    fn a_read_that_does_not_answer_the_net_report_fails_too() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        follower.read(true, false, now, Spread::ZERO);
        follower.read(true, false, now + TIMES.interval, Spread::ZERO);
        assert!(
            follower.measure(now + TIMES.interval).is_some(),
            "a connection with no preferred relay is a failed read"
        );
    }

    #[test]
    fn a_live_home_stays_over_several_measurements_with_a_silent_probe() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, mut now) = start(true);
        for round in 0..3 {
            now += TIMES.remeasure;
            follower.read(true, true, now, Spread::ZERO);
            assert!(follower.measure(now).is_some(), "round {round} is due");
            let verdict = follower.measured(Some(&silent_home()), now, Spread::ZERO);
            assert_eq!(verdict.next, None, "round {round}: the home is up");
        }
        assert_eq!(follower.rung(), &"home", "it never left");
    }

    #[test]
    fn a_failed_home_takes_the_fastest_rung_and_settles_there() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let failed = fail(&mut follower, now);
        follower.measure(failed);
        let verdict = follower.measured(Some(&silent_home()), failed, Spread::ZERO);
        assert_eq!(
            verdict,
            Verdict {
                after_failure: true,
                next: Some("other")
            },
            "the silent failed home has no claim"
        );
        follower.read(false, true, failed + TIMES.interval, Spread::ZERO);
        follower.read(false, true, failed + TIMES.interval * 2, Spread::ZERO);
        assert_eq!(
            follower.measure(failed + TIMES.interval * 2),
            None,
            "the reads of the settle time are no failures"
        );
    }

    #[test]
    fn the_reads_after_the_settle_time_count_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let failed = fail(&mut follower, now);
        follower.measure(failed);
        follower.measured(Some(&silent_home()), failed, Spread::ZERO);
        let after = failed + TIMES.settle;
        let second = fail(&mut follower, after);
        assert_eq!(
            follower.measure(second),
            Some(Freshness::Since(after)),
            "the new home failed"
        );
    }

    #[test]
    fn a_live_read_takes_back_a_measurement_that_waits_for_a_failure() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let failed = fail(&mut follower, now);
        follower.read(true, true, failed, Spread::ZERO);
        assert_eq!(follower.measure(failed), None, "the home is back");
    }

    #[test]
    fn a_home_that_is_back_during_a_failure_measurement_needs_a_clearly_faster_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        let close = [speed("home", Some(300)), speed("other", Some(290))];
        let clearly = [speed("home", Some(300)), speed("other", Some(100))];
        for (speeds, next) in [
            (silent_home(), None),
            (close, None),
            (clearly, Some("other")),
        ] {
            let (mut follower, now) = start(true);
            let failed = fail(&mut follower, now);
            follower.measure(failed);
            follower.read(true, true, failed, Spread::ZERO);
            let verdict = follower.measured(Some(&speeds), failed, Spread::ZERO);
            assert_eq!(verdict.next, next, "with {speeds:?}");
        }
    }

    #[test]
    fn only_the_periodic_measurement_waits_the_full_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let recent = Freshness::Recent {
            after: now,
            max_age: TIMES.remeasure,
        };
        assert_eq!(recent.window(), Window::Full, "a live home, nothing urgent");
        let first: Freshness<Instant> = Freshness::MaxAge(TIMES.remeasure);
        assert_eq!(first.window(), Window::Short, "the first move");
        assert_eq!(
            Freshness::Since(now).window(),
            Window::Short,
            "after a failure"
        );
    }

    #[test]
    fn a_failure_does_not_wait_for_a_running_periodic_measurement() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let due = now + TIMES.remeasure;
        follower.measure(due);
        let failed = fail(&mut follower, due);
        assert_eq!(
            follower.measure(failed),
            Some(Freshness::Since(due)),
            "it starts beside the running one"
        );
    }

    #[test]
    fn a_measurement_from_before_the_failure_is_done_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let due = now + TIMES.remeasure;
        follower.measure(due);
        let first_failed_read = due + Duration::from_secs(1);
        let failed = fail(&mut follower, first_failed_read);
        let verdict = follower.measured(Some(&silent_home()), failed, Spread::ZERO);
        assert_eq!(verdict.next, None, "the result says nothing of the failure");
        assert_eq!(
            follower.measure(failed),
            Some(Freshness::Since(first_failed_read)),
            "a new one is due at once, from the first failed read on"
        );
    }

    #[test]
    fn a_rung_that_never_connected_measures_at_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(false);
        assert_eq!(
            follower.measure(now),
            Some(Freshness::Since(now)),
            "no wait for the reads"
        );
    }

    /// Run the measurement that is due `wait` after `now`, and not before, with no rung to take.
    /// The reads keep failing meanwhile. Returns the time of its end.
    fn fruitless_after(
        follower: &mut PeerFollower<&'static str>,
        now: Instant,
        wait: Duration,
    ) -> Instant {
        let due = now + wait;
        let before = due - Duration::from_millis(1);
        follower.read(false, true, before, Spread::ZERO);
        assert_eq!(follower.measure(before), None, "not before {wait:?}");
        assert!(follower.measure(due).is_some(), "due after {wait:?}");
        follower.measured(None, due, Spread::ZERO);
        due
    }

    #[test]
    fn each_failure_measurement_that_moves_nothing_doubles_the_wait_up_to_2_minutes() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let mut at = fail(&mut follower, now);
        follower.measure(at);
        follower.measured(None, at, Spread::ZERO);
        for seconds in [40, 80, 120, 120] {
            at = fruitless_after(&mut follower, at, Duration::from_secs(seconds));
        }
    }

    #[test]
    fn a_retry_takes_no_result_from_before_the_last_try() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let failed = fail(&mut follower, now);
        follower.measure(failed);
        follower.measured(None, failed, Spread::ZERO);
        assert_eq!(
            follower.measure(failed + TIMES.interval * 4),
            Some(Freshness::Since(failed)),
            "newer than the fruitless one"
        );
    }

    #[test]
    fn a_live_read_resets_the_backoff() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = start(true);
        let mut at = fail(&mut follower, now);
        follower.measure(at);
        follower.measured(None, at, Spread::ZERO);
        at = fruitless_after(&mut follower, at, Duration::from_secs(40));
        follower.read(true, true, at, Spread::ZERO);
        let again = fail(&mut follower, at);
        follower.measure(again);
        follower.measured(None, again, Spread::ZERO);
        fruitless_after(&mut follower, again, Duration::from_secs(40));
    }

    #[test]
    fn the_jitter_varies_the_period_by_a_fifth_and_the_failure_wait_up_to_2_seconds() {
        let _guard = ::habilis_network_test_tracing::init();
        let period = Duration::from_mins(5);
        let live = Jitter::LIVE;
        assert_eq!(
            [-1.0, 0.0, 1.0].map(|draw| live.vary(period, Spread::new(draw))),
            [
                Duration::from_mins(4),
                Duration::from_mins(5),
                Duration::from_mins(6)
            ],
            "the period"
        );
        assert_eq!(
            [-1.0, 0.0, 1.0].map(|draw| live.failure_wait(Spread::new(draw))),
            [
                Duration::ZERO,
                Duration::from_secs(1),
                Duration::from_secs(2)
            ],
            "the failure wait"
        );
    }

    #[test]
    fn a_failure_measurement_waits_its_draw() {
        let _guard = ::habilis_network_test_tracing::init();
        let times = HomingTimes {
            jitter: Jitter::LIVE,
            ..TIMES
        };
        let now = Instant::now();
        let mut follower = PeerFollower::new(
            "home",
            times,
            HomePolicy::FollowFastest,
            false,
            now,
            Spread::new(1.0),
        );
        assert_eq!(follower.measure(now), None, "not at once");
        assert_eq!(
            follower.measure(now + Duration::from_secs(2)),
            Some(Freshness::Since(now)),
            "after the longest wait"
        );
    }

    #[test]
    fn the_backoff_wait_has_the_jitter_of_the_period() {
        let _guard = ::habilis_network_test_tracing::init();
        let times = HomingTimes {
            jitter: Jitter::LIVE,
            ..TIMES
        };
        for (draw, seconds) in [(-1.0, 32), (1.0, 48)] {
            let now = Instant::now();
            let mut follower = PeerFollower::new(
                "home",
                times,
                HomePolicy::FollowFastest,
                false,
                now,
                Spread::new(-1.0),
            );
            follower.measure(now);
            follower.measured(None, now, Spread::new(draw));
            let due = now + Duration::from_secs(seconds);
            assert_eq!(
                follower.measure(due - Duration::from_secs(1)),
                None,
                "draw {draw}: not before {seconds} s"
            );
            assert!(follower.measure(due).is_some(), "draw {draw}: due");
        }
    }

    #[test]
    fn the_wake_is_the_read_or_an_earlier_measurement() {
        let _guard = ::habilis_network_test_tracing::init();
        let (follower, now) = start(false);
        assert_eq!(follower.wake_at(), now, "the measurement comes first");
        let (live, started) = start(true);
        assert_eq!(live.wake_at(), started + TIMES.interval, "the read");
    }

    fn kept(connected: bool) -> (PeerFollower<&'static str>, Instant) {
        let now = Instant::now();
        let policy = HomePolicy::KeepUntilFailed;
        let follower = PeerFollower::new("home", TIMES, policy, connected, now, Spread::ZERO);
        (follower, now)
    }

    #[test]
    fn a_kept_home_that_is_live_is_never_measured() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = kept(true);
        assert_eq!(follower.measure(now), None, "not at the start");
        assert_eq!(
            follower.measure(now + TIMES.remeasure * 10),
            None,
            "not at any period"
        );
    }

    #[test]
    fn a_kept_home_that_failed_is_left() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = kept(true);
        let failed = fail(&mut follower, now);
        assert_eq!(
            follower.measure(failed),
            Some(Freshness::Since(now)),
            "the failure is measured"
        );
        let verdict = follower.measured(Some(&silent_home()), failed, Spread::ZERO);
        assert_eq!(verdict.next, Some("other"), "the failed home is left");
        assert_eq!(
            follower.measure(failed + TIMES.remeasure * 10),
            None,
            "the new home is kept too"
        );
    }

    #[test]
    fn a_kept_home_that_came_back_is_not_left_for_a_faster_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut follower, now) = kept(true);
        let failed = fail(&mut follower, now);
        assert!(
            follower.measure(failed).is_some(),
            "measured for the failure"
        );
        follower.read(true, true, failed + TIMES.interval, Spread::ZERO);
        let speeds = [speed("home", Some(900)), speed("other", Some(100))];
        let verdict = follower.measured(Some(&speeds), failed + TIMES.interval, Spread::ZERO);
        assert_eq!(verdict.next, None, "a home that came back is kept");
    }
}
