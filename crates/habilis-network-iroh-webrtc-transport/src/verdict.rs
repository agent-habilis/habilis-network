//! What the watchdog does with a session after one reading of its connection.

use crate::connection_phase::ConnectionPhase;

/// What to do with the session after one reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    Keep,
    /// Disconnected, but not for long enough to give up on ICE.
    Wait,
    Remove,
}

/// How long a `disconnected` connection is given to recover before the
/// session is evicted. ICE consent (RFC 7675) takes up to ~30 s to declare
/// failure outright; this is the earlier cut for a peer that is plainly gone,
/// matched to the mount watchdog agent-share ran before the hub did this.
pub(crate) const DISCONNECT_GRACE_MS: f64 = 10_000.0;

/// Judge one reading of the connection state.
///
/// `disconnected_for_ms` is how long the connection has been `disconnected`
/// at the time of the reading; `None` means it just happened. A figure that is
/// not a number is not evidence that the peer is still inside the grace, so it
/// counts as the grace being up: the only way to wait is a figure below it.
pub(crate) fn judge_state(phase: ConnectionPhase, disconnected_for_ms: Option<f64>) -> Verdict {
    match phase {
        ConnectionPhase::Healthy => Verdict::Keep,
        ConnectionPhase::Dead => Verdict::Remove,
        ConnectionPhase::Disconnected => match disconnected_for_ms {
            Some(elapsed) if elapsed < DISCONNECT_GRACE_MS => Verdict::Wait,
            Some(_) => Verdict::Remove,
            None => Verdict::Wait,
        },
    }
}

/// Since when a connection has been `disconnected`, after a reading at `now`: a connection that is not disconnected has no
/// such time, one that just became disconnected has `now`, and one that stays so keeps the time it had. A recovery
/// and a new disconnect are two disconnects, so the grace of the second starts over.
#[cfg_attr(
    all(feature = "web", not(feature = "native"), not(test)),
    expect(
        dead_code,
        reason = "only the native driver keeps a disconnect across its polls"
    )
)]
pub(crate) fn disconnected_since<Time: Copy>(
    phase: ConnectionPhase,
    since: Option<Time>,
    now: Time,
) -> Option<Time> {
    match phase {
        ConnectionPhase::Disconnected => Some(since.unwrap_or(now)),
        ConnectionPhase::Healthy | ConnectionPhase::Dead => None,
    }
}

/// What the watchdog does after it re-reads a session that it is waiting on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WatchStep {
    /// The connection is fine: stop watching.
    Keep,
    /// Evict the session.
    Remove,
    /// Still inside the grace: sleep this many milliseconds, the rest of it, and read again.
    SleepAgain(i32),
}

/// The step after a reading, `elapsed_ms` after the disconnect began. A timer that fires early leaves the
/// rest of the grace, not a whole new one.
pub(crate) fn watch_step(phase: ConnectionPhase, elapsed_ms: f64) -> WatchStep {
    match judge_state(phase, Some(elapsed_ms)) {
        Verdict::Keep => WatchStep::Keep,
        Verdict::Remove => WatchStep::Remove,
        Verdict::Wait => WatchStep::SleepAgain(remaining_grace_ms(elapsed_ms)),
    }
}

/// The milliseconds of the grace that are left after `elapsed_ms`, rounded up, and at least one so the
/// sleep is a sleep. A figure below zero (a clock that went back) leaves the whole grace.
fn remaining_grace_ms(elapsed_ms: f64) -> i32 {
    use num_traits::ToPrimitive as _;

    let spent = if elapsed_ms > 0.0 {
        elapsed_ms.min(DISCONNECT_GRACE_MS)
    } else {
        0.0
    };
    (DISCONNECT_GRACE_MS - spent)
        .ceil()
        .to_i32()
        .map_or(i32::MAX, |remaining| remaining.max(1))
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{
        DISCONNECT_GRACE_MS, Verdict, WatchStep, disconnected_since, judge_state, watch_step,
    };
    use crate::connection_phase::ConnectionPhase;

    #[test]
    fn a_dead_connection_is_removed_at_once() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            judge_state(ConnectionPhase::Dead, None),
            Verdict::Remove,
            "a dead connection is removed at once"
        );
        assert_eq!(
            judge_state(ConnectionPhase::Dead, Some(0.0)),
            Verdict::Remove,
            "a dead connection is removed even with a zero rtt"
        );
    }

    #[test]
    fn a_healthy_connection_is_kept_whatever_its_history() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            judge_state(ConnectionPhase::Healthy, None),
            Verdict::Keep,
            "a healthy connection is kept"
        );
        // Recovered inside the grace window: the elapsed figure is stale and
        // must not count against it.
        assert_eq!(
            judge_state(ConnectionPhase::Healthy, Some(DISCONNECT_GRACE_MS * 2.0)),
            Verdict::Keep,
            "a healthy connection is kept with a bad history"
        );
    }

    #[test]
    fn a_fresh_disconnect_waits_for_the_grace_window() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            judge_state(ConnectionPhase::Disconnected, None),
            Verdict::Wait,
            "a fresh disconnect waits for the grace window"
        );
        assert_eq!(
            judge_state(
                ConnectionPhase::Disconnected,
                Some(DISCONNECT_GRACE_MS / 2.0)
            ),
            Verdict::Wait,
            "a fresh disconnect with a sample still waits"
        );
    }

    #[test]
    fn a_disconnect_that_outlives_the_grace_window_is_removed() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            judge_state(ConnectionPhase::Disconnected, Some(DISCONNECT_GRACE_MS)),
            Verdict::Remove,
            "a disconnect past the grace window is removed"
        );
        assert_eq!(
            judge_state(
                ConnectionPhase::Disconnected,
                Some(DISCONNECT_GRACE_MS + 1.0)
            ),
            Verdict::Remove,
            "a disconnect past the grace window with a sample is removed"
        );
    }

    #[test]
    fn a_reading_that_is_not_a_number_is_time_up_not_a_wait() {
        let _guard = ::habilis_network_test_tracing::init();

        assert_eq!(
            judge_state(ConnectionPhase::Disconnected, Some(f64::NAN)),
            Verdict::Remove,
            "an elapsed time that is not a number cannot show the peer is still inside the grace"
        );
    }

    #[test]
    fn a_timer_that_fires_early_sleeps_the_rest_of_the_grace_not_a_whole_one() {
        let _guard = ::habilis_network_test_tracing::init();

        assert_eq!(
            watch_step(ConnectionPhase::Disconnected, 3_000.0),
            WatchStep::SleepAgain(7_000),
            "three seconds in, seven are left"
        );
        assert_eq!(
            watch_step(ConnectionPhase::Disconnected, 9_999.5),
            WatchStep::SleepAgain(1),
            "a fraction of a millisecond left is one"
        );
        assert_eq!(
            watch_step(ConnectionPhase::Disconnected, -5.0),
            WatchStep::SleepAgain(10_000),
            "a clock that went back leaves the whole grace"
        );
    }

    #[test]
    fn the_watchdog_removes_keeps_or_waits_on_each_reading() {
        let _guard = ::habilis_network_test_tracing::init();

        assert_eq!(
            watch_step(ConnectionPhase::Disconnected, DISCONNECT_GRACE_MS),
            WatchStep::Remove,
            "the grace is up"
        );
        assert_eq!(
            watch_step(ConnectionPhase::Disconnected, f64::NAN),
            WatchStep::Remove,
            "a figure that is no number is time up"
        );
        assert_eq!(
            watch_step(ConnectionPhase::Healthy, 1.0),
            WatchStep::Keep,
            "a connection that recovered is kept"
        );
        assert_eq!(
            watch_step(ConnectionPhase::Dead, 1.0),
            WatchStep::Remove,
            "a dead connection is removed"
        );
    }

    #[test]
    fn a_disconnect_keeps_its_time_until_the_connection_recovers_and_then_starts_over() {
        let _guard = ::habilis_network_test_tracing::init();

        let first = disconnected_since(ConnectionPhase::Disconnected, None, 10);
        let kept = disconnected_since(ConnectionPhase::Disconnected, first, 12);
        let recovered = disconnected_since(ConnectionPhase::Healthy, kept, 13);
        let again = disconnected_since(ConnectionPhase::Disconnected, recovered, 20);

        assert_eq!(first, Some(10), "a new disconnect starts now");
        assert_eq!(
            kept,
            Some(10),
            "a reading of the same disconnect keeps its time"
        );
        assert_eq!(recovered, None, "a recovery clears it");
        assert_eq!(again, Some(20), "a second disconnect starts its own grace");
    }
}
