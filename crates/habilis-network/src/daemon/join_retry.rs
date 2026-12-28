//! The tries of a member that never linked, after its first fast window.
//!
//! Such a member gets no `NeighborDown`, so nothing opens the window again, and the heal tick is
//! 15 s apart. The waits grow and run once for each start or wake: a member that stays alone
//! does no more work than the heal tick asks.

use std::time::Duration;

use crate::util::clock::Instant;
use crate::util::jitter::{self, JitterFraction, Spread};
use crate::util::moment::Moment;
use crate::util::tuning::RECLAIM_WINDOW;

/// The jitter on a wait, as a fraction either way, so that members that woke together do not
/// try together.
const JITTER: JitterFraction = JitterFraction::new(0.2);

/// The wait before try `step` (0 is the first), before the jitter: 1, 2, 4 and 8 s. `None` after
/// the last one, where the heal tick goes on alone.
pub(crate) fn wait_before(step: u32) -> Option<Duration> {
    (step < 4).then(|| Duration::from_secs(1 << step))
}

/// When the next try is due.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JoinRetry<Time = Instant> {
    /// The try that waits, the instant that its wait started and how long the wait is.
    next: Option<(u32, Time, Duration)>,
}

impl<Time> Default for JoinRetry<Time> {
    fn default() -> Self {
        Self { next: None }
    }
}

impl<Time: Moment> JoinRetry<Time> {
    /// The member started or woke at `now`: the first try follows the fast window.
    pub(crate) fn start(&mut self, now: Time, spread: Spread) {
        self.next = wait_before(0).map(|wait| {
            (
                0,
                now,
                RECLAIM_WINDOW + jitter::jittered(wait, JITTER, spread),
            )
        });
    }

    /// The member has a link: no more tries.
    pub(crate) fn stop(&mut self) {
        self.next = None;
    }

    /// Whether a try is due at `now`. A due try is taken, and the next one starts to wait.
    pub(crate) fn take_due(&mut self, now: Time, spread: Spread) -> bool {
        let Some((step, since, wait)) = self.next else {
            return false;
        };
        if now.since(since) < wait {
            return false;
        }
        self.next = wait_before(step + 1)
            .map(|following| (step + 1, now, jitter::jittered(following, JITTER, spread)));
        true
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{JoinRetry, wait_before};
    use crate::util::clock::Instant;
    use crate::util::jitter::Spread;

    /// The instants, in tenths of a second from the start, at which a try is due in 2 minutes.
    fn tries(spread: f64) -> Vec<u64> {
        let start = Instant::now();
        let mut retry = JoinRetry::default();
        retry.start(start, Spread::new(spread));
        (0..1_200)
            .filter(|tenth| {
                retry.take_due(
                    start + Duration::from_millis(tenth * 100),
                    Spread::new(spread),
                )
            })
            .collect()
    }

    #[test]
    fn the_waits_double_four_times_and_then_end() {
        let _guard = ::habilis_network_test_tracing::init();
        let waits: Vec<Option<u64>> = (0..5)
            .map(|step| wait_before(step).map(|wait| wait.as_secs()))
            .collect();
        assert_eq!(
            waits,
            [Some(1), Some(2), Some(4), Some(8), None],
            "1, 2, 4, 8"
        );
    }

    #[test]
    fn the_tries_follow_the_window_and_never_repeat() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(tries(0.0), [70, 90, 130, 210], "4 tries, then none");
    }

    #[test]
    fn the_spread_moves_each_wait_by_a_fifth() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(tries(-1.0), [68, 84, 116, 180], "a fifth shorter");
        assert_eq!(tries(1.0), [72, 96, 144, 240], "a fifth longer");
    }

    #[test]
    fn a_link_ends_the_tries_and_a_new_start_runs_them_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let later = start + Duration::from_secs(60);
        let mut retry = JoinRetry::default();
        assert!(!retry.take_due(later, Spread::new(0.0)), "not started");
        retry.start(start, Spread::new(0.0));
        retry.stop();
        assert!(!retry.take_due(later, Spread::new(0.0)), "stopped");
        retry.start(start, Spread::new(0.0));
        assert!(retry.take_due(later, Spread::new(0.0)), "started again");
    }
}
