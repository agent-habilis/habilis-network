//! The wait between two rival probes of a member that keeps finding the rival.
//!
//! A member that must probe before it claims the rendezvous starts a probe at each heal tick
//! while it holds no rendezvous. In a settled mesh every probe finds the rival, and every
//! probe costs an endpoint, a relay registration and a connection on the host. Each probe that
//! finds the rival now doubles the wait before the next one, from one heal interval up to
//! [`HEAL_PROBE_BACKOFF_MAX`]. A probe that reads the rendezvous as free holds nothing
//! back and starts the waits over, so the second free reading that a claim needs comes at the
//! next heal tick, as before.
//!
//! Only the heal tick is held back. The reclaim window, which a `NeighborDown` of the
//! rendezvous and the end of the word of the last known holder open, probes at once, and so does
//! anything that reopens the arbitration: see [`ProbeBackoff::reset`].

use std::time::Duration;

use crate::util::clock::Instant;
use crate::util::jitter::{self, JitterFraction, Spread};
use crate::util::moment::Moment;
use crate::util::tuning::{HEAL_PROBE_BACKOFF_MAX, heal_interval};

/// The jitter on a wait, as a fraction either way, so that members that probed together do not
/// probe together again.
const JITTER: JitterFraction = JitterFraction::new(0.2);

/// The exponent of the longest wait: 2^3 = 8 heal intervals.
const MAX_STEPS: u32 = 3;

/// The wait that the next probe finding the rival earns after `rivals_in_a_row` of them, before the jitter: `base`
/// for the first, doubled for each next one, up to eight bases and never past [`HEAL_PROBE_BACKOFF_MAX`].
pub(crate) fn wait_after(base: Duration, rivals_in_a_row: u32) -> Duration {
    let longest = HEAL_PROBE_BACKOFF_MAX.min(base * (1_u32 << MAX_STEPS));
    (base * (1_u32 << rivals_in_a_row.min(MAX_STEPS))).min(longest)
}

/// A reclaim window that opens while the rival is still up resets the wait, and its own probes
/// find the rival and raise it again: up to 60 s at once, by design.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ProbeBackoff<Time = Instant> {
    /// Probes in a row that found the rival.
    rivals_in_a_row: u32,
    /// When the last probe found the rival, and how long no probe starts on the heal tick after it.
    held_back: Option<(Time, Duration)>,
}

impl<Time> Default for ProbeBackoff<Time> {
    fn default() -> Self {
        Self {
            rivals_in_a_row: 0,
            held_back: None,
        }
    }
}

impl<Time: Moment> ProbeBackoff<Time> {
    /// Whether a probe may start on the heal tick at `now`.
    pub(crate) fn due(&self, now: Time) -> bool {
        self.held_back
            .is_none_or(|(noted_at, wait)| now.since(noted_at) >= wait)
    }

    /// A probe ended with `found_rival` at `now`. The wait of a rival is `base` doubled for each probe in a row
    /// that found it, and `jitter` spreads it.
    pub(crate) fn note_verdict_with(
        &mut self,
        found_rival: bool,
        now: Time,
        base: Duration,
        jitter: impl FnOnce(Duration) -> Duration,
    ) {
        if found_rival {
            let wait = wait_after(base, self.rivals_in_a_row);
            self.rivals_in_a_row = self.rivals_in_a_row.saturating_add(1);
            self.held_back = Some((now, jitter(wait)));
        } else {
            self.reset();
        }
    }

    /// The arbitration was reopened: a probe may start on the next heal tick, and the wait
    /// starts again at one heal interval.
    pub(crate) fn reset(&mut self) {
        self.rivals_in_a_row = 0;
        self.held_back = None;
    }
}

impl ProbeBackoff {
    /// A probe ended with `found_rival` at `now`. `spread` is a draw in `-1.0..=1.0` for the
    /// jitter.
    pub(crate) fn note_verdict(&mut self, found_rival: bool, now: Instant, spread: Spread) {
        self.note_verdict_with(found_rival, now, heal_interval(), |wait| {
            jitter::jittered(wait, JITTER, spread)
        });
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::ProbeBackoff;
    use crate::util::clock::Instant;
    use crate::util::jitter::Spread;

    fn secs(count: u64) -> Duration {
        Duration::from_secs(count)
    }

    /// A probe that finds the rival at `now`; returns how long until the next one may start.
    fn rival_at(backoff: &mut ProbeBackoff, now: Instant, spread: f64) -> Duration {
        backoff.note_verdict(true, now, Spread::new(spread));
        let mut wait = Duration::ZERO;
        while !backoff.due(now + wait) {
            wait += Duration::from_millis(100);
        }
        wait
    }

    #[test]
    fn a_probe_may_start_before_any_verdict() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            ProbeBackoff::default().due(Instant::now()),
            "a probe may start before any verdict"
        );
    }

    #[test]
    fn each_probe_that_finds_the_rival_doubles_the_wait_up_to_the_longest() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut backoff = ProbeBackoff::default();
        let now = Instant::now();
        let waits: Vec<Duration> = (0..5).map(|_| rival_at(&mut backoff, now, 0.0)).collect();
        assert_eq!(
            waits,
            vec![secs(15), secs(30), secs(60), secs(120), secs(120)],
            "each probe that finds the rival doubles the wait up to the longest"
        );
    }

    #[test]
    fn a_free_reading_lets_the_next_probe_start_at_the_next_tick_and_the_waits_start_over() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut backoff = ProbeBackoff::default();
        let now = Instant::now();
        for _ in 0..3 {
            rival_at(&mut backoff, now, 0.0);
        }
        backoff.note_verdict(false, now, Spread::new(0.0));
        assert!(backoff.due(now), "the second free reading is not held back");
        assert_eq!(
            rival_at(&mut backoff, now, 0.0),
            secs(15),
            "a free reading lets the next probe start at the next tick"
        );
    }

    #[test]
    fn a_reset_lets_a_probe_start_at_once_and_starts_the_waits_over() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut backoff = ProbeBackoff::default();
        let now = Instant::now();
        for _ in 0..4 {
            rival_at(&mut backoff, now, 0.0);
        }
        assert!(!backoff.due(now), "a reset lets a probe start at once");
        backoff.reset();
        assert!(backoff.due(now), "a reset makes the probe due");
        assert_eq!(
            rival_at(&mut backoff, now, 0.0),
            secs(15),
            "a reset starts the waits over at the first step"
        );
    }

    #[test]
    fn the_jitter_stays_within_a_fifth_either_way() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let mut low = ProbeBackoff::default();
        let mut high = ProbeBackoff::default();
        assert_eq!(
            rival_at(&mut low, now, -1.0),
            secs(12),
            "the low jitter stays within a fifth"
        );
        assert_eq!(
            rival_at(&mut high, now, 1.0),
            secs(18),
            "the high jitter stays within a fifth"
        );
        let mut beyond = ProbeBackoff::default();
        assert_eq!(
            rival_at(&mut beyond, now, 7.0),
            secs(18),
            "a draw outside -1..1 is clamped"
        );
    }
}
