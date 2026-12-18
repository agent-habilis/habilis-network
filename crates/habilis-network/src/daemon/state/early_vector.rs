use std::ops::Add;
use std::time::Duration;

use n0_future::time::Instant;

/// The pace of the link vectors that go out between two link-state ticks, when the links of this
/// node change (a link that comes up or goes, a hop that becomes stuck). Each one is a broadcast
/// to the whole mesh, and a gossip view that shuffles makes links flap, so at most one goes out
/// per `gap`. A change inside the gap is due at its end: the vector then holds the set as it
/// stands, so a link that came and went inside the gap sends nothing.
///
/// Only a node with a multihop handle sends vectors, so only such a node ever has a vector due:
/// on any other node [`due`](Self::due) stays `None`, and the loop arms no timer.
#[cfg(feature = "multihop")]
#[derive(Debug, Clone)]
pub(crate) struct EarlyVector<Stamp = Instant> {
    gap: Duration,
    pace: Pace<Stamp>,
}

/// Where the pace stands.
#[cfg(feature = "multihop")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pace<Stamp = Instant> {
    /// No vector went out in the last gap: a change goes out at once.
    Ready,
    /// A vector went out, and the gap ends `until`. No change waits.
    Cooling { until: Stamp },
    /// A change came inside the gap, and goes out `at` its end.
    Due { at: Stamp },
}

#[cfg(feature = "multihop")]
impl<Stamp> EarlyVector<Stamp>
where
    Stamp: Copy + PartialOrd + Add<Duration, Output = Stamp>,
{
    pub(crate) fn new(gap: Duration) -> Self {
        Self {
            gap,
            pace: Pace::Ready,
        }
    }

    /// Whether a vector for a change may go out at `now`. When the gap since the last one has not
    /// passed, the change is due at its end and the answer is no.
    pub(crate) fn admit(&mut self, now: Stamp) -> bool {
        match self.pace {
            Pace::Ready => true,
            Pace::Cooling { until } | Pace::Due { at: until } if now >= until => true,
            Pace::Cooling { until } => {
                self.pace = Pace::Due { at: until };
                false
            }
            Pace::Due { .. } => false,
        }
    }

    /// A vector went out at `now`, from a change or from the tick: the gap starts again, and the
    /// change that was due is in it.
    pub(crate) fn sent(&mut self, now: Stamp) {
        self.pace = Pace::Cooling {
            until: now + self.gap,
        };
    }

    /// When a change that the gap held back is due, if one is.
    pub(crate) fn due(&self) -> Option<Stamp> {
        match self.pace {
            Pace::Due { at } => Some(at),
            Pace::Ready | Pace::Cooling { .. } => None,
        }
    }

    /// The due change is being handled now.
    pub(crate) fn take_due(&mut self) {
        if let Pace::Due { at } = self.pace {
            self.pace = Pace::Cooling { until: at };
        }
    }
}

#[cfg(all(kani, feature = "multihop"))]
mod proofs;

#[cfg(all(test, feature = "multihop"))]
mod tests {
    use std::time::Duration;

    use super::EarlyVector;
    use n0_future::time::Instant;

    const GAP: Duration = Duration::from_secs(1);

    #[test]
    fn the_first_change_goes_out_at_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut pace = EarlyVector::new(GAP);
        assert!(pace.admit(Instant::now()), "nothing went out yet");
        assert_eq!(pace.due(), None, "nothing is due");
    }

    #[test]
    fn a_change_inside_the_gap_is_due_at_its_end_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut pace = EarlyVector::new(GAP);
        let start = Instant::now();
        pace.sent(start);
        let inside = start + Duration::from_millis(200);
        assert!(!pace.admit(inside), "a change 200 ms after a vector waits");
        assert_eq!(
            pace.due(),
            Some(start + GAP),
            "it is due at the end of the gap"
        );
        assert!(
            !pace.admit(start + Duration::from_millis(400)),
            "a second change inside the gap waits too"
        );
        assert_eq!(
            pace.due(),
            Some(start + GAP),
            "the second change keeps the one due time"
        );
        pace.take_due();
        assert!(pace.admit(start + GAP), "at the end of the gap it goes out");
    }

    #[test]
    fn a_vector_of_the_tick_starts_the_gap_and_clears_the_due_change() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut pace = EarlyVector::new(GAP);
        let start = Instant::now();
        pace.sent(start);
        assert!(
            !pace.admit(start + Duration::from_millis(500)),
            "inside the gap"
        );
        let tick = start + Duration::from_millis(700);
        pace.sent(tick);
        assert_eq!(pace.due(), None, "the tick carried the change");
        assert!(
            !pace.admit(tick + Duration::from_millis(500)),
            "the gap runs from the tick"
        );
    }
}
