//! The stretches of time that the wall clock counted and the monotonic clock did not (a suspend, or a step
//! of the wall clock), from the first sight of one to the silence of the peers that it ages.

use std::time::Duration;

use crate::util::moment::Moment;

/// A stretch of time that the wall clock counted and the monotonic clock did not, and when the sweep
/// noted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Suspend<Time> {
    pub(crate) missed: Duration,
    pub(crate) at: Time,
}

/// A gap that the sweep saw between the clocks, and the window in which a live peer may vouch for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Gap {
    /// How much more the wall clock counted than the monotonic one.
    pub(crate) missed: Duration,
    /// The window of confirmation: a gap of this or less is clock noise.
    pub(crate) window: Duration,
}

/// The stretch that waits for a live peer to vouch for it, and the stretches that one vouched for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SuspendLedger<Time> {
    /// Wall-clock time that the monotonic clock missed, until a live peer vouches for it. It ages nobody.
    pub(crate) pending: Option<Suspend<Time>>,
    /// The stretches that a live peer vouched for, kept for one quiet TTL. A peer that was active then and
    /// goes quiet later is older by each stretch that came after it was last heard.
    pub(crate) confirmed: Vec<Suspend<Time>>,
}

impl<Time> Default for SuspendLedger<Time> {
    fn default() -> Self {
        Self {
            pending: None,
            confirmed: Vec::new(),
        }
    }
}

impl<Time: Moment + PartialOrd> SuspendLedger<Time> {
    /// Note a gap of `missed` seen at `now`. A gap of `window` or less is clock noise. A second gap inside
    /// the window of the pending one adds to it and keeps the time of the first, so the window of
    /// confirmation is never extended.
    pub(crate) fn note(&mut self, now: Time, gap: Gap) {
        let Gap { missed, window } = gap;
        if missed <= window {
            return;
        }
        self.pending = Some(match self.pending {
            Some(before) if now.since(before.at) <= window => Suspend {
                missed: before.missed.saturating_add(missed),
                at: before.at,
            },
            _ => Suspend { missed, at: now },
        });
    }

    /// A live frame was seen at `now`, and `agrees` says that its stamp is within the window of our wall
    /// clock. A pending stretch that is older than the window lapses, and one that is vouched for is
    /// confirmed. It gives the time that the quiet peers are older by, once, when it is confirmed.
    pub(crate) fn confirm(
        &mut self,
        now: Time,
        agrees: bool,
        window: Duration,
    ) -> Option<Duration> {
        let pending = self.pending?;
        if now.since(pending.at) > window {
            self.pending = None;
            return None;
        }
        if !agrees {
            return None;
        }
        self.pending = None;
        self.confirmed.push(pending);
        Some(pending.missed)
    }

    /// The time that a peer last heard at `heard` is older by when it goes quiet: each confirmed stretch
    /// that came after it was heard, once. One that came before it was heard is not part of its silence,
    /// and a pending one is not confirmed.
    pub(crate) fn missed_since(&self, heard: Time) -> Duration {
        let mut sum = Duration::ZERO;
        for suspend in &self.confirmed {
            if suspend.at > heard {
                sum = sum.saturating_add(suspend.missed);
            }
        }
        sum
    }

    /// Forget the confirmed stretches that are older than `ttl` at `now`.
    pub(crate) fn prune(&mut self, now: Time, ttl: Duration) {
        self.confirmed
            .retain(|suspend| now.since(suspend.at) <= ttl);
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{Gap, SuspendLedger};

    const WINDOW: Duration = Duration::from_secs(3);

    #[test]
    fn a_confirmed_stretch_ages_a_peer_heard_before_it_once_and_not_one_heard_after() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut ledger: SuspendLedger<Instant> = SuspendLedger::default();
        let at = start + Duration::from_secs(10);

        ledger.note(
            at,
            Gap {
                missed: Duration::from_hours(1),
                window: WINDOW,
            },
        );
        assert_eq!(
            ledger.missed_since(start),
            Duration::ZERO,
            "pending ages nobody"
        );
        let given = ledger.confirm(at + Duration::from_secs(1), true, WINDOW);

        assert_eq!(
            given,
            Some(Duration::from_hours(1)),
            "the quiet peers are older by the stretch"
        );
        assert_eq!(
            ledger.missed_since(start),
            Duration::from_hours(1),
            "heard before: once"
        );
        assert_eq!(
            ledger.missed_since(at + Duration::from_secs(2)),
            Duration::ZERO,
            "heard after: not"
        );
        ledger.prune(at + Duration::from_hours(2), Duration::from_hours(1));
        assert!(
            ledger.confirmed.is_empty(),
            "a stretch older than the TTL is forgotten"
        );
    }

    #[test]
    fn a_stretch_that_no_peer_agrees_with_lapses_after_the_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut ledger: SuspendLedger<Instant> = SuspendLedger::default();

        ledger.note(
            start,
            Gap {
                missed: Duration::from_hours(1),
                window: WINDOW,
            },
        );
        assert_eq!(
            ledger.confirm(start + Duration::from_secs(1), false, WINDOW),
            None,
            "no agreement"
        );
        assert!(ledger.pending.is_some(), "it waits for the window");
        assert_eq!(
            ledger.confirm(start + Duration::from_secs(4), true, WINDOW),
            None,
            "late"
        );
        assert!(ledger.pending.is_none(), "it lapsed");
        assert!(ledger.confirmed.is_empty(), "and nothing was confirmed");
    }
}
