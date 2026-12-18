//! Why a pooled connection is held, which decides when it closes.

use std::time::Duration;

use n0_future::time::Instant;

/// A point of time that a hold compares: the time that a probe ended or a send last used the connection.
pub(super) trait Moment: Copy {
    /// The time from `earlier` to `self`, nothing if `earlier` is later.
    fn since(self, earlier: Self) -> Duration;
}

impl Moment for Instant {
    fn since(self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }
}

/// Why a pooled connection is held, which decides when it closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Hold<Time = Instant> {
    /// A send opened or used it: it closes after the idle timeout.
    Used,
    /// A direct-path probe opened it and is still running.
    Probing,
    /// The probe ended at this time and no send has taken the connection since:
    /// it closes after the probe hold.
    Probed(Time),
}

impl<Time: Moment> Hold<Time> {
    /// The hold after the probe of the connection ended at `now`. A connection that a send took is a
    /// connection in use, and its hold stays; a probe hold that ended stays as it ended.
    pub(super) fn probe_ended(self, now: Time) -> Self {
        match self {
            Self::Probing => Self::Probed(now),
            Self::Used | Self::Probed(_) => self,
        }
    }

    /// Whether the connection has been held long enough to close at `now`: a probed one `probe_hold` after its probe
    /// ended, and any other `idle_window()` after it was last used, `last_used`. The window is asked only for a
    /// connection that a send holds or a probe still runs.
    pub(super) fn is_idle(
        self,
        now: Time,
        last_used: Time,
        probe_hold: Duration,
        idle_window: impl FnOnce() -> Duration,
    ) -> bool {
        match self {
            Self::Probed(ended) => now.since(ended) >= probe_hold,
            Self::Used | Self::Probing => now.since(last_used) >= idle_window(),
        }
    }
}

#[cfg(kani)]
mod proofs;
