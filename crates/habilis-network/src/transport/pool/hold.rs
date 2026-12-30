//! Why a pooled connection is held, which decides when it closes.

use std::time::Duration;

use n0_future::time::Instant;

use super::asker::Asker;
use crate::util::moment::Moment;

/// Why a pooled connection is held, which decides when it closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Hold<Time = Instant> {
    /// A send of this node opened or used it: it closes after the idle timeout.
    Used,
    /// Only courtesy frames used it, as the answer to a peer. It closes as a [`Self::Used`] one does, but it shows no
    /// need of this node: the peer can cause it.
    Answered,
    /// A direct-path probe opened it and is still running.
    Probing,
    /// The probe ended at this time and no send has taken the connection since:
    /// it closes after the probe hold.
    Probed(Time),
}

/// The two times that the idle rule reads: now, and when a send last used the connection. A struct with a name for each,
/// so that a swap of the two cannot compile (a swap would never close a connection in use).
#[derive(Debug, Clone, Copy)]
pub(super) struct Stamps<Time> {
    pub(super) now: Time,
    pub(super) last_used: Time,
}

/// What happens to a pooled connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HoldStep<Time = Instant> {
    /// This caller takes the open connection.
    Taken(Asker),
    /// The probe of the connection ended at this time.
    ProbeEnded(Time),
}

impl<Time: Moment> Hold<Time> {
    /// The hold after `step`. Only a send of this node gives [`Self::Used`], and nothing takes it back. A probe leaves
    /// the hold of a connection that another caller holds.
    pub(super) fn after(self, step: HoldStep<Time>) -> Self {
        match step {
            HoldStep::Taken(Asker::Send) => Self::Used,
            HoldStep::Taken(Asker::Courtesy) => match self {
                Self::Used => Self::Used,
                Self::Answered | Self::Probing | Self::Probed(_) => Self::Answered,
            },
            HoldStep::Taken(Asker::Probe) => self,
            HoldStep::ProbeEnded(ended) => match self {
                Self::Probing => Self::Probed(ended),
                Self::Used | Self::Answered | Self::Probed(_) => self,
            },
        }
    }

    /// Whether a send of this node used the connection.
    pub(super) fn is_sent(self) -> bool {
        match self {
            Self::Used => true,
            Self::Answered | Self::Probing | Self::Probed(_) => false,
        }
    }

    /// Whether the connection carried a frame of this node, a send or an answer.
    pub(super) fn has_carried(self) -> bool {
        match self {
            Self::Used | Self::Answered => true,
            Self::Probing | Self::Probed(_) => false,
        }
    }

    /// Whether the connection has been held long enough to close at `now`: a probed one `probe_hold` after its probe
    /// ended, and any other `idle_window()` after it was last used, `last_used`. The window is asked only for a
    /// connection that a send or an answer holds, or a probe still runs.
    pub(super) fn is_idle(
        self,
        stamps: Stamps<Time>,
        probe_hold: Duration,
        idle_window: impl FnOnce() -> Duration,
    ) -> bool {
        match self {
            Self::Probed(ended) => stamps.now.since(ended) >= probe_hold,
            Self::Used | Self::Answered | Self::Probing => {
                stamps.now.since(stamps.last_used) >= idle_window()
            }
        }
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{Asker, Hold, HoldStep, Stamps};
    use crate::util::clock::Instant;
    use std::time::Duration;

    /// A connection that answered closes a window after its last use, as one that a send used.
    #[test]
    fn a_connection_that_answered_is_idle_as_a_used_one_is() {
        let _guard = ::habilis_network_test_tracing::init();
        let last_used = Instant::now();
        let window = Duration::from_secs(60);
        for hold in [Hold::Used, Hold::Answered] {
            for (idle_for, closes) in [(59, false), (60, true)] {
                let stamps = Stamps {
                    now: last_used + Duration::from_secs(idle_for),
                    last_used,
                };
                assert_eq!(
                    hold.is_idle(stamps, Duration::from_secs(1), || window),
                    closes,
                    "{hold:?} after {idle_for} s"
                );
            }
        }
    }

    /// Each hold and each step, by hand.
    #[test]
    fn only_a_send_turns_a_hold_into_a_used_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let first = Instant::now();
        let later = first + Duration::from_secs(1);
        let steps = [
            HoldStep::Taken(Asker::Send),
            HoldStep::Taken(Asker::Courtesy),
            HoldStep::Taken(Asker::Probe),
            HoldStep::ProbeEnded(later),
        ];
        let (used, answered, probing) = (Hold::Used, Hold::Answered, Hold::Probing);
        let (early, late) = (Hold::Probed(first), Hold::Probed(later));
        for (before, expected) in [
            (used, [used, used, used, used]),
            (answered, [used, answered, answered, answered]),
            (probing, [used, answered, probing, late]),
            (early, [used, answered, early, early]),
        ] {
            let holds = steps.map(|step| before.after(step));
            assert_eq!(holds, expected, "{before:?} after {steps:?}");
        }
    }
}
