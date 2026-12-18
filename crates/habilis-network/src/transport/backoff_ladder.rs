//! The two rules that every per-peer backoff of the transport shares: the step grows by doubling to a longest
//! step, and a record is forgotten once its wait ended a longest step ago.

use std::time::Duration;

/// The longest step of a backoff: the ladder that its steps climb and the quiet that starts it again.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ladder {
    longest: Duration,
}

impl Ladder {
    /// The ladder whose steps stop at `longest`.
    pub(crate) fn new(longest: Duration) -> Self {
        Self { longest }
    }

    /// The step after `step`: doubled, and no longer than the longest. No step overflows.
    pub(crate) fn doubled(self, step: Duration) -> Duration {
        step.saturating_mul(2).min(self.longest)
    }

    /// Whether a record whose wait ended `since_end` ago is forgotten: the peer was quiet for the longest step, so it
    /// starts again at the first one, and the map that holds the records stays bounded by the peers asked lately.
    pub(crate) fn is_forgotten(self, since_end: Duration) -> bool {
        since_end >= self.longest
    }
}

#[cfg(kani)]
mod proofs;
