//! The two rules that every per-peer backoff of the transport shares: the step grows by doubling to a longest
//! step, and a record is forgotten once its wait ended a longest step ago.

use std::time::Duration;

/// The step after `step`: doubled, and no longer than `longest`. No step overflows.
pub(crate) fn doubled(step: Duration, longest: Duration) -> Duration {
    step.saturating_mul(2).min(longest)
}

/// Whether a record whose wait ended `since_end` ago is forgotten: the peer was quiet for the longest step, so it
/// starts again at the first one, and the map that holds the records stays bounded by the peers asked lately.
pub(crate) fn is_forgotten(since_end: Duration, longest: Duration) -> bool {
    since_end >= longest
}

#[cfg(kani)]
mod proofs;
