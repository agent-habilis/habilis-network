//! Whether a vector, or the memory of a removed origin, is older than the max age.

use std::time::Duration;

/// How an age compares with the max age of a topology. A vector that is stale is dropped, and the tombstone of a
/// removed origin that is stale is forgotten, so the two share one boundary: the age that equals the max age is
/// still fresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Staleness {
    /// The age is the max age or less.
    Fresh,
    /// The age is more than the max age.
    Stale,
}

impl Staleness {
    /// The staleness of something that is `age` old, under `max_age`.
    pub(crate) fn of(age: Duration, max_age: Duration) -> Self {
        if age > max_age {
            Self::Stale
        } else {
            Self::Fresh
        }
    }
}

#[cfg(kani)]
mod proofs;
