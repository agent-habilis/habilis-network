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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Staleness;

    /// The age that equals the max age is still fresh: only more than the max age is stale.
    #[test]
    fn the_max_age_itself_is_fresh_and_one_nanosecond_more_is_stale() {
        let max = Duration::from_secs(60);

        assert_eq!(
            Staleness::of(max, max),
            Staleness::Fresh,
            "the max age itself"
        );
        assert_eq!(
            Staleness::of(max + Duration::from_nanos(1), max),
            Staleness::Stale,
            "one nanosecond past the max age"
        );
        assert_eq!(
            Staleness::of(Duration::ZERO, max),
            Staleness::Fresh,
            "a new vector"
        );
    }
}
