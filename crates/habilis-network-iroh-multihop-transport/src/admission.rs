//! Whether a verified link vector is taken in, and what taking it in changes.

use std::time::Duration;

/// What the topology does with a vector that its origin signed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    /// The wall clock is more than the max age past the `seq`, or the `seq` is more than the clock-ahead bound past the
    /// wall clock: refused, and the skew is reported.
    Skewed,
    /// The origin was removed with this `seq` or a higher one, and the memory of the removal is kept: refused.
    Gone,
    /// A vector of this origin with this `seq` or a higher one is held: refused.
    NotNewer,
    /// The vector has the address and links of the one held, with a newer `seq`: kept, and no route changes.
    Renewal,
    /// The vector is new or differs from the one held: kept, and the routes can change.
    Change,
}

/// What a vector is compared with: the vector held for its origin, and the tombstone of its origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Standing {
    /// The `seq` of the vector held for the origin, if any.
    pub(crate) seq: Option<u64>,
    /// Whether that vector has the same address and links as the new one.
    pub(crate) same_content: bool,
    /// The highest `seq` of the origin when it was removed, if it was and the memory of the removal is kept.
    pub(crate) gone_seq: Option<u64>,
}

/// How far the `seq` of a vector, the wall-clock time of its origin, is from our wall clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Skew {
    /// Our wall clock is this far past the `seq`: the vector is old.
    Behind(Duration),
    /// The `seq` is this far past our wall clock: the clock of its origin runs fast.
    Ahead(Duration),
}

impl Skew {
    /// The skew of a `seq` against our wall clock, both in milliseconds since the epoch.
    pub(crate) fn between(seq: u64, wall_ms: u64) -> Self {
        if wall_ms >= seq {
            Self::Behind(Duration::from_millis(wall_ms - seq))
        } else {
            Self::Ahead(Duration::from_millis(seq - wall_ms))
        }
    }
}

/// How far the `seq` of a vector may be from the wall clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    /// How far the wall clock may be past the `seq`.
    pub(crate) max_age: Duration,
    /// How far the `seq` may be past the wall clock: the clock of its origin running fast.
    pub(crate) max_ahead: Duration,
}

impl Admission {
    /// The admission of a vector with `seq` that is `skew` from our wall clock, against `held`.
    pub(crate) fn of(seq: u64, skew: Skew, limits: Limits, held: Standing) -> Self {
        let skewed = match skew {
            Skew::Behind(behind) => behind > limits.max_age,
            Skew::Ahead(ahead) => ahead > limits.max_ahead,
        };
        if skewed {
            Self::Skewed
        } else if held.gone_seq.is_some_and(|gone| seq <= gone) {
            Self::Gone
        } else if held.seq.is_some_and(|known| known >= seq) {
            Self::NotNewer
        } else if held.seq.is_some() && held.same_content {
            Self::Renewal
        } else {
            Self::Change
        }
    }

    /// Whether the vector is kept.
    pub(crate) fn is_taken(self) -> bool {
        matches!(self, Self::Renewal | Self::Change)
    }
}

#[cfg(test)]
mod tests {
    use super::{Admission, Limits, Skew, Standing};
    use std::time::Duration;

    const LIMITS: Limits = Limits {
        max_age: Duration::from_secs(45),
        max_ahead: Duration::from_secs(600),
    };

    const NONE: Standing = Standing {
        seq: None,
        same_content: false,
        gone_seq: None,
    };

    #[test]
    fn a_first_vector_is_a_change() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            Admission::of(5, Skew::between(5, 5), LIMITS, NONE),
            Admission::Change,
            "new origin"
        );
    }

    #[test]
    fn a_newer_vector_with_the_same_content_is_a_renewal() {
        let _guard = ::habilis_network_test_tracing::init();
        let held = Standing {
            seq: Some(4),
            same_content: true,
            gone_seq: None,
        };
        assert_eq!(
            Admission::of(5, Skew::between(5, 5), LIMITS, held),
            Admission::Renewal,
            "same links"
        );
    }

    #[test]
    fn a_removed_origin_does_not_come_back_with_an_old_seq() {
        let _guard = ::habilis_network_test_tracing::init();
        let held = Standing {
            gone_seq: Some(5),
            ..NONE
        };
        assert_eq!(
            Admission::of(5, Skew::between(5, 5), LIMITS, held),
            Admission::Gone,
            "the same seq"
        );
        assert_eq!(
            Admission::of(6, Skew::between(6, 6), LIMITS, held),
            Admission::Change,
            "a newer seq"
        );
    }
}

#[cfg(kani)]
mod proofs;
