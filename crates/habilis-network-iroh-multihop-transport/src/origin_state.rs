//! What a topology knows of one origin: the vector that it holds, or the memory of one that was removed.

use std::time::Duration;

use crate::admission::Standing;
use crate::staleness::Staleness;

/// A vector that orders itself against the others of its origin.
pub(crate) trait Sequenced {
    /// The order of the vector among those of its origin.
    fn seq(&self) -> u64;
}

impl Sequenced for u64 {
    fn seq(&self) -> u64 {
        *self
    }
}

/// One origin, held or gone, never both: a vector with the time that a newer one last arrived for its origin,
/// or the highest `seq` of an origin that was removed, with the time of the removal on our monotonic clock.
#[derive(Debug)]
pub(crate) enum OriginState<Vector, Time> {
    /// The vector held, and when a newer one last arrived.
    Held {
        /// The vector.
        vector: Vector,
        /// When it last arrived.
        received: Time,
    },
    /// The origin was removed or expired. A vector at or below `seq` is refused until the wall clock has left
    /// `seq` more than the max age behind: from then on such a vector is refused for its skew, so the memory is
    /// no longer needed. It is kept at least one max age after the removal on the monotonic clock too, so a step
    /// of our wall clock forward cannot forget it at once.
    Gone {
        /// The highest `seq` held for the origin when it was removed.
        seq: u64,
        /// When it was removed.
        at: Time,
    },
}

/// What the age of an origin state asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Expiry {
    /// The state is fresh: nothing changes.
    Keep,
    /// A vector is stale: the origin is removed.
    Remove,
    /// The memory of a removed origin is stale: it is forgotten.
    Forget,
}

impl<Vector: Sequenced, Time> OriginState<Vector, Time> {
    /// The vector held, if the origin is held.
    pub(crate) fn vector(&self) -> Option<&Vector> {
        match self {
            Self::Held { vector, .. } => Some(vector),
            Self::Gone { .. } => None,
        }
    }

    /// When the state began: a newer vector last arrived, or the origin was removed.
    pub(crate) fn since(&self) -> &Time {
        match self {
            Self::Held { received, .. } => received,
            Self::Gone { at, .. } => at,
        }
    }

    /// What a new vector of the origin is compared with. `same_content` says whether the new vector has the
    /// content of the one held.
    pub(crate) fn standing(
        state: Option<&Self>,
        same_content: impl FnOnce(&Vector) -> bool,
    ) -> Standing {
        let held = state.and_then(Self::vector);
        Standing {
            seq: held.map(Vector::seq),
            same_content: held.is_some_and(same_content),
            gone_seq: match state {
                Some(Self::Gone { seq, .. }) => Some(*seq),
                Some(Self::Held { .. }) | None => None,
            },
        }
    }

    /// The state that removing the origin at `at` leaves: only a held origin is removed, and it is remembered with
    /// its `seq`.
    pub(crate) fn removed(&self, at: Time) -> Option<Self> {
        self.vector().map(|vector| Self::Gone {
            seq: vector.seq(),
            at,
        })
    }

    /// What the clocks ask of a state, under `max_age`. `age` is the time on the monotonic clock since the state
    /// began. A vector is stale when no newer one arrived for `age`. The memory of a removal is stale when `age` is
    /// more than the max age and the wall clock `wall_ms` is more than the max age past its `seq` too: each clock
    /// can say no on its own, so a step of the wall clock either way never forgets it early. The boundary of all
    /// three is the one of [`Staleness`].
    pub(crate) fn expiry(&self, age: Duration, wall_ms: u64, max_age: Duration) -> Expiry {
        let stale = Staleness::of(age, max_age);
        match self {
            Self::Held { .. } => match stale {
                Staleness::Fresh => Expiry::Keep,
                Staleness::Stale => Expiry::Remove,
            },
            Self::Gone { seq, .. } => {
                let behind = Duration::from_millis(wall_ms.saturating_sub(*seq));
                match (stale, Staleness::of(behind, max_age)) {
                    (Staleness::Stale, Staleness::Stale) => Expiry::Forget,
                    (Staleness::Fresh | Staleness::Stale, _) => Expiry::Keep,
                }
            }
        }
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::Sequenced;

    /// A bare number is its own order.
    #[test]
    fn a_number_is_its_own_sequence() {
        assert_eq!(7_u64.seq(), 7, "the order of a number");
        assert_eq!(0_u64.seq(), 0, "zero");
        assert_eq!(u64::MAX.seq(), u64::MAX, "the highest");
    }
}
