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
/// or the highest `seq` of an origin that was removed with the time of the removal.
#[derive(Debug)]
pub(crate) enum OriginState<Vector, Time> {
    /// The vector held, and when a newer one last arrived.
    Held {
        /// The vector.
        vector: Vector,
        /// When it last arrived.
        received: Time,
    },
    /// The origin was removed or expired. A vector at or below `seq` is refused until the memory is forgotten.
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

    /// When the state began: the last arrival of a vector, or the removal.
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

    /// The state that removing the origin at `at` leaves: only a held origin is removed, and it is remembered
    /// with its `seq`.
    pub(crate) fn removed(&self, at: Time) -> Option<Self> {
        self.vector().map(|vector| Self::Gone {
            seq: vector.seq(),
            at,
        })
    }

    /// What a state that is `age` old asks for, under `max_age`.
    pub(crate) fn expiry(&self, age: Duration, max_age: Duration) -> Expiry {
        match (Staleness::of(age, max_age), self) {
            (Staleness::Fresh, _) => Expiry::Keep,
            (Staleness::Stale, Self::Held { .. }) => Expiry::Remove,
            (Staleness::Stale, Self::Gone { .. }) => Expiry::Forget,
        }
    }
}
