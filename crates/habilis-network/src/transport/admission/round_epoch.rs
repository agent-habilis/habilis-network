//! Which round of a peer holds its slot.

/// The number of a signalling round of one peer. Each round that takes the slot, and each round that is given
/// up, makes the next number, so a guard of an older round never names the round that holds the slot now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct RoundEpoch(u64);

impl RoundEpoch {
    /// The epoch of a slot that no round has held.
    pub(crate) const FIRST: Self = Self(0);

    /// The epoch of the round after this one.
    pub(crate) fn next(self) -> Self {
        Self(self.0 + 1)
    }

    /// Whether a guard of `guard` holds the round that this epoch names.
    pub(crate) fn holds(self, guard: Self) -> bool {
        self == guard
    }
}

#[cfg(kani)]
mod proofs;
