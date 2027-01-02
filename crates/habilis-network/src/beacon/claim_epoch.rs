//! The count that ties a reading of the rendezvous to the moment it was asked.

/// Which arbitration of the rendezvous a reading belongs to. The count moves on when a holder comes
/// and when the arbitration is reopened or settled. A probe before a claim takes the count at its
/// start, and its answer counts only while the two are equal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) struct ClaimEpoch(u64);

impl ClaimEpoch {
    /// The epoch after this one.
    pub(crate) fn following(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}
