//! The shared byte budget of the writers of the underlay.

/// Whether a charge fits the budget `limit`: the bytes already queued, `queued`, and the bytes of this charge,
/// `cost`, make no more than the limit. The sum that does not fit a `usize` does not fit the budget either.
pub(super) fn fits(queued: usize, cost: usize, limit: usize) -> bool {
    queued.checked_add(cost).is_some_and(|total| total <= limit)
}

#[cfg(kani)]
mod proofs;
