//! How many links a cell may still cross from the node that holds it.

use crate::cell::MAX_CELL_HOPS;

/// The links that a cell may still cross from the node that holds it: the route search looks only
/// at paths of at most this many links, so a cell never takes a path that its forwards cannot
/// finish.
///
/// A cell that starts here crosses one link to its first hop and then up to [`MAX_CELL_HOPS`]
/// forwards, so [`HopBudget::ORIGIN`] is one more than the forwards. A relay that holds a cell with
/// `hops_left` forwards left may cross that many links: each forward is one link, and the last one
/// lands on the destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct HopBudget(u8);

impl HopBudget {
    /// The budget of a cell that starts at this node.
    pub(crate) const ORIGIN: Self = Self(MAX_CELL_HOPS + 1);

    /// The budget of a relayed cell that has `hops_left` forwards left.
    #[must_use]
    pub(crate) fn relayed(hops_left: u8) -> Self {
        Self(hops_left)
    }

    /// The links that the cell may still cross.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn links(self) -> u8 {
        self.0
    }

    /// The links that the cell may cross after the first one, or `None` when it may cross none: a node with no
    /// link left to cross has no next hop.
    #[must_use]
    pub(crate) fn after_first_link(self) -> Option<u8> {
        self.0.checked_sub(1)
    }
}

#[cfg(test)]
mod tests {
    use super::HopBudget;
    use crate::cell::MAX_CELL_HOPS;

    #[test]
    fn a_cell_that_starts_here_crosses_one_link_more_than_its_forwards() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            HopBudget::ORIGIN.links(),
            MAX_CELL_HOPS + 1,
            "the first link, then every forward"
        );
        assert_eq!(
            HopBudget::relayed(3).links(),
            3,
            "a relayed cell crosses one link per forward left"
        );
    }
}

#[cfg(kani)]
mod proofs;
