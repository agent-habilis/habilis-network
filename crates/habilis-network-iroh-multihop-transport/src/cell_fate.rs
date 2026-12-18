//! What a node does with a cell, before it looks at a route.

use crate::cell::MAX_CELL_HOPS;

/// The fate of a cell that arrived, from its forwards left and whether it is for this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CellFate {
    /// The cell claims more forwards than [`MAX_CELL_HOPS`]: it is dropped, whoever it is for.
    OverLimit,
    /// The cell is for this node: it is delivered, with no forward left too.
    Deliver,
    /// The cell is for another node and has no forward left: it is dropped.
    NoForwardLeft,
    /// The cell is for another node and has a forward left: this node picks its next hop, and the cell leaves with
    /// one forward fewer.
    Relay {
        /// The forwards that the cell has left after this one.
        hops_left: u8,
    },
}

impl CellFate {
    /// The fate of a cell with `hops_left` forwards left, for this node or for another one.
    pub(crate) fn of(hops_left: u8, for_this_node: bool) -> Self {
        if hops_left > MAX_CELL_HOPS {
            Self::OverLimit
        } else if for_this_node {
            Self::Deliver
        } else {
            match hops_left.checked_sub(1) {
                Some(after) => Self::Relay { hops_left: after },
                None => Self::NoForwardLeft,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CellFate;
    use crate::cell::MAX_CELL_HOPS;

    #[test]
    fn a_cell_for_this_node_arrives_with_no_forward_left() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            CellFate::of(0, true),
            CellFate::Deliver,
            "the last link lands"
        );
    }

    #[test]
    fn a_cell_over_the_limit_is_dropped_even_for_this_node() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            CellFate::of(MAX_CELL_HOPS + 1, true),
            CellFate::OverLimit,
            "the limit comes before the destination"
        );
    }

    #[test]
    fn a_cell_for_another_node_needs_a_forward_left() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(CellFate::of(0, false), CellFate::NoForwardLeft, "none left");
        assert_eq!(
            CellFate::of(1, false),
            CellFate::Relay { hops_left: 0 },
            "one left leaves none"
        );
        assert_eq!(
            CellFate::of(5, false),
            CellFate::Relay { hops_left: 4 },
            "a relay leaves one forward fewer"
        );
    }
}

#[cfg(kani)]
mod proofs;
