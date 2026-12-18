//! Kani proofs of the fate of a cell, for every count of forwards left.

use crate::cell::MAX_CELL_HOPS;
use crate::cell_fate::CellFate;

/// The limit is read before the destination: a count above it is refused for this node too.
#[kani::proof]
fn a_cell_over_the_limit_is_dropped_whoever_it_is_for() {
    let hops_left: u8 = kani::any();
    let for_this_node: bool = kani::any();
    kani::assume(hops_left > MAX_CELL_HOPS);

    assert_eq!(
        CellFate::of(hops_left, for_this_node),
        CellFate::OverLimit,
        "a count above the limit is refused before the destination is read"
    );
    kani::cover!(for_this_node, "an over-limit cell for this node");
}

/// A cell inside the limit that is for this node is delivered at any count, zero included. A cell for
/// another node is relayed exactly when it has a forward left.
#[kani::proof]
fn a_cell_inside_the_limit_is_delivered_or_relayed_by_its_forwards() {
    let hops_left: u8 = kani::any();
    let for_this_node: bool = kani::any();
    kani::assume(hops_left <= MAX_CELL_HOPS);

    let fate = CellFate::of(hops_left, for_this_node);

    if for_this_node {
        assert_eq!(
            fate,
            CellFate::Deliver,
            "a cell for this node is delivered at any count"
        );
    } else if hops_left == 0 {
        assert_eq!(
            fate,
            CellFate::NoForwardLeft,
            "a cell for another node with no forward left is dropped"
        );
    } else {
        assert_eq!(
            fate,
            CellFate::Relay {
                hops_left: hops_left - 1
            },
            "a cell for another node with a forward left is relayed with one forward fewer"
        );
    }
    kani::cover!(
        fate == CellFate::Deliver && hops_left == 0,
        "a cell lands on its destination with no forward left"
    );
}
