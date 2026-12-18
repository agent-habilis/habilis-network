//! Kani proofs of the budget of a cell, for every count of links.

use crate::cell::MAX_CELL_HOPS;
use crate::hop_budget::HopBudget;

/// A budget of no link has no link after the first, and any other budget has one fewer: so a topology asked
/// for the next hop of a cell with no link left answers that there is none.
#[kani::proof]
fn a_budget_has_a_link_after_the_first_exactly_when_it_has_two_links_to_start() {
    let hops_left: u8 = kani::any();

    let budget = HopBudget::relayed(hops_left);

    assert_eq!(
        budget.after_first_link(),
        hops_left.checked_sub(1),
        "the links after the first are one fewer than the links, and none when there are none"
    );
    assert_eq!(
        HopBudget::ORIGIN.after_first_link(),
        Some(MAX_CELL_HOPS),
        "a cell that starts here crosses its forwards after the first link"
    );
    kani::cover!(hops_left == 0, "a cell with no link left");
    kani::cover!(hops_left > 0, "a cell with a link left");
}
