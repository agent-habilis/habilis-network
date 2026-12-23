//! Kani proofs of the byte budget, for every queue, charge and limit.

use crate::underlay::byte_budget;

/// A charge fits exactly when the queue and the charge together make no more than the limit, computed with no
/// overflow, so a sum past `usize` never fits; and a charge that fits still fits when it is smaller.
#[kani::proof]
fn a_charge_fits_exactly_when_the_exact_total_is_within_the_limit() {
    let queued: usize = kani::any();
    let cost: usize = kani::any();
    let smaller: usize = kani::any();
    let limit: usize = kani::any();
    kani::assume(smaller <= cost);

    let fits = byte_budget::fits(queued, cost, limit);

    let exact = u128::try_from(queued).expect("a usize fits a u128")
        + u128::try_from(cost).expect("a usize fits a u128");
    assert_eq!(
        fits,
        exact <= u128::try_from(limit).expect("a usize fits a u128"),
        "the charge fits when the exact total is within the limit"
    );
    if fits {
        assert!(
            byte_budget::fits(queued, smaller, limit),
            "a smaller charge fits wherever a larger one does"
        );
    }
    kani::cover!(fits, "a charge that fits");
    kani::cover!(
        !fits && queued.checked_add(cost).is_none(),
        "a sum past usize"
    );
    kani::cover!(
        !fits && queued.checked_add(cost).is_some(),
        "a total over the limit"
    );
}
