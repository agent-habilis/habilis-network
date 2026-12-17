//! Kani proofs of the link metric.

use crate::link_metric::LinkMetric;

/// The sum of two metrics is never below either one, and it is `INFINITE` exactly when an
/// operand is `INFINITE` or the exact sum reaches `u32::MAX`.
#[kani::proof]
fn the_sum_never_drops_and_is_infinite_exactly_at_the_saturation() {
    let left_cost: u32 = kani::any();
    let right_cost: u32 = kani::any();
    let left = LinkMetric::new(left_cost);
    let right = LinkMetric::new(right_cost);

    let sum = left.add(right);

    assert!(
        sum >= left && sum >= right,
        "a saturating sum cannot wrap around to a cheaper path"
    );
    let exact_sum = u64::from(left_cost) + u64::from(right_cost);
    let saturates = exact_sum >= u64::from(u32::MAX);
    let infinite_operand = left == LinkMetric::INFINITE || right == LinkMetric::INFINITE;
    assert_eq!(
        sum == LinkMetric::INFINITE,
        infinite_operand || saturates,
        "only an unusable operand or a saturated sum makes a path unusable"
    );
    assert_eq!(
        sum.is_usable(),
        !(infinite_operand || saturates),
        "usability follows the same rule as the infinite cost"
    );
    kani::cover!(
        !infinite_operand && !saturates,
        "two usable costs whose sum stays usable"
    );
    kani::cover!(
        !infinite_operand && saturates,
        "two usable costs whose sum saturates to the unusable cost"
    );
    kani::cover!(infinite_operand, "an operand that is already unusable");
}
