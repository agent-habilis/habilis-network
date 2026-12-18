//! Kani proofs of the counter snapshot of a browser session.

use crate::session_counts::SessionCounts;

/// The dropped total is the exact sum of the three routes, or the top of the range when the sum does not
/// fit, for every count: it never overflows and never goes below any one route.
#[kani::proof]
fn the_dropped_total_is_the_exact_sum_or_the_top_of_the_range() {
    let counts = SessionCounts {
        sent: kani::any(),
        dropped_queue_full: kani::any(),
        dropped_congested: kani::any(),
        dropped_refused: kani::any(),
    };

    let total = counts.dropped();

    let exact = u128::from(counts.dropped_queue_full)
        + u128::from(counts.dropped_congested)
        + u128::from(counts.dropped_refused);
    assert_eq!(
        u128::from(total),
        exact.min(u128::from(u64::MAX)),
        "the total is the sum, stopped at the top of the range"
    );
    assert!(
        total >= counts.dropped_queue_full
            && total >= counts.dropped_congested
            && total >= counts.dropped_refused,
        "the total is never below one of its routes"
    );
    kani::cover!(exact > u128::from(u64::MAX), "a sum past the range");
    kani::cover!(
        exact > 0 && exact <= u128::from(u64::MAX),
        "an ordinary sum"
    );
}
