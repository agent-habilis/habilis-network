//! Kani proofs of the arithmetic of the ceiling, for every cap.

use crate::transport::ceiling;

/// The target of a batch is ninety percent of the cap rounded up, as the old product said it where that
/// product fits, and it never passes the cap and never overflows.
#[kani::proof]
fn the_batch_target_is_ninety_percent_rounded_up_and_never_overflows() {
    let cap: usize = kani::any();

    let target = ceiling::batch_target(cap);

    assert!(
        target <= cap,
        "a batch never evicts below nothing or keeps more than the cap"
    );
    if let Some(product) = cap.checked_mul(9) {
        assert_eq!(
            target,
            product.div_ceil(10),
            "it is the target that the product (cap * 9) divided by ten, rounded up, gave"
        );
    }
    kani::cover!(
        cap.checked_mul(9).is_none(),
        "a cap whose product with 9 overflows"
    );
    kani::cover!(
        cap % 10 != 0 && cap > 10,
        "a cap that is not a multiple of ten"
    );
}
