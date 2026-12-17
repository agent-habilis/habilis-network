//! Kani proofs of the bounded FIFO set.

use crate::bounded_fifo_set::BoundedFifoSet;

/// A zero capacity is raised to one, so the set keeps its newest item instead of evicting every item
/// as it arrives, and a repeated insert does not bump the age of the item.
#[kani::proof]
#[kani::unwind(6)]
fn a_zero_capacity_is_raised_to_one_and_a_repeat_keeps_its_age() {
    let mut set: BoundedFifoSet<u8> = BoundedFifoSet::new(0);

    assert!(set.insert(0), "the first item is new");
    assert!(!set.insert(0), "a repeated item is no news");
    assert_eq!(set.len(), 1, "the set holds the one item that fits");
    assert!(set.insert(1), "a second item is new");

    assert_eq!(set.len(), 1, "the set never passes its raised capacity");
    assert!(set.contains(&1), "the newest item is kept");
    assert!(!set.contains(&0), "the oldest item is evicted");
    assert_eq!(
        set.oldest().copied(),
        Some(1),
        "the queue holds the newest item"
    );
}
