//! Kani proofs of the byte budget of the shard cache.

use crate::reassembly::shard_cache;

/// After an insert evicts the oldest groups, the cache is within its budget or holds one group, the
/// newest group is never evicted, and the bytes that remain are the sum of the groups that remain.
#[kani::proof]
#[kani::unwind(5)]
fn eviction_leaves_the_cache_within_budget_or_with_one_group() {
    let sizes: [usize; 3] = kani::any();
    let groups: usize = kani::any_where(|groups: &usize| (1..=sizes.len()).contains(groups));
    let budget: usize = kani::any();
    let mut total = 0usize;
    for size in &sizes[..groups] {
        let sum = total.checked_add(*size);
        kani::assume(sum.is_some());
        total = sum.unwrap_or(0);
    }

    let evicted =
        shard_cache::evicted_count(sizes[..groups].iter().copied(), groups, total, budget);

    let remaining_groups = groups - evicted;
    let remaining_bytes: usize = sizes[evicted..groups].iter().sum();
    assert!(remaining_groups >= 1, "the newest group always stays");
    assert!(
        remaining_bytes <= budget || remaining_groups == 1,
        "a cache over its budget holds exactly its newest group"
    );
    kani::cover!(evicted == 0, "a cache within its budget evicts nothing");
    kani::cover!(evicted == 1, "one group can be enough");
    kani::cover!(evicted == 2, "the oldest groups go first, down to one");
}

/// Eviction stops at the first group that brings the cache within budget: it never evicts a group
/// that it did not need to.
#[kani::proof]
#[kani::unwind(5)]
fn eviction_stops_as_soon_as_the_cache_fits() {
    let sizes: [usize; 3] = kani::any();
    let budget: usize = kani::any();
    let mut total = 0usize;
    for size in &sizes {
        let sum = total.checked_add(*size);
        kani::assume(sum.is_some());
        total = sum.unwrap_or(0);
    }

    let evicted = shard_cache::evicted_count(sizes.iter().copied(), sizes.len(), total, budget);

    if evicted > 0 {
        let before_last: usize = sizes[evicted - 1..].iter().sum();
        assert!(
            before_last > budget,
            "the last group evicted was needed to fit the budget"
        );
    }
    kani::cover!(evicted == 1, "one eviction is reachable");
}
