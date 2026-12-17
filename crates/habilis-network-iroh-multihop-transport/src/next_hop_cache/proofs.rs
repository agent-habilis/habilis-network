//! Kani proofs of the bound of the next hop cache, on the length of the map alone.

use crate::next_hop_cache::{self, MAX_ENTRIES};

/// A map that holds at most the cap never holds more after it takes an entry: it starts again when it is full
/// and the entry is new.
#[kani::proof]
fn the_cache_never_holds_more_than_the_cap() {
    let len: usize = kani::any();
    let has_entry: bool = kani::any();
    kani::assume(len <= MAX_ENTRIES);

    let restarts = next_hop_cache::is_full_for_new(len, || has_entry);
    let kept = if restarts { 0 } else { len };
    let has_entry_now = has_entry && !restarts;
    let after = kept + usize::from(!has_entry_now);

    assert!(
        after <= MAX_ENTRIES,
        "taking one entry into a map within the cap leaves it within the cap"
    );
    kani::cover!(
        restarts && len == MAX_ENTRIES,
        "a new entry at a full map starts the map again"
    );
}

/// An entry that is held is a hit: it never makes the map start again, even at the cap.
#[kani::proof]
fn a_hit_at_the_cap_never_clears_the_map() {
    let len: usize = kani::any();
    kani::assume(len <= MAX_ENTRIES);

    assert!(
        !next_hop_cache::is_full_for_new(len, || true),
        "a held entry is read, whatever the length of the map"
    );
    kani::cover!(len == MAX_ENTRIES, "a hit at a full map");
}

/// A map below the cap never starts again, whether or not the entry is held: a miss alone is no reason to
/// wipe it.
#[kani::proof]
fn a_map_below_the_cap_never_clears() {
    let len: usize = kani::any();
    let has_entry: bool = kani::any();
    kani::assume(len < MAX_ENTRIES);

    assert!(
        !next_hop_cache::is_full_for_new(len, || has_entry),
        "a miss below the cap adds an entry and keeps the rest"
    );
    kani::cover!(!has_entry, "a miss below the cap");
}
