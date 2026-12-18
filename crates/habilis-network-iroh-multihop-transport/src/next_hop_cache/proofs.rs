//! Kani proofs of the next hop cache, run on an array with a cap of two.

use std::cell::Cell;

use habilis_network_util::table::Table;
use habilis_network_util::table::vec_table::VecTable;

use crate::next_hop_cache::{CacheKey, NextHopCache};

/// A cache of `u8` destinations, `u8` budgets and `u8` hops, with two places.
type Cache = NextHopCache<u8, u8, u8, VecTable<(u8, u8), u8>>;

/// A key of the proof: the generations are any numbers.
fn any_key() -> CacheKey {
    CacheKey {
        topology: kani::any(),
        gate: kani::any(),
    }
}

/// The cache holds the cap at most whatever is asked, and a hit never calls `compute`, a miss calls it once and
/// keeps its answer: the next ask of the same entry under the same key reads it. The caller that does not clear
/// the map is this very function, so the bound is the bound of the cache that production runs.
#[kani::proof]
#[kani::unwind(6)]
fn the_cache_holds_the_cap_at_most_and_computes_a_miss_once() {
    let mut cache = Cache::with_cap(2);
    let key = any_key();

    for _ in 0..4 {
        let (dst, budget): (u8, u8) = (
            kani::any_where(|dst: &u8| *dst < 3),
            kani::any_where(|budget: &u8| *budget < 2),
        );
        let held_before = cache.hops.get(&(dst, budget)).copied();
        let answer: u8 = kani::any();
        let calls = Cell::new(0_u8);

        let hop = cache.get_or_compute(key, dst, budget, || {
            calls.set(calls.get() + 1);
            answer
        });

        assert!(
            cache.hops.len() <= 2,
            "the cache never holds more than its cap"
        );
        match held_before {
            Some(held) => {
                assert_eq!(calls.get(), 0, "a hit computes nothing");
                assert_eq!(hop, held, "a hit gives the entry that is held");
            }
            None => {
                assert_eq!(calls.get(), 1, "a miss computes once");
                assert_eq!(hop, answer, "a miss gives what it computed");
                assert_eq!(
                    cache.hops.get(&(dst, budget)).copied(),
                    Some(answer),
                    "and keeps it"
                );
            }
        }
    }
    kani::cover!(cache.hops.len() == 2, "a full cache is reachable");
}

/// A hit at the cap never clears the map, and a new entry at the cap starts it again with that entry alone: the
/// stranger who names destinations that do not exist wipes the map and nothing else.
#[kani::proof]
#[kani::unwind(6)]
fn a_hit_at_the_cap_keeps_the_map_and_a_new_entry_at_the_cap_starts_it_again() {
    let mut cache = Cache::with_cap(2);
    let key = any_key();
    let _ = cache.get_or_compute(key, 0, 0, || 10);
    let _ = cache.get_or_compute(key, 1, 0, || 11);
    let hit: bool = kani::any();
    let dst: u8 = if hit { 0 } else { 2 };

    let _ = cache.get_or_compute(key, dst, 0, || 12);

    if hit {
        assert_eq!(cache.hops.len(), 2, "a hit at the cap keeps the map");
        assert_eq!(
            cache.hops.get(&(1, 0)).copied(),
            Some(11),
            "and the other entry"
        );
    } else {
        assert_eq!(
            cache.hops.len(),
            1,
            "a new entry at the cap starts the map again"
        );
        assert_eq!(
            cache.hops.get(&(2, 0)).copied(),
            Some(12),
            "with that entry alone"
        );
    }
    kani::cover!(hit, "a hit at the cap is reachable");
    kani::cover!(!hit, "a restart at the cap is reachable");
}

/// A key that is not the held one clears the map: no entry of an older table is read, and the first ask under the
/// new key computes.
#[kani::proof]
#[kani::unwind(6)]
fn a_new_key_clears_the_map_and_no_entry_of_an_older_table_is_read() {
    let mut cache = Cache::with_cap(2);
    let old = any_key();
    let new = any_key();
    let (dst, budget): (u8, u8) = (
        kani::any_where(|dst: &u8| *dst < 3),
        kani::any_where(|budget: &u8| *budget < 2),
    );
    let _ = cache.get_or_compute(old, dst, budget, || 1);
    let calls = Cell::new(0_u8);

    let hop = cache.get_or_compute(new, dst, budget, || {
        calls.set(calls.get() + 1);
        2
    });

    if old != new {
        assert_eq!(calls.get(), 1, "the first ask under a new key computes");
        assert_eq!(hop, 2, "and gives the new value, not the older one");
    } else {
        assert_eq!(calls.get(), 0, "the same key reads the entry");
        assert_eq!(hop, 1, "and gives it");
    }
    kani::cover!(old != new, "a new key is reachable");
}
