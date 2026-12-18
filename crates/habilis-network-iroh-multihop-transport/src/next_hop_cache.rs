//! The next hop of each destination, kept while the tables that it came from do not change.

use std::collections::HashMap;
use std::marker::PhantomData;

use habilis_network_util::table::Table;

use crate::app_id::AppId;
use crate::hop_budget::HopBudget;
use crate::next_hop::NextHop;

/// What a cached next hop was computed from: the generation of the topology, and the generation of the states of
/// the hops under the gate. A value is current only while both are the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct CacheKey {
    pub(crate) topology: u64,
    pub(crate) gate: u64,
}

/// The most entries the cache holds. The forward protocol accepts a cell from any peer, so a stranger can name
/// destinations that do not exist, each an entry until the tables change; past the cap the map starts again.
const MAX_ENTRIES: usize = 4_096;

/// One map from destination and hop budget to the next hop, valid for one [`CacheKey`]. A different key clears
/// the map, so no entry of an older table is ever read. The budget is part of the entry: a cell with fewer links
/// left can need a shorter, dearer way than a cell that starts here.
///
/// The map is a parameter (`Hops`, a [`Table`]) so that a proof runs the cache on an array, with a small cap.
#[derive(Debug)]
pub(crate) struct NextHopCache<
    Dst = AppId,
    Budget = HopBudget,
    Hop = NextHop,
    Hops = HashMap<(Dst, Budget), Hop>,
> {
    key: CacheKey,
    cap: usize,
    hops: Hops,
    entries: PhantomData<(Dst, Budget, Hop)>,
}

impl<Dst, Budget, Hop, Hops> Default for NextHopCache<Dst, Budget, Hop, Hops>
where
    Hops: Default,
{
    fn default() -> Self {
        Self::with_cap(MAX_ENTRIES)
    }
}

impl<Dst, Budget, Hop, Hops: Default> NextHopCache<Dst, Budget, Hop, Hops> {
    /// A cache that holds `cap` entries at most.
    pub(crate) fn with_cap(cap: usize) -> Self {
        Self {
            key: CacheKey::default(),
            cap,
            hops: Hops::default(),
            entries: PhantomData,
        }
    }
}

impl<Dst, Budget, Hop, Hops> NextHopCache<Dst, Budget, Hop, Hops>
where
    Dst: Copy,
    Budget: Copy,
    Hop: Copy,
    Hops: Table<(Dst, Budget), Hop>,
{
    /// The next hop of `dst` within `budget` for `key`: the cached one, or the one that `compute` gives, which is
    /// then kept. The map starts again when `key` is not the one it holds, and when it holds the cap and the entry
    /// that comes is not one of them. A hit costs one lookup, and a miss below the cap one more.
    pub(crate) fn get_or_compute(
        &mut self,
        key: CacheKey,
        dst: Dst,
        budget: Budget,
        compute: impl FnOnce() -> Hop,
    ) -> Hop {
        if self.key != key {
            self.hops.clear();
            self.key = key;
        }
        let entry = (dst, budget);
        if let Some(&hop) = self.hops.get(&entry) {
            return hop;
        }
        if self.hops.len() >= self.cap {
            self.hops.clear();
        }
        let hop = compute();
        self.hops.insert(entry, hop);
        hop
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use iroh::SecretKey;

    use super::{CacheKey, NextHopCache};
    use crate::app_id::AppId;
    use crate::hop_budget::HopBudget;
    use crate::next_hop::NextHop;

    fn id(seed: u8) -> AppId {
        AppId::new(SecretKey::from_bytes(&[seed; 32]).public())
    }

    /// Asks for `dst` and counts the computations.
    fn ask(
        cache: &mut NextHopCache,
        key: CacheKey,
        dst: AppId,
        answer: NextHop,
        calls: &Cell<u32>,
    ) -> NextHop {
        cache.get_or_compute(key, dst, HopBudget::ORIGIN, || {
            calls.set(calls.get() + 1);
            answer
        })
    }

    /// The same key computes once for a destination, and each destination has its own value.
    #[test]
    fn a_next_hop_is_computed_once_for_one_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let (first, second, hop) = (id(1), id(2), id(3));
        let key = CacheKey {
            topology: 1,
            gate: 1,
        };
        let calls = Cell::new(0);
        let mut cache = NextHopCache::default();

        let computed = ask(&mut cache, key, first, NextHop::Forward(hop), &calls);
        let kept = ask(&mut cache, key, first, NextHop::Unreachable, &calls);
        let other = ask(&mut cache, key, second, NextHop::Unreachable, &calls);

        assert_eq!(
            (computed, kept),
            (NextHop::Forward(hop), NextHop::Forward(hop)),
            "the second ask reads the cache"
        );
        assert_eq!(
            other,
            NextHop::Unreachable,
            "another destination is computed"
        );
        assert_eq!(calls.get(), 2, "one computation for each destination");
    }

    /// A cached next hop is not used after the generation of the topology moved: the vector of the hop can have
    /// expired.
    #[test]
    fn a_next_hop_is_not_used_after_the_topology_moved() {
        let _guard = ::habilis_network_test_tracing::init();
        let (dst, hop) = (id(1), id(2));
        let calls = Cell::new(0);
        let mut cache = NextHopCache::default();
        let before = CacheKey {
            topology: 1,
            gate: 1,
        };
        ask(&mut cache, before, dst, NextHop::Forward(hop), &calls);

        let after = CacheKey {
            topology: 2,
            gate: 1,
        };
        let answer = ask(&mut cache, after, dst, NextHop::Unreachable, &calls);

        assert_eq!(answer, NextHop::Unreachable, "the old value is not read");
        assert_eq!(calls.get(), 2, "the value was computed again");
    }

    /// A cached next hop is not used after the set of refused hops moved: the gate refuses the hop now.
    #[test]
    fn a_next_hop_is_not_used_after_the_refused_set_moved() {
        let _guard = ::habilis_network_test_tracing::init();
        let (dst, hop) = (id(1), id(2));
        let calls = Cell::new(0);
        let mut cache = NextHopCache::default();
        let before = CacheKey {
            topology: 1,
            gate: 1,
        };
        ask(&mut cache, before, dst, NextHop::Forward(hop), &calls);

        let after = CacheKey {
            topology: 1,
            gate: 2,
        };
        let answer = ask(&mut cache, after, dst, NextHop::Unreachable, &calls);

        assert_eq!(answer, NextHop::Unreachable, "the old value is not read");
        assert_eq!(calls.get(), 2, "the value was computed again");
    }

    /// Below its cap the cache keeps every entry: a destination asked again is a hit, and only the entry that finds the map full
    /// starts it again.
    #[test]
    fn a_cache_below_its_cap_keeps_what_it_holds_and_a_full_one_starts_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let key = CacheKey {
            topology: 1,
            gate: 1,
        };
        let mut cache: NextHopCache = NextHopCache::with_cap(3);
        let calls = Cell::new(0);
        for seed in 1..=3 {
            ask(&mut cache, key, id(seed), NextHop::Unreachable, &calls);
        }
        assert_eq!(calls.get(), 3, "three destinations, three computations");

        for seed in 1..=3 {
            ask(&mut cache, key, id(seed), NextHop::Unreachable, &calls);
        }
        assert_eq!(
            calls.get(),
            3,
            "a cache at its cap still answers the entries it holds"
        );

        ask(&mut cache, key, id(4), NextHop::Unreachable, &calls);
        assert_eq!(
            cache.hops.len(),
            1,
            "a new entry at the cap starts the map again"
        );
        ask(&mut cache, key, id(1), NextHop::Unreachable, &calls);
        assert_eq!(
            calls.get(),
            5,
            "an entry dropped by the restart is computed again"
        );
    }

    /// A flood of destinations that do not exist cannot grow the cache past its cap: past it the map starts again,
    /// and a destination asked again is computed again.
    #[test]
    fn the_cache_holds_at_most_its_cap() {
        let _guard = ::habilis_network_test_tracing::init();
        let key = CacheKey {
            topology: 1,
            gate: 1,
        };
        let mut cache: NextHopCache = NextHopCache::default();
        for index in 0..=super::MAX_ENTRIES {
            let mut bytes = [7_u8; 32];
            bytes[..8].copy_from_slice(&(index as u64).to_le_bytes());
            let dst = AppId::new(SecretKey::from_bytes(&bytes).public());
            let _ = cache.get_or_compute(key, dst, HopBudget::ORIGIN, || NextHop::Unreachable);
        }
        assert!(
            cache.hops.len() <= super::MAX_ENTRIES,
            "the cache holds {} entries, more than its cap",
            cache.hops.len()
        );
    }
}
