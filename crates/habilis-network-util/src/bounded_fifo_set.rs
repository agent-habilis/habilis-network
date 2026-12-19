//! A fixed-capacity set with FIFO eviction: the bounded building block for
//! long-lived state sets (`EventLoopState::known_endpoints`, `quiet`) so they
//! cannot grow without limit under churn / a sybil stream of one-shot ids.
//!
//! Pairs a `HashSet` (membership / O(1) lookup) with a `VecDeque` (insertion
//! order / eviction). Re-inserting an existing entry is a no-op (no recency
//! bump — recency isn't load-bearing for any caller, only "have we seen
//! this"). A caller that wants the opposite answer — "was this a duplicate" —
//! negates [`insert`](BoundedFifoSet::insert); the engine's message dedup does
//! exactly that.

use std::borrow::Borrow;
use std::collections::{HashSet, VecDeque};
use std::hash::Hash;
use std::marker::PhantomData;

/// A set that holds at most `capacity` items. When an insert goes past the limit, the oldest item
/// is dropped.
///
/// # Examples
///
/// A full set forgets its oldest item when a new one arrives.
///
/// ```
/// use habilis_network_util::bounded_fifo_set::BoundedFifoSet;
///
/// let mut set = BoundedFifoSet::new(2);
/// assert!(set.insert(1));
/// assert!(set.insert(2));
/// assert!(set.insert(3));
/// assert!(!set.contains(&1));
/// assert_eq!(set.len(), 2);
/// ```
#[derive(Debug, Clone)]
pub struct BoundedFifoSet<T> {
    core: FifoCore<T, HashSet<T>, VecDeque<T>>,
}

impl<T: Clone + Eq + Hash> BoundedFifoSet<T> {
    /// A capacity of 0 is raised to 1.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            core: FifoCore::new(capacity, HashSet::new(), VecDeque::new()),
        }
    }

    /// Insert `item`; `true` if newly added, `false` if already present.
    /// Evicts the oldest entry when this pushes past `capacity`.
    pub fn insert(&mut self, item: T) -> bool {
        self.core.insert(item)
    }

    /// Insert `item` and return the item that this evicted, if any. An item that is already present
    /// changes nothing and evicts nothing. The caller that owns state for each item releases the state
    /// of the evicted one.
    ///
    /// # Examples
    ///
    /// The oldest item comes back when a full set takes a new one.
    ///
    /// ```
    /// use habilis_network_util::bounded_fifo_set::BoundedFifoSet;
    ///
    /// let mut set = BoundedFifoSet::new(2);
    /// assert_eq!(set.insert_evicting(1), None);
    /// assert_eq!(set.insert_evicting(2), None);
    /// assert_eq!(set.insert_evicting(2), None);
    /// assert_eq!(set.insert_evicting(3), Some(1));
    /// ```
    pub fn insert_evicting(&mut self, item: T) -> Option<T> {
        match self.core.place(item) {
            Placed::Evicted(oldest) => Some(oldest),
            Placed::Present | Placed::Added => None,
        }
    }

    /// Remove `item`, keeping the eviction queue consistent. `true` if present.
    pub fn remove<Query>(&mut self, item: &Query) -> bool
    where
        T: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        self.core.remove(item)
    }

    /// Whether the set holds the item.
    pub fn contains<Query>(&self, item: &Query) -> bool
    where
        T: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        self.core.contains(item)
    }

    /// The items, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.core.members.iter()
    }

    /// The item that the next eviction drops: the oldest.
    #[must_use]
    pub fn oldest(&self) -> Option<&T> {
        self.core.oldest()
    }

    #[must_use]
    /// The number of items.
    pub fn len(&self) -> usize {
        self.core.len()
    }

    #[must_use]
    /// Whether the set holds no items.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The membership half of the set: what the core asks of a `HashSet`, so a proof can give it a small
/// array in place of a hasher.
trait Members<Item> {
    fn insert(&mut self, item: Item) -> bool;
    fn remove<Query>(&mut self, item: &Query) -> bool
    where
        Item: Borrow<Query>,
        Query: Eq + Hash + ?Sized;
    fn contains<Query>(&self, item: &Query) -> bool
    where
        Item: Borrow<Query>,
        Query: Eq + Hash + ?Sized;
    fn len(&self) -> usize;
}

/// The age half of the set: what the core asks of a `VecDeque`.
trait Order<Item> {
    fn push_back(&mut self, item: Item);
    fn pop_front(&mut self) -> Option<Item>;
    fn remove<Query>(&mut self, item: &Query)
    where
        Item: Borrow<Query>,
        Query: Eq + ?Sized;
    fn front(&self) -> Option<&Item>;
    fn len(&self) -> usize;
}

impl<Item: Eq + Hash> Members<Item> for HashSet<Item> {
    fn insert(&mut self, item: Item) -> bool {
        HashSet::insert(self, item)
    }

    fn remove<Query>(&mut self, item: &Query) -> bool
    where
        Item: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        HashSet::remove(self, item)
    }

    fn contains<Query>(&self, item: &Query) -> bool
    where
        Item: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        HashSet::contains(self, item)
    }

    fn len(&self) -> usize {
        HashSet::len(self)
    }
}

impl<Item> Order<Item> for VecDeque<Item> {
    fn push_back(&mut self, item: Item) {
        VecDeque::push_back(self, item);
    }

    fn pop_front(&mut self) -> Option<Item> {
        VecDeque::pop_front(self)
    }

    fn remove<Query>(&mut self, item: &Query)
    where
        Item: Borrow<Query>,
        Query: Eq + ?Sized,
    {
        self.retain(|queued| queued.borrow() != item);
    }

    fn front(&self) -> Option<&Item> {
        VecDeque::front(self)
    }

    fn len(&self) -> usize {
        VecDeque::len(self)
    }
}

/// What an insert did to the set.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Placed<Item> {
    /// The item was held already: nothing changed.
    Present,
    /// The item was added, and there was room.
    Added,
    /// The item was added, and the oldest item went out for it.
    Evicted(Item),
}

/// The rules of the set, over any membership and age structure: the capacity clamp, the insert that
/// evicts the oldest, and the remove that keeps both halves in step.
#[derive(Debug, Clone)]
struct FifoCore<Item, Set, Queue> {
    capacity: usize,
    members: Set,
    order: Queue,
    item: PhantomData<Item>,
}

impl<Item: Clone + Eq + Hash, Set: Members<Item>, Queue: Order<Item>> FifoCore<Item, Set, Queue> {
    fn new(capacity: usize, members: Set, order: Queue) -> Self {
        Self {
            // Clamp to >= 1 (mirrors `BoundedIdSet`): a 0 capacity would make
            // every insert immediately evict itself, leaving the set
            // permanently empty while reporting inserts as "new" — silently
            // broken membership.
            capacity: capacity.max(1),
            members,
            order,
            item: PhantomData,
        }
    }

    fn insert(&mut self, item: Item) -> bool {
        !matches!(self.place(item), Placed::Present)
    }

    fn place(&mut self, item: Item) -> Placed<Item> {
        if !self.members.insert(item.clone()) {
            return Placed::Present;
        }
        self.order.push_back(item);
        if self.order.len() > self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.members.remove(&oldest);
            return Placed::Evicted(oldest);
        }
        Placed::Added
    }

    fn contains<Query>(&self, item: &Query) -> bool
    where
        Item: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        Members::contains(&self.members, item)
    }

    fn oldest(&self) -> Option<&Item> {
        self.order.front()
    }

    fn len(&self) -> usize {
        Members::len(&self.members)
    }

    fn remove<Query>(&mut self, item: &Query) -> bool
    where
        Item: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        if self.members.remove(item) {
            self.order.remove(item);
            true
        } else {
            false
        }
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::BoundedFifoSet;

    #[test]
    fn insert_reports_novelty_and_dedupes() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut set = BoundedFifoSet::new(8);
        assert!(set.insert(1u32), "first insert is new");
        assert!(!set.insert(1u32), "re-insert is a dup, no-op");
        assert_eq!(
            set.len(),
            1,
            "inserting a duplicate reports no novelty and keeps one entry"
        );
    }

    #[test]
    fn evicts_oldest_past_capacity() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut set = BoundedFifoSet::new(3);
        for value in 0..3u32 {
            set.insert(value);
        }
        // Pushing a 4th evicts the oldest (0), FIFO; length stays capped.
        assert!(set.insert(99), "a new entry is novel past capacity");
        assert_eq!(set.len(), 3, "the set keeps its capacity of three");
        assert!(!set.contains(&0), "oldest evicted");
        assert!(
            set.contains(&99) && set.contains(&2),
            "the newest entry and the newest survivor are kept"
        );
    }

    #[test]
    fn stays_capped_under_churn() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut set = BoundedFifoSet::new(10);
        for value in 0..1000u32 {
            set.insert(value);
        }
        assert_eq!(set.len(), 10, "never exceeds capacity");
    }

    #[test]
    fn remove_clears_set_and_order() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut set = BoundedFifoSet::new(8);
        set.insert(1u32);
        set.insert(2u32);
        assert!(set.remove(&1), "removing an entry clears it from the set");
        assert!(!set.contains(&1), "a removed entry is no longer contained");
        assert!(!set.remove(&1), "second remove is a no-op");
        // Re-inserting the removed value works (order queue stayed consistent).
        assert!(set.insert(1u32), "a removed entry can be inserted again");
        assert_eq!(set.len(), 2, "the set holds two entries after the reinsert");
    }

    #[test]
    fn zero_capacity_is_clamped_to_one() {
        let _guard = ::habilis_network_test_tracing::init();
        // A 0 capacity must not yield a set that holds nothing yet reports
        // inserts as new: it's clamped to 1, so membership actually works.
        let mut set = BoundedFifoSet::new(0);
        assert!(set.insert(7u32), "first insert is new");
        assert!(set.contains(&7), "the inserted item is actually retained");
        assert_eq!(set.len(), 1, "zero capacity is clamped to one entry");
    }

    #[test]
    fn remove_by_borrowed_form() {
        let _guard = ::habilis_network_test_tracing::init();
        // The `Borrow<Q>` bound lets a `String` set be queried/removed by `&str`.
        let mut set: BoundedFifoSet<String> = BoundedFifoSet::new(4);
        set.insert("alice".to_owned());
        assert!(set.contains("alice"), "a borrowed key is contained");
        assert!(set.remove("alice"), "a borrowed key removes its entry");
        assert!(set.is_empty(), "removing the only entry empties the set");
    }
}

#[cfg(test)]
mod eviction_tests {
    use super::BoundedFifoSet;

    /// A set that holds items reports them: its length, its emptiness, its items and its oldest.
    #[test]
    fn a_set_reports_what_it_holds() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut set = BoundedFifoSet::new(3);
        assert!(set.is_empty(), "a new set is empty");
        assert_eq!(set.insert_evicting(1), None, "room for the first");
        assert_eq!(set.insert_evicting(2), None, "room for the second");
        assert!(!set.is_empty(), "a set with items is not empty");
        assert_eq!(set.len(), 2, "two items");
        let mut items: Vec<i32> = set.iter().copied().collect();
        items.sort_unstable();
        assert_eq!(items, [1, 2], "iter gives the items");
        assert_eq!(set.oldest(), Some(&1), "the oldest is the first in");
    }

    /// Removing an item keeps the queue of eviction in step: the item that was removed is not evicted later in place of an older one.
    #[test]
    fn removing_an_item_keeps_the_others_in_their_order() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut set = BoundedFifoSet::new(3);
        for item in [1, 2, 3] {
            let _ = set.insert_evicting(item);
        }
        assert!(set.remove(&2), "the item was there");
        assert_eq!(set.oldest(), Some(&1), "the oldest is still 1");
        assert_eq!(set.len(), 2, "one item left the set");
        assert_eq!(
            set.insert_evicting(4),
            None,
            "the freed place takes the new item"
        );
        assert_eq!(
            set.insert_evicting(5),
            Some(1),
            "the full set evicts the oldest that is left"
        );
        assert!(!set.remove(&2), "a removed item is not there again");
    }
}
