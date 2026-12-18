//! Kani proofs of the bounded FIFO set rules, over a bitset and a fixed queue in place of a hasher and
//! a `VecDeque`.

use std::borrow::Borrow;
use std::hash::Hash;

use crate::bounded_fifo_set::{FifoCore, Members, Order, Placed};

/// The items a proof uses: `0..ITEMS`.
const ITEMS: usize = 4;

/// Membership as one flag for each item.
#[derive(Debug, Clone)]
struct Flags {
    held: [bool; ITEMS],
}

impl Flags {
    fn new() -> Self {
        Self {
            held: [false; ITEMS],
        }
    }
}

impl Members<u8> for Flags {
    fn insert(&mut self, item: u8) -> bool {
        let slot = &mut self.held[usize::from(item)];
        let added = !*slot;
        *slot = true;
        added
    }

    fn remove<Query>(&mut self, item: &Query) -> bool
    where
        u8: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        for key in 0..ITEMS {
            let candidate = u8::try_from(key).expect("an item index fits a byte");
            let borrowed: &Query = candidate.borrow();
            if borrowed == item {
                let was = self.held[key];
                self.held[key] = false;
                return was;
            }
        }
        false
    }

    fn contains<Query>(&self, item: &Query) -> bool
    where
        u8: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        for key in 0..ITEMS {
            let candidate = u8::try_from(key).expect("an item index fits a byte");
            let borrowed: &Query = candidate.borrow();
            if borrowed == item {
                return self.held[key];
            }
        }
        false
    }

    fn len(&self) -> usize {
        let mut count = 0;
        for flag in self.held {
            count += usize::from(flag);
        }
        count
    }
}

/// The age order as a fixed array and a length, oldest first.
#[derive(Debug, Clone)]
struct Line {
    items: [u8; ITEMS + 1],
    length: usize,
}

impl Line {
    fn new() -> Self {
        Self {
            items: [0; ITEMS + 1],
            length: 0,
        }
    }
}

impl Order<u8> for Line {
    fn push_back(&mut self, item: u8) {
        self.items[self.length] = item;
        self.length += 1;
    }

    fn pop_front(&mut self) -> Option<u8> {
        if self.length == 0 {
            return None;
        }
        let first = self.items[0];
        for slot in 1..=ITEMS {
            if slot < self.length {
                self.items[slot - 1] = self.items[slot];
            }
        }
        self.length -= 1;
        Some(first)
    }

    fn remove<Query>(&mut self, item: &Query)
    where
        u8: Borrow<Query>,
        Query: Eq + ?Sized,
    {
        let mut kept = 0;
        for slot in 0..=ITEMS {
            let borrowed: &Query = self.items[slot].borrow();
            if slot < self.length && borrowed != item {
                self.items[kept] = self.items[slot];
                kept += 1;
            }
        }
        self.length = kept;
    }

    fn front(&self) -> Option<&u8> {
        (self.length > 0).then(|| &self.items[0])
    }

    fn len(&self) -> usize {
        self.length
    }
}

/// How many times item `key` is queued.
fn queued(line: &Line, key: u8) -> usize {
    let mut count = 0;
    for slot in 0..=ITEMS {
        count += usize::from(slot < line.length && line.items[slot] == key);
    }
    count
}

/// After any inserts and removes: a zero capacity is one, the members and the queue hold the same
/// items, once each, within the capacity; a repeat insert changes nothing (no recency bump); a new
/// item at a full set evicts exactly the oldest; a remove takes the item out of both halves.
#[kani::proof]
#[kani::unwind(8)]
fn the_members_and_the_age_order_stay_the_same_set_within_the_capacity() {
    let capacity: usize = kani::any_where(|capacity: &usize| *capacity <= 3);
    let mut core: FifoCore<u8, Flags, Line> = FifoCore::new(capacity, Flags::new(), Line::new());
    let room = capacity.max(1);

    for _ in 0..4 {
        let item: u8 = kani::any_where(|item: &u8| usize::from(*item) < ITEMS);
        let was_present = core.members.contains(&item);
        let order_before = core.order.clone();

        if kani::any() {
            let added = core.insert(item);
            assert_eq!(added, !was_present, "an insert is new exactly when absent");
            assert!(core.members.contains(&item), "an inserted item is held");
            if was_present {
                assert_eq!(
                    core.order.items, order_before.items,
                    "a repeat does not move the age order"
                );
                assert_eq!(
                    core.order.length, order_before.length,
                    "a repeat adds no entry"
                );
            } else if order_before.length == room {
                assert!(
                    !core.members.contains(&order_before.items[0]),
                    "a full set drops its oldest item for a new one"
                );
                assert_eq!(
                    core.order.front().copied(),
                    Some(if order_before.length > 1 {
                        order_before.items[1]
                    } else {
                        item
                    }),
                    "the next oldest becomes the oldest"
                );
            } else {
                let expected_front = order_before.front().copied().or(Some(item));
                assert_eq!(
                    core.order.front().copied(),
                    expected_front,
                    "room left, so no one is evicted"
                );
            }
        } else {
            assert_eq!(core.remove(&item), was_present, "a remove reports presence");
            assert!(!core.members.contains(&item), "a removed item is gone");
            let expected_front = if order_before.length == 0 {
                None
            } else if order_before.items[0] == item {
                (order_before.length > 1).then(|| order_before.items[1])
            } else {
                Some(order_before.items[0])
            };
            assert_eq!(
                core.order.front().copied(),
                expected_front,
                "the oldest after a remove is the oldest that is left"
            );
        }

        assert!(
            core.members.len() <= room,
            "the set never passes its capacity"
        );
        assert_eq!(
            core.members.len(),
            core.order.len(),
            "both halves count the same items"
        );
        for key in 0..ITEMS {
            assert_eq!(
                queued(
                    &core.order,
                    u8::try_from(key).expect("an item index fits a byte")
                ),
                usize::from(core.members.held[key]),
                "an item is queued once when held, and not at all otherwise"
            );
        }
    }
    kani::cover!(core.members.len() == room && room > 1, "the set fills up");
    kani::cover!(core.members.len() == 0, "the set ends empty");
}

/// An insert reports the item that it evicted: exactly the oldest, and only when the set was full and the item
/// was new. An item that was removed and inserted again holds one place, the newest, so it is not the next
/// one evicted.
#[kani::proof]
#[kani::unwind(8)]
fn an_insert_reports_the_oldest_it_evicted_and_a_reinserted_item_is_the_newest() {
    let capacity: usize = kani::any_where(|capacity: &usize| *capacity <= 3);
    let mut core: FifoCore<u8, Flags, Line> = FifoCore::new(capacity, Flags::new(), Line::new());
    let room = capacity.max(1);
    for _ in 0..3 {
        let item: u8 = kani::any_where(|item: &u8| usize::from(*item) < ITEMS);
        core.insert(item);
    }
    let gone: u8 = kani::any_where(|item: &u8| usize::from(*item) < ITEMS);
    core.remove(&gone);
    core.insert(gone);
    assert_eq!(
        core.order.items[core.order.length - 1],
        gone,
        "an item that is removed and inserted again is the newest, with no older place"
    );
    let oldest_before = core.order.front().copied();
    let was_full = core.order.length == room;
    let item: u8 = kani::any_where(|item: &u8| usize::from(*item) < ITEMS);
    let was_present = core.members.contains(&item);

    let placed = core.place(item);

    match placed {
        Placed::Present => assert!(was_present, "an item is present only if it was held"),
        Placed::Added => assert!(
            !was_present && !was_full,
            "an add with no eviction needs room and a new item"
        ),
        Placed::Evicted(out) => {
            assert!(
                !was_present && was_full,
                "an eviction needs a full set and a new item"
            );
            assert_eq!(Some(out), oldest_before, "the item that goes is the oldest");
            assert!(
                !core.members.contains(&out),
                "the evicted item is no longer held"
            );
        }
    }
    kani::cover!(matches!(placed, Placed::Evicted(_)), "an eviction");
    kani::cover!(placed == Placed::Added, "an add with room");
    kani::cover!(placed == Placed::Present, "a repeat");
}
