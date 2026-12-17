//! The member set of a bounded FIFO set under proof.

use std::array;
use std::borrow::Borrow;
use std::hash::Hash;

/// The most items a proof puts in the set: its capacity plus the item that triggers an eviction.
const SLOTS: usize = 4;

/// The membership half of the set, over four slots: the methods of `HashSet` that the set calls, with
/// no hasher and a length that a proof can bound.
#[derive(Debug, Clone)]
pub(super) struct VecSet<T> {
    slots: [Option<T>; SLOTS],
}

impl<T: Eq + Hash> VecSet<T> {
    pub(super) fn new() -> Self {
        Self {
            slots: array::from_fn(|_| None),
        }
    }

    pub(super) fn insert(&mut self, item: T) -> bool {
        if self.contains(&item) {
            return false;
        }
        for slot in &mut self.slots {
            if slot.is_none() {
                *slot = Some(item);
                break;
            }
        }
        true
    }

    pub(super) fn remove<Query>(&mut self, item: &Query) -> bool
    where
        T: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        for slot in &mut self.slots {
            if slot.as_ref().is_some_and(|held| held.borrow() == item) {
                *slot = None;
                return true;
            }
        }
        false
    }

    pub(super) fn contains<Query>(&self, item: &Query) -> bool
    where
        T: Borrow<Query>,
        Query: Eq + Hash + ?Sized,
    {
        for held in self.iter() {
            if held.borrow() == item {
                return true;
            }
        }
        false
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &T> {
        self.slots.iter().flatten()
    }

    pub(super) fn len(&self) -> usize {
        self.iter().count()
    }
}
