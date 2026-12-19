//! A table on a small array, for the proofs.

use super::Table;

/// The most entries of a proof table.
const SLOTS: usize = 3;

/// A table of at most [`SLOTS`] entries, searched in order. An array and no heap, so that a proof stays small.
#[derive(Debug)]
pub struct VecTable<Key, Value> {
    slots: [Option<(Key, Value)>; SLOTS],
}

impl<Key, Value> Default for VecTable<Key, Value> {
    fn default() -> Self {
        Self {
            slots: [None, None, None],
        }
    }
}

impl<Key: PartialEq + Copy, Value: Copy> Table<Key, Value> for VecTable<Key, Value> {
    fn get(&self, key: &Key) -> Option<&Value> {
        for slot in &self.slots {
            if let Some((held, value)) = slot
                && held == key
            {
                return Some(value);
            }
        }
        None
    }

    fn get_mut(&mut self, key: &Key) -> Option<&mut Value> {
        for slot in &mut self.slots {
            if let Some((held, value)) = slot
                && held == key
            {
                return Some(value);
            }
        }
        None
    }

    fn iter<'table>(&'table self) -> impl Iterator<Item = (&'table Key, &'table Value)>
    where
        Key: 'table,
        Value: 'table,
    {
        self.slots
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(key, value)| (key, value)))
    }

    fn insert(&mut self, key: Key, value: Value) -> Option<Value> {
        let mut free = None;
        for (index, slot) in self.slots.iter_mut().enumerate() {
            match slot {
                Some((held, old)) if *held == key => {
                    let replaced = *old;
                    *old = value;
                    return Some(replaced);
                }
                None if free.is_none() => free = Some(index),
                Some(_) | None => {}
            }
        }
        // A HashMap grows where this table cannot: a proof that fills it past its slots would prove a cap that the code
        // lacks, so the full table stops the proof.
        assert!(free.is_some(), "a new key went into a full proof table");
        if let Some(index) = free {
            self.slots[index] = Some((key, value));
        }
        None
    }

    fn remove(&mut self, key: &Key) -> Option<Value> {
        for slot in &mut self.slots {
            if let Some((held, value)) = slot
                && held == key
            {
                let taken = *value;
                *slot = None;
                return Some(taken);
            }
        }
        None
    }

    fn len(&self) -> usize {
        let mut count = 0;
        for slot in &self.slots {
            count += usize::from(slot.is_some());
        }
        count
    }

    fn clear(&mut self) {
        for slot in &mut self.slots {
            *slot = None;
        }
    }

    fn retain(&mut self, mut keep: impl FnMut(&Key, &mut Value) -> bool) {
        for slot in &mut self.slots {
            if let Some((key, value)) = slot
                && !keep(key, value)
            {
                *slot = None;
            }
        }
    }
}
