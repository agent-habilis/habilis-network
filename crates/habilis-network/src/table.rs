//! A map seen through the few calls a bounded table makes of it, so that a proof can run the same code on a small
//! array and production runs it on a `HashMap`.

use std::collections::HashMap;
use std::hash::Hash;

/// The calls that a bounded table makes of its map.
pub(crate) trait Table<Key, Value> {
    /// The value of `key`, if it has one.
    fn get(&self, key: &Key) -> Option<&Value>;

    /// The value of `key` to change, if it has one.
    fn get_mut(&mut self, key: &Key) -> Option<&mut Value>;

    /// The entries, in no order.
    fn iter<'table>(&'table self) -> impl Iterator<Item = (&'table Key, &'table Value)>
    where
        Key: 'table,
        Value: 'table;

    /// Whether `key` has a value.
    fn contains_key(&self, key: &Key) -> bool {
        self.get(key).is_some()
    }

    /// Set the value of `key`, giving the value that it replaced.
    fn insert(&mut self, key: Key, value: Value) -> Option<Value>;

    /// Take the value of `key` out, giving it.
    fn remove(&mut self, key: &Key) -> Option<Value>;

    /// How many keys have a value.
    fn len(&self) -> usize;

    /// Drop every entry.
    fn clear(&mut self);

    /// Keep the entries that `keep` says yes to.
    fn retain(&mut self, keep: impl FnMut(&Key, &mut Value) -> bool);
}

impl<Key: Eq + Hash, Value> Table<Key, Value> for HashMap<Key, Value> {
    fn get(&self, key: &Key) -> Option<&Value> {
        HashMap::get(self, key)
    }

    fn get_mut(&mut self, key: &Key) -> Option<&mut Value> {
        HashMap::get_mut(self, key)
    }

    fn iter<'table>(&'table self) -> impl Iterator<Item = (&'table Key, &'table Value)>
    where
        Key: 'table,
        Value: 'table,
    {
        HashMap::iter(self)
    }

    fn insert(&mut self, key: Key, value: Value) -> Option<Value> {
        HashMap::insert(self, key, value)
    }

    fn remove(&mut self, key: &Key) -> Option<Value> {
        HashMap::remove(self, key)
    }

    fn len(&self) -> usize {
        HashMap::len(self)
    }

    fn clear(&mut self) {
        HashMap::clear(self);
    }

    fn retain(&mut self, keep: impl FnMut(&Key, &mut Value) -> bool) {
        HashMap::retain(self, keep);
    }
}

#[cfg(kani)]
pub(crate) mod vec_table;
