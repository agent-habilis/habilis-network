//! A map seen through the few calls a bounded table makes of it, so that a proof can run the same code on a small
//! array and production runs it on a `HashMap`.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hash};

/// The calls that a bounded table makes of its map.
///
/// # Examples
///
/// A `HashMap` is a table.
///
/// ```
/// use std::collections::HashMap;
///
/// use habilis_network_util::table::Table;
///
/// let mut seen: HashMap<u8, u32> = HashMap::new();
/// Table::insert(&mut seen, 1, 10);
/// assert_eq!(Table::get(&seen, &1), Some(&10));
/// assert!(Table::contains_key(&seen, &1));
/// ```
pub trait Table<Key, Value> {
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

    /// Whether no key has a value.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Drop every entry.
    fn clear(&mut self);

    /// Keep the entries that `keep` says yes to.
    fn retain(&mut self, keep: impl FnMut(&Key, &mut Value) -> bool);
}

impl<Key: Eq + Hash, Value, Hasher: BuildHasher> Table<Key, Value> for HashMap<Key, Value, Hasher> {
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
pub mod vec_table;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::Table;

    /// A `HashMap` is a table: it says whether it is empty, and gives its entries.
    #[test]
    fn a_hash_map_table_reports_its_emptiness_and_its_entries() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut seen: HashMap<u8, u32> = HashMap::new();
        assert!(Table::is_empty(&seen), "a new table is empty");
        assert_eq!(Table::insert(&mut seen, 1, 10), None, "a new key");
        assert!(!Table::is_empty(&seen), "a table with a key is not empty");
        let entries: Vec<(u8, u32)> = Table::iter(&seen)
            .map(|(key, value)| (*key, *value))
            .collect();
        assert_eq!(entries, [(1, 10)], "iter gives the entries");
    }
}
