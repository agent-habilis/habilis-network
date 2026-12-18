//! The bytes and the order of the spooled blobs, and what the store budget removes.

use std::collections::HashMap;
use std::hash::Hash;

/// What the ledger needs to know of a spooled blob.
pub(super) trait Spooled {
    /// The bytes of the spool file.
    fn size(&self) -> u64;
    /// The order of the last registration or claim.
    fn seq(&self) -> u64;
    /// Stamps the order of a registration or claim.
    fn set_seq(&mut self, seq: u64);
}

/// The spooled blobs by key, behind a seam so a proof can use a small map.
pub(super) trait Entries {
    /// The key of a blob.
    type Key: Copy;
    /// A spooled blob.
    type Entry: Spooled;

    /// The blob under `key`, to change.
    fn get_mut(&mut self, key: &Self::Key) -> Option<&mut Self::Entry>;
    /// Stores `entry` under `key`; the blob that it replaces, if any, is returned.
    fn insert(&mut self, key: Self::Key, entry: Self::Entry) -> Option<Self::Entry>;
    /// Takes the blob under `key` out.
    fn remove(&mut self, key: &Self::Key) -> Option<Self::Entry>;
    /// How many blobs are stored.
    fn len(&self) -> usize;
    /// Every key with the order of its blob.
    fn orders(&self) -> impl Iterator<Item = (Self::Key, u64)>;
}

impl<Key: Copy + Eq + Hash, Entry: Spooled> Entries for HashMap<Key, Entry> {
    type Key = Key;
    type Entry = Entry;

    fn get_mut(&mut self, key: &Key) -> Option<&mut Entry> {
        HashMap::get_mut(self, key)
    }

    fn insert(&mut self, key: Key, entry: Entry) -> Option<Entry> {
        HashMap::insert(self, key, entry)
    }

    fn remove(&mut self, key: &Key) -> Option<Entry> {
        HashMap::remove(self, key)
    }

    fn len(&self) -> usize {
        HashMap::len(self)
    }

    fn orders(&self) -> impl Iterator<Item = (Key, u64)> {
        self.iter().map(|(key, entry)| (*key, entry.seq()))
    }
}

/// The two limits of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StoreBudget {
    /// The bytes of every spool file together.
    pub(super) bytes: u64,
    /// How many blobs.
    pub(super) entries: usize,
}

/// The blobs of the store, the bytes they hold together, and the order that the budget removes them in. The
/// bytes are the sum of the sizes of the blobs stored. A blob is at most the byte budget, so the blob that was
/// just registered is the newest and is never the one that the budget removes.
#[derive(Debug, Clone)]
pub(super) struct BlobLedger<Map> {
    /// The blobs, by key.
    pub(super) entries: Map,
    /// The bytes of every blob stored.
    pub(super) total_bytes: u64,
    /// The order that the next registration or claim gets.
    pub(super) next_seq: u64,
}

impl<Map: Entries> BlobLedger<Map> {
    /// A ledger that holds no blob.
    pub(super) fn new(entries: Map) -> Self {
        Self {
            entries,
            total_bytes: 0,
            next_seq: 0,
        }
    }

    /// Registers `entry` under `key`, which no blob holds (the store claims a spooled hash before it registers one), as
    /// the newest blob, then removes the oldest blobs until the store fits `budget`. Returns the blobs removed, so the
    /// caller unlinks their spool files.
    pub(super) fn register(
        &mut self,
        key: Map::Key,
        mut entry: Map::Entry,
        budget: StoreBudget,
    ) -> Vec<Map::Entry> {
        entry.set_seq(self.next_seq);
        self.next_seq += 1;
        let size = entry.size();
        let before = self.entries.insert(key, entry);
        debug_assert!(
            before.is_none(),
            "a blob is registered under a key that no blob holds"
        );
        self.total_bytes += size;
        self.evict_to_budget(budget)
    }

    /// Makes the blob under `key` the newest, and gives it to the caller to change.
    pub(super) fn touch(&mut self, key: &Map::Key) -> Option<&mut Map::Entry> {
        let seq = self.next_seq;
        let entry = self.entries.get_mut(key)?;
        entry.set_seq(seq);
        self.next_seq += 1;
        Some(entry)
    }

    /// Takes the blob under `key` out; the caller unlinks its spool file.
    pub(super) fn remove(&mut self, key: &Map::Key) -> Option<Map::Entry> {
        let entry = self.entries.remove(key)?;
        self.total_bytes -= entry.size();
        Some(entry)
    }

    /// Removes the oldest blob until the store is within `budget`.
    fn evict_to_budget(&mut self, budget: StoreBudget) -> Vec<Map::Entry> {
        let mut evicted: Vec<Map::Entry> = Vec::new();
        while self.total_bytes > budget.bytes || self.entries.len() > budget.entries {
            let Some((oldest, _)) = self.entries.orders().min_by_key(|(_, seq)| *seq) else {
                break;
            };
            evicted.extend(self.remove(&oldest));
        }
        evicted
    }
}

#[cfg(kani)]
mod proofs;
