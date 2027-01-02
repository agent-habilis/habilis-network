//! An in-memory store: the reference implementation, and the one the
//! conformance suite drives first.
//!
//! This backend **does** own its bytes, unlike the origin that matters most in
//! production. It has nowhere else to put them, and that is the point of having
//! it: every rule the traits state can be checked here without a filesystem, a
//! browser, or a peer, so a conformance failure elsewhere is a backend bug
//! rather than an ambiguity in the contract.
//!
//! `Mutex` rather than `RefCell`, and that is the `?Send` bargain being settled
//! here rather than in the trait: futures are `?Send` so a browser can implement
//! one at all, and a caller that needs `Send` gets it from the backend. Every
//! lock below is taken and released without an await in between.

use std::collections::HashMap;
use std::iter::Enumerate;
use std::sync::Mutex;
use std::{future, slice};

use crate::ChunkError;
use crate::bind::Bind;

use crate::{
    ChunkHash, ChunkMap, ChunkSource, ChunkStore, Coverage, FileId, Live, PassLedger, Root,
    chunk_hash,
};

/// Poisoning is a panic in another thread, not a condition worth modelling
/// separately at every call site.
/// A store that keeps everything in memory and forgets it on drop.
///
/// # Examples
///
/// A new in-memory store holds no chunk.
///
/// ```
/// use habilis_network_chunks::InMemoryStore;
///
/// let store = InMemoryStore::new();
/// assert_eq!(store.stored_chunks(), 0);
/// ```
#[derive(Debug, Default)]
pub struct InMemoryStore {
    chunks: Mutex<HashMap<ChunkHash, Vec<u8>>>,
    maps: Mutex<HashMap<Root, ChunkMap>>,
    /// `key -> (size, mtime, root)`, the version gate.
    binds: Mutex<HashMap<String, Bind>>,
    /// The chunks taken while a reclamation pass was open.
    ledger: PassLedger,
}

impl InMemoryStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// How many distinct chunks are stored.
    ///
    /// Distinct, so two files sharing content count once — which is the whole
    /// dedup claim, and worth being able to assert directly.
    ///
    /// # Panics
    /// The internal lock was poisoned by a panic in another thread.
    #[must_use]
    pub fn stored_chunks(&self) -> usize {
        self.chunks.lock().expect("chunk lock").len()
    }
}

impl InMemoryStore {
    fn get_now(&self, hash: ChunkHash) -> Result<Option<Vec<u8>>, ChunkError> {
        Ok(self
            .chunks
            .lock()
            .map_err(|_| ChunkError::Poisoned("chunk"))?
            .get(&hash)
            .cloned())
    }

    fn has_now(&self, hash: ChunkHash) -> Result<bool, ChunkError> {
        Ok(self
            .chunks
            .lock()
            .map_err(|_| ChunkError::Poisoned("chunk"))?
            .contains_key(&hash))
    }

    fn map_now(&self, root: Root) -> Result<Option<ChunkMap>, ChunkError> {
        Ok(self
            .maps
            .lock()
            .map_err(|_| ChunkError::Poisoned("map"))?
            .get(&root)
            .cloned())
    }

    fn coverage_now(&self, root: Root) -> Result<Coverage, ChunkError> {
        let map = {
            let maps = self.maps.lock().map_err(|_| ChunkError::Poisoned("map"))?;
            maps.get(&root).cloned()
        };
        // A root this store has never seen covers nothing. Not an error: a peer
        // may ask about a file we have simply never been told about.
        let Some(map) = map else {
            return Ok(Coverage::empty(0));
        };
        let chunks = self
            .chunks
            .lock()
            .map_err(|_| ChunkError::Poisoned("chunk"))?;
        let mut coverage = Coverage::empty(map.len());
        let indexed_leaves: Enumerate<slice::Iter<'_, ChunkHash>> = map.leaves().iter().enumerate();
        for (index, leaf) in indexed_leaves {
            if chunks.contains_key(leaf) {
                coverage.insert(index);
            }
        }
        Ok(coverage)
    }

    fn bind_now(&self, file: &FileId) -> Result<Option<Root>, ChunkError> {
        let binds = self
            .binds
            .lock()
            .map_err(|_| ChunkError::Poisoned("bind"))?;
        // The version gate is `Bind::root_for`.
        Ok(binds.get(&file.key).and_then(|bind| bind.root_for(file)))
    }

    fn put_now(&self, hash: ChunkHash, bytes: &[u8]) -> Result<(), ChunkError> {
        // Verify before storing, always. A peer that sends bytes addressing
        // something else costs its own bandwidth and nothing of ours; storing
        // first and checking later would let it cost our disk too.
        let actual = chunk_hash(bytes);
        if actual != hash {
            return Err(ChunkError::Malformed(format!(
                "these bytes address {actual}, not {hash}"
            )));
        }
        self.chunks
            .lock()
            .map_err(|_| ChunkError::Poisoned("chunk"))?
            .insert(hash, bytes.to_vec());
        Ok(())
    }

    fn put_map_now(&self, map: &ChunkMap) -> Result<(), ChunkError> {
        let mut maps = self.maps.lock().map_err(|_| ChunkError::Poisoned("map"))?;
        maps.insert(map.root(), map.clone());
        Ok(())
    }

    fn set_bind_now(&self, file: &FileId, root: Root) -> Result<(), ChunkError> {
        self.binds
            .lock()
            .map_err(|_| ChunkError::Poisoned("bind"))?
            .insert(file.key.clone(), Bind::of(file, root));
        Ok(())
    }

    fn drop_map_now(&self, root: Root) -> Result<(), ChunkError> {
        let mut maps = self.maps.lock().map_err(|_| ChunkError::Poisoned("map"))?;
        maps.remove(&root);
        Ok(())
    }

    fn sweep_except_now(&self, live: &Live) -> Result<u64, ChunkError> {
        let mut chunks = self
            .chunks
            .lock()
            .map_err(|_| ChunkError::Poisoned("chunk"))?;
        let before = chunks.len();
        chunks.retain(|hash, _| live.contains(hash));
        Ok(u64::try_from(before - chunks.len()).unwrap_or(u64::MAX))
    }

    fn clear_now(&self, hashes: &[ChunkHash]) -> Result<(), ChunkError> {
        let mut chunks = self
            .chunks
            .lock()
            .map_err(|_| ChunkError::Poisoned("chunk"))?;
        for hash in hashes {
            chunks.remove(hash);
        }
        Ok(())
    }
}

impl ChunkSource for InMemoryStore {
    fn get(&self, hash: ChunkHash) -> impl Future<Output = Result<Option<Vec<u8>>, ChunkError>> {
        future::ready(self.get_now(hash))
    }

    fn has(&self, hash: ChunkHash) -> impl Future<Output = Result<bool, ChunkError>> {
        future::ready(self.has_now(hash))
    }

    fn map(&self, root: Root) -> impl Future<Output = Result<Option<ChunkMap>, ChunkError>> {
        future::ready(self.map_now(root))
    }

    fn coverage(&self, root: Root) -> impl Future<Output = Result<Coverage, ChunkError>> {
        future::ready(self.coverage_now(root))
    }

    fn bind(&self, file: &FileId) -> impl Future<Output = Result<Option<Root>, ChunkError>> {
        future::ready(self.bind_now(file))
    }
}

impl ChunkStore for InMemoryStore {
    fn ledger(&self) -> &PassLedger {
        &self.ledger
    }

    fn put_chunk(
        &self,
        hash: ChunkHash,
        bytes: &[u8],
    ) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.put_now(hash, bytes))
    }

    fn put_map(&self, map: &ChunkMap) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.put_map_now(map))
    }

    fn drop_map(&self, root: Root) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.drop_map_now(root))
    }

    fn set_bind(&self, file: &FileId, root: Root) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.set_bind_now(file, root))
    }

    fn sweep_except(&self, live: &Live) -> impl Future<Output = Result<u64, ChunkError>> {
        future::ready(self.sweep_except_now(live))
    }

    fn clear(&self, hashes: &[ChunkHash]) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.clear_now(hashes))
    }
}

#[cfg(test)]
mod tests {
    use std::pin;
    use std::task::{Context, Poll, Waker};

    use super::InMemoryStore;
    use crate::{ChunkStore, chunk_hash};

    #[test]
    fn two_chunks_with_the_same_content_count_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let store = InMemoryStore::default();
        assert_eq!(store.stored_chunks(), 0, "an empty store holds no chunk");

        for bytes in [b"one".as_slice(), b"two".as_slice(), b"one".as_slice()] {
            let mut put = pin::pin!(store.put(chunk_hash(bytes), bytes));
            let mut context = Context::from_waker(Waker::noop());
            assert!(
                matches!(put.as_mut().poll(&mut context), Poll::Ready(Ok(()))),
                "the in-memory put is ready"
            );
        }

        assert_eq!(
            store.stored_chunks(),
            2,
            "distinct contents count, a repeat does not"
        );
    }
}
