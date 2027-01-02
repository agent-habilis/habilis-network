use std::collections::HashSet;

use crate::pass_ledger::Taken;
use crate::{ChunkError, ChunkHash, ChunkStore, Root};

/// One reclamation pass over a store, between its start and its sweep.
///
/// A pass is a value. [`ChunkStore::start_marking`] makes one with nothing marked, [`Marking::mark`]
/// names the roots that stay, and [`Marking::sweep`] consumes it and deletes every chunk that no marked
/// root names. A sweep needs the pass that marked, and a pass sweeps once, so a sweep that no pass
/// preceded, which would delete every chunk, and a second sweep, which would delete what the first kept,
/// are not programs that compile.
///
/// # Examples
///
/// A pass marks what stays and sweeps the rest.
///
/// ```
/// use habilis_network_chunks::{ChunkError, ChunkStore, InMemoryStore, Root};
///
/// # async fn demo(store: &InMemoryStore, kept: Root) -> Result<u64, ChunkError> {
/// let mut pass = store.start_marking();
/// pass.mark(kept).await?;
/// pass.sweep().await
/// # }
/// ```
///
/// A pass is spent by its sweep, so a second sweep does not compile.
///
/// ```compile_fail
/// use habilis_network_chunks::{ChunkError, ChunkStore, InMemoryStore};
///
/// # async fn demo(store: &InMemoryStore) -> Result<(), ChunkError> {
/// let pass = store.start_marking();
/// pass.sweep().await?;
/// pass.sweep().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
#[must_use = "a pass that is not swept reclaims nothing"]
pub struct Marking<'store, Store: ChunkStore> {
    store: &'store Store,
    live: Live,
    /// The number of this pass in the ledger of the store.
    id: u64,
}

/// The chunks that a pass marked, which a sweep keeps. Only a [`Marking`] builds one, so a store cannot be swept
/// with a set that no pass made: `sweep_except(&HashSet::new())`, which would delete every chunk, does not compile.
///
/// # Examples
///
/// The set has no constructor outside the crate.
///
/// ```compile_fail
/// use habilis_network_chunks::Live;
///
/// let none = Live::default();
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct Live {
    marked: HashSet<ChunkHash>,
    /// The chunks that the store took after the pass began: in no marked root yet, and not garbage.
    /// Shared with the ledger until the pass is dropped, so it also holds what the store takes while the sweep runs.
    taken: Taken,
}

impl Live {
    /// Whether the sweep keeps `hash`: the pass marked it, or the store took it while the pass was open, which lasts until the
    /// sweep has deleted.
    ///
    /// # Panics
    /// When another thread panicked while it held the set of the chunks that the store took.
    #[must_use]
    pub fn contains(&self, hash: &ChunkHash) -> bool {
        self.marked.contains(hash) || self.taken.lock().expect("the taken lock").contains(hash)
    }
}

impl<'store, Store: ChunkStore> Marking<'store, Store> {
    /// A pass over `store` with nothing marked yet. [`ChunkStore::start_marking`] is the way in. The store notes every
    /// chunk that it takes from now on, so the sweep keeps it.
    pub(crate) fn new(store: &'store Store) -> Self {
        let (id, taken) = store.ledger().begin();
        Self {
            store,
            live: Live {
                marked: HashSet::new(),
                taken,
            },
            id,
        }
    }

    /// Mark every chunk of `root` as live for this pass.
    ///
    /// **Derive the set of roots from persisted maps, never from an in-memory held-set.** A set that
    /// lost an entry to a reload would make the sweep delete live data.
    ///
    /// # Errors
    /// [`ChunkError::Malformed`] when the store holds no chunk map for `root`, which means the live
    /// set came from something other than the persisted maps.
    pub async fn mark(&mut self, root: Root) -> Result<(), ChunkError> {
        let map = self.store.map(root).await?.ok_or_else(|| {
            ChunkError::Malformed(
                "cannot mark a root with no stored chunk map — derive the live set \
                 from persisted maps, never from an in-memory held-set"
                    .to_owned(),
            )
        })?;
        self.live.marked.extend(map.leaves().iter().copied());
        Ok(())
    }

    /// Delete every chunk that no marked root names, returning the count. The pass is spent.
    ///
    /// # Errors
    /// Whatever the backend raises while it deletes.
    pub async fn sweep(self) -> Result<u64, ChunkError> {
        // The pass stays open through the deletion: its drop ends it. A chunk that a writer notes after the store lists
        // and before it deletes is in `taken`, and so is kept.
        self.store.sweep_except(&self.live).await
    }
}

impl<Store: ChunkStore> Drop for Marking<'_, Store> {
    /// A pass that is dropped, or swept, is no longer open: the ledger stops noting for it. A swept pass ends here, after its deletion.
    fn drop(&mut self) {
        self.store.ledger().finish(self.id);
    }
}

#[cfg(test)]
mod tests {
    use std::pin;
    use std::task::{Context, Poll, Waker};

    use crate::{
        ChunkError, ChunkHash, ChunkMap, ChunkSource, ChunkStore, Coverage, FileId, InMemoryStore,
        Live, PassLedger, Root, chunk_hash,
    };

    /// A store that writes a chunk of its own in the middle of a sweep, as a writer on another thread would.
    struct RacingStore {
        inner: InMemoryStore,
        late: (ChunkHash, &'static [u8]),
    }

    impl ChunkSource for RacingStore {
        fn get(
            &self,
            hash: ChunkHash,
        ) -> impl Future<Output = Result<Option<Vec<u8>>, ChunkError>> {
            self.inner.get(hash)
        }
        fn has(&self, hash: ChunkHash) -> impl Future<Output = Result<bool, ChunkError>> {
            self.inner.has(hash)
        }
        fn map(&self, root: Root) -> impl Future<Output = Result<Option<ChunkMap>, ChunkError>> {
            self.inner.map(root)
        }
        fn coverage(&self, root: Root) -> impl Future<Output = Result<Coverage, ChunkError>> {
            self.inner.coverage(root)
        }
        fn bind(&self, file: &FileId) -> impl Future<Output = Result<Option<Root>, ChunkError>> {
            self.inner.bind(file)
        }
    }

    impl ChunkStore for RacingStore {
        fn ledger(&self) -> &PassLedger {
            self.inner.ledger()
        }
        fn put_chunk(
            &self,
            hash: ChunkHash,
            bytes: &[u8],
        ) -> impl Future<Output = Result<(), ChunkError>> {
            self.inner.put_chunk(hash, bytes)
        }
        fn put_map(&self, map: &ChunkMap) -> impl Future<Output = Result<(), ChunkError>> {
            self.inner.put_map(map)
        }
        fn drop_map(&self, root: Root) -> impl Future<Output = Result<(), ChunkError>> {
            self.inner.drop_map(root)
        }
        fn set_bind(
            &self,
            file: &FileId,
            root: Root,
        ) -> impl Future<Output = Result<(), ChunkError>> {
            self.inner.set_bind(file, root)
        }
        async fn sweep_except(&self, live: &Live) -> Result<u64, ChunkError> {
            // A put on another thread, after the sweep began and before it deletes.
            self.put(self.late.0, self.late.1).await?;
            self.inner.sweep_except(live).await
        }
        fn clear(&self, hashes: &[ChunkHash]) -> impl Future<Output = Result<(), ChunkError>> {
            self.inner.clear(hashes)
        }
    }

    /// Run one body that never parks: every future of the in-memory store is ready.
    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin::pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("a store future parked; this test has no reactor"),
        }
    }

    #[test]
    fn a_pass_is_open_until_it_is_swept_or_dropped() {
        let _guard = ::habilis_network_test_tracing::init();
        let store = InMemoryStore::default();

        let dropped = store.start_marking();
        assert_eq!(store.ledger().open_passes(), 1, "a started pass is open");
        drop(dropped);
        assert_eq!(store.ledger().open_passes(), 0, "a dropped pass is closed");

        let swept = store.start_marking();
        block_on(swept.sweep()).expect("a sweep");
        assert_eq!(store.ledger().open_passes(), 0, "a swept pass is closed");
    }

    #[test]
    fn a_chunk_put_while_the_sweep_runs_survives_it() {
        block_on(a_chunk_put_while_the_sweep_runs_survives_it_body());
    }

    async fn a_chunk_put_while_the_sweep_runs_survives_it_body() {
        let _guard = ::habilis_network_test_tracing::init();
        let late = (chunk_hash(b"late"), b"late".as_slice());
        let store = RacingStore {
            inner: InMemoryStore::default(),
            late,
        };
        store
            .inner
            .put(chunk_hash(b"old"), b"old")
            .await
            .expect("put");

        let swept = store.start_marking().sweep().await.expect("sweep");

        assert_eq!(swept, 1, "only the garbage of an earlier time goes");
        assert!(
            store.has(late.0).await.expect("has"),
            "a chunk put while the sweep ran was deleted"
        );
    }
}
