use std::collections::HashSet;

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
pub struct Marking<'store, Store> {
    store: &'store Store,
    live: Live,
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
pub struct Live(HashSet<ChunkHash>);

impl Live {
    /// Whether the pass marked `hash`.
    #[must_use]
    pub fn contains(&self, hash: &ChunkHash) -> bool {
        self.0.contains(hash)
    }
}

impl<'store, Store: ChunkStore> Marking<'store, Store> {
    /// A pass over `store` with nothing marked yet. [`ChunkStore::start_marking`] is the way in.
    pub(crate) fn new(store: &'store Store) -> Self {
        Self {
            store,
            live: Live(HashSet::new()),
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
        self.live.0.extend(map.leaves().iter().copied());
        Ok(())
    }

    /// Delete every chunk that no marked root names, returning the count. The pass is spent.
    ///
    /// # Errors
    /// Whatever the backend raises while it deletes.
    pub async fn sweep(self) -> Result<u64, ChunkError> {
        self.store.sweep_except(&self.live).await
    }
}
