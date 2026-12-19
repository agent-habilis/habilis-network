//! The chunks that a store took while a reclamation pass was open.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use crate::ChunkHash;

/// The record of what each open pass must not sweep: every chunk that a store took after the pass began.
///
/// A pass marks the roots that it can see when it looks. A chunk that a writer stores after that is in no marked root yet,
/// so a sweep that kept only the marked chunks would delete it. The ledger names such a chunk for every pass that is open
/// when it arrives, and the sweep of that pass keeps it. A pass stays open until its sweep has deleted, so a chunk that arrives
/// while the sweep lists and deletes is kept too. The writer of a store notes through [`ChunkStore::put`](crate::ChunkStore::put),
/// so no store implements the rule twice. The ledger belongs to one store value: two values over one root (two
/// `DiskStore`s on a directory, two `IdbStore` handles in two tabs) keep one each, and a pass on one does not see a put on the other.
///
/// # Examples
///
/// A chunk stored during a pass survives its sweep. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_chunks::{ChunkError, ChunkStore, InMemoryStore, chunk_hash};
///
/// # async fn demo(store: &InMemoryStore) -> Result<u64, ChunkError> {
/// let pass = store.start_marking();
/// store.put(chunk_hash(b"late"), b"late").await?;
/// pass.sweep().await
/// # }
/// ```
#[derive(Debug, Default)]
pub struct PassLedger {
    open: Mutex<Passes>,
}

#[derive(Debug, Default)]
struct Passes {
    next: u64,
    taken: Vec<(u64, Taken)>,
}

/// The chunks that one open pass keeps. The pass and the ledger share the set: the sweep reads it while it deletes,
/// so a chunk that a writer notes while the sweep runs is kept too.
// Shared by the ledger, which fills it, and the `Live` of the pass, which reads it during the sweep.
pub(crate) type Taken = Arc<Mutex<HashSet<ChunkHash>>>;

impl PassLedger {
    /// A pass begins: it is told of every chunk that arrives from now on. Returns its number and its set.
    pub(crate) fn begin(&self) -> (u64, Taken) {
        let mut passes = self.open.lock().expect("the ledger lock");
        let id = passes.next;
        passes.next = passes.next.saturating_add(1);
        // The set is shared with the pass that began (see `Taken`).
        let taken = Taken::default();
        passes.taken.push((id, Arc::clone(&taken)));
        (id, taken)
    }

    /// A chunk arrived: every open pass keeps it.
    pub(crate) fn note(&self, hash: ChunkHash) {
        let passes = self.open.lock().expect("the ledger lock");
        for (_, taken) in &passes.taken {
            taken.lock().expect("the taken lock").insert(hash);
        }
    }

    /// The passes that are open.
    #[cfg(test)]
    pub(crate) fn open_passes(&self) -> usize {
        self.open.lock().expect("the ledger lock").taken.len()
    }

    /// The pass ends: the ledger stops noting for it.
    pub(crate) fn finish(&self, id: u64) {
        let mut passes = self.open.lock().expect("the ledger lock");
        passes.taken.retain(|(open, _)| *open != id);
    }
}
