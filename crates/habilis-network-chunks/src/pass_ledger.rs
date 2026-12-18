//! The chunks that a store took while a reclamation pass was open.

use std::collections::HashSet;
use std::sync::Mutex;

use crate::ChunkHash;

/// The record of what each open pass must not sweep: every chunk that a store took after the pass began.
///
/// A pass marks the roots that it can see when it looks. A chunk that a writer stores after that is in no marked root yet,
/// so a sweep that kept only the marked chunks would delete it. The ledger names such a chunk for every pass that is open
/// when it arrives, and the sweep of that pass keeps it. The writer of a store notes through [`ChunkStore::put`](crate::ChunkStore::put),
/// so no store implements the rule twice.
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
    taken: Vec<(u64, HashSet<ChunkHash>)>,
}

impl PassLedger {
    /// A pass begins: it is told of every chunk that arrives from now on. Returns its number.
    pub(crate) fn begin(&self) -> u64 {
        let mut passes = self.open.lock().expect("the ledger lock");
        let id = passes.next;
        passes.next = passes.next.saturating_add(1);
        passes.taken.push((id, HashSet::new()));
        id
    }

    /// A chunk arrived: every open pass keeps it.
    pub(crate) fn note(&self, hash: ChunkHash) {
        let mut passes = self.open.lock().expect("the ledger lock");
        for (_, taken) in &mut passes.taken {
            taken.insert(hash);
        }
    }

    /// The pass ends: the chunks that arrived while it was open, which its sweep keeps.
    pub(crate) fn finish(&self, id: u64) -> HashSet<ChunkHash> {
        let mut passes = self.open.lock().expect("the ledger lock");
        let at = passes.taken.iter().position(|(open, _)| *open == id);
        at.map(|place| passes.taken.swap_remove(place).1)
            .unwrap_or_default()
    }
}
