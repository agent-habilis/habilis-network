//! The guard that holds a busy slot.

use iroh::EndpointId;

use crate::util::clock::Instant;

use super::SignalAdmission;

/// Marks a connection busy for as long as it lives.
///
/// It is not `Clone`: one guard is one mark, and a copy would end the mark twice.
#[derive(Debug)]
#[must_use = "dropping the guard ends the busy mark"]
pub(crate) struct BusyGuard {
    pub(crate) admission: SignalAdmission,
    pub(crate) peer: EndpointId,
    /// The generation of the ledger entry that holds the mark, or `None` when the peer had no
    /// entry and nothing was marked.
    pub(crate) generation: Option<u64>,
}

impl Drop for BusyGuard {
    fn drop(&mut self) {
        if let Some(generation) = self.generation {
            self.admission
                .lock()
                .ceiling
                .busy_end(self.peer, generation, Instant::now());
        }
    }
}
