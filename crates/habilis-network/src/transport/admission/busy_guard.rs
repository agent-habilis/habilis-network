//! The guard that holds a busy slot.

use iroh::EndpointId;

use crate::transport::ceiling::BusyMark;
use crate::util::clock::Instant;

use super::SignalAdmission;

/// Marks a connection busy for as long as it lives.
#[derive(Debug)]
#[must_use = "dropping the guard ends the busy mark"]
pub(crate) struct BusyGuard {
    pub(crate) admission: SignalAdmission,
    pub(crate) peer: EndpointId,
    /// `None` when the ledger had no entry of the peer.
    pub(crate) mark: Option<BusyMark>,
}

impl Drop for BusyGuard {
    fn drop(&mut self) {
        if let Some(mark) = self.mark.take() {
            let mut inner = self.admission.lock();
            inner.ceiling.busy_end(self.peer, mark, Instant::now());
        }
    }
}
