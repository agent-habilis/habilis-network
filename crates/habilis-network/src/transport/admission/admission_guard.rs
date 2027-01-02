//! The guard that holds an admitted connection.

use iroh::EndpointId;

use super::{RoundEpoch, SignalAdmission};

/// Holds a peer's negotiation slot for as long as the round runs.
///
/// Released on `Drop`, not on a `return`. That is the whole point: a round can
/// end by being aborted — Router shutdown, a dropped future — and a release
/// written as a statement at the end of the task never runs on that path.
#[derive(Debug, Clone)]
#[must_use = "dropping the guard releases the peer's negotiation slot"]
pub(crate) struct AdmissionGuard {
    pub(crate) admission: SignalAdmission,
    pub(crate) peer: EndpointId,
    pub(crate) epoch: RoundEpoch,
}

impl AdmissionGuard {
    /// Which round of the peer this guard holds.
    pub(crate) fn epoch(&self) -> RoundEpoch {
        self.epoch
    }

    /// Wait until this round is given up: an offer of the peer took its slot, or the table closed. A table that closes
    /// leaves the slot to this guard, so its drop says that the round is gone.
    pub(crate) async fn given_up(&self) {
        self.admission
            .slot_changed(|| {
                self.admission.is_closed() || !self.admission.is_live_round(self.peer, self.epoch)
            })
            .await;
    }
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        self.admission.release(self.peer, self.epoch);
    }
}
