//! The guard that holds an admitted connection.

use iroh::EndpointId;

use super::{RefusalBackoff, RoundEpoch, SignalAdmission};
use crate::lookup::EndpointError;
use crate::transport::ceiling::DialReason;
use crate::util::clock::Instant;

/// Holds a peer's negotiation slot for as long as the round runs.
///
/// Released on `Drop`, not on a `return`. That is the whole point: a round can
/// end by being aborted — Router shutdown, a dropped future — and a release
/// written as a statement at the end of the task never runs on that path.
#[derive(Debug)]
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

    /// Whether this round still holds the slot: neither an offer of the peer nor a new holder of its identity ended it.
    pub(crate) fn holds(&self) -> bool {
        self.while_held(|_refused, _now| ()).is_some()
    }

    /// Wait until the slot of this round is given up, for an offer of the peer.
    pub(crate) async fn given_up(&self) {
        loop {
            // Made before the look at the slot, so a claim between the look and the wait wakes it too.
            let ended = self.admission.round_ended.notified();
            if !self.holds() {
                return;
            }
            ended.await;
        }
    }

    /// The signal connection of this round is up: the round reached the peer.
    pub(crate) fn note_reached(&self) {
        self.admission.note_reached(self.peer, self.epoch);
    }

    /// This round failed with `error`, for each caller that waits for it too (see [`SignalAdmission::round_over`]). It
    /// says nothing about the peer, so a later caller offers again at once.
    pub(crate) fn share_failure(&self, error: &EndpointError) {
        self.admission.share_failure(self.peer, self.epoch, error);
    }

    /// The peer refused the offer of this round at its cap: our next offers wait.
    pub(crate) fn note_refused(&self) {
        self.while_held(|refused, now| refused.note(self.peer, now));
    }

    /// This round failed for no reason that lasts (ICE, signaling, or timeout): the peer rests, see
    /// [`SignalAdmission::is_resting`]. A round that fails beside a session of the pair says nothing about the pair.
    pub(crate) fn note_failed(&self) {
        if self.admission.has_session(&self.peer) {
            return;
        }
        let rest = self.while_held(|refused, now| refused.note_failed(self.peer, now));
        if let Some(rest) = rest.flatten() {
            self.admission.end_rest_later(self.peer, rest);
        }
    }

    /// This round ended in a session: the peer is not refusing us any more, so its wait starts over, and the session
    /// takes its place in the ledger. The `reason` says whether it evicts at the ceiling. Returns whether the session
    /// is the one of this round. `abort` does not stop a task that is past its last await, so a round that was given up
    /// can still attach a session: the table detaches it, or leaves it to the later round that holds the slot.
    #[must_use = "a round that was given up has no session to go on with"]
    pub(crate) fn note_session_for(&self, reason: DialReason) -> bool {
        self.admission
            .note_success_of_round(self.peer, self.epoch, reason)
    }

    /// [`Self::note_session_for`] for the round of a door: its session evicts nobody, and with no free unit the table
    /// detaches it. Returns whether the session stays.
    #[must_use = "a session that found no unit is gone"]
    pub(crate) fn note_session_of_door(&self) -> bool {
        self.admission
            .note_success_without_eviction(self.peer, self.epoch)
    }

    /// The pair has a direct path with no session, so what the rounds with the peer said counts no more.
    pub(crate) fn forget_rounds(&self) {
        self.while_held(|refused, _now| refused.forget(&self.peer));
    }

    /// The underlay of the peer turned the offer of this round away as not a neighbor. Whether to offer
    /// again soon: only the first time in a row. A second one waits like a refusal at the cap,
    /// and a success starts the row over.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn note_not_a_neighbor(&self) -> bool {
        self.while_held(|refused, now| refused.note_stranger(self.peer, now))
            .unwrap_or(false)
    }

    /// Run `note` if this round still holds the slot, under the lock that says so. A round that was given up (another
    /// node holds the identity of the peer, or the offer of the peer is answered) says nothing about the peer, and
    /// the abort of its task does not stop a task that is past its last await.
    fn while_held<Said>(
        &self,
        note: impl FnOnce(&mut RefusalBackoff, Instant) -> Said,
    ) -> Option<Said> {
        let mut inner = self.admission.lock();
        let slot = inner.slots.get(&self.peer);
        let holds = slot.is_some_and(|slot| slot.holds(self.epoch));
        holds.then(|| note(&mut inner.refused, Instant::now()))
    }
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        self.admission.release(self.peer, self.epoch);
    }
}
