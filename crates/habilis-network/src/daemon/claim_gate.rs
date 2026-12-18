//! Whether a probe of the public rendezvous lets this member claim it.

/// What a probe of the public rendezvous says to do. One free reading is not enough to claim: one probe can read
/// free while a live holder is slow to answer (a lost datagram, a holder in the middle of a bind), and a claim on
/// it stands up a second copy of the id. A claim needs two free readings in a row, and a reading of a rival
/// between them starts the count again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClaimGate {
    /// The probe read the rendezvous free for the first time: remember it, and wait for the next probe.
    WaitForSecondReading,
    /// The probe found a rival that holds the rendezvous: stay a peer.
    StayPeer,
    /// The second free reading in a row: claim the rendezvous.
    Claim,
}

impl ClaimGate {
    /// The gate after a probe that did or did not find a rival, when the probe before it read the rendezvous
    /// free or did not.
    pub(super) fn after(found_rival: bool, previous_read_free: bool) -> Self {
        match (found_rival, previous_read_free) {
            (true, _) => Self::StayPeer,
            (false, false) => Self::WaitForSecondReading,
            (false, true) => Self::Claim,
        }
    }

    /// Whether the next probe has a free reading before it: only the first free reading is kept.
    pub(super) fn keeps_free_reading(self) -> bool {
        self == Self::WaitForSecondReading
    }
}

#[cfg(kani)]
mod proofs;
