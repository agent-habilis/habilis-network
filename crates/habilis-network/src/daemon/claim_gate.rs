//! Whether a probe of the public rendezvous lets this member claim it.

/// What a probe of the public rendezvous says to do. One free reading is not enough to claim: one probe can read
/// free while a live holder is slow to answer (a lost datagram, a holder in the middle of a bind), and a claim on
/// it stands up a second copy of the id. A claim needs two free readings in a row, and a reading of a rival
/// or a probe with no reading or a refused dial between them starts the count again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClaimGate {
    /// The probe read the rendezvous free for the first time: remember it, and wait for the next probe.
    WaitForSecondReading,
    /// The probe found a rival that holds the rendezvous: stay a peer.
    StayPeer,
    /// The dial was refused, so something may still be closing there, or the prober had no way to a holder: probe
    /// again. The next probe is a first one.
    ProbeAgain,
    /// The second free reading in a row, or refusals for long enough: claim the rendezvous.
    Claim,
}

/// What a probe of the public rendezvous found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Probe {
    /// A beacon holds the rendezvous.
    FoundRival,
    /// Nobody answered for it: it reads free.
    ReadFree,
    /// The prober had no way to a holder.
    ReadNothing,
    /// The dial was refused, and it was not refused for long yet.
    Refused,
    /// The dials were refused for longer than a beacon takes to close.
    RefusedLongEnough,
}

/// What the probe before this one read: the one free reading that a claim needs two of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reading {
    /// The probe before read the rendezvous free, and nothing has reset the count.
    Free,
    /// No free reading is kept.
    NoneKept,
}

impl ClaimGate {
    /// The gate after `probe`, when the probe before it left `before`.
    pub(super) fn after(probe: Probe, before: Reading) -> Self {
        match (probe, before) {
            (Probe::FoundRival, _) => Self::StayPeer,
            (Probe::Refused | Probe::ReadNothing, _) => Self::ProbeAgain,
            (Probe::ReadFree, Reading::NoneKept) => Self::WaitForSecondReading,
            (Probe::RefusedLongEnough, _) | (Probe::ReadFree, Reading::Free) => Self::Claim,
        }
    }

    /// The reading that the next probe finds: only the first free reading is kept.
    pub(super) fn reading_after(self) -> Reading {
        match self {
            Self::WaitForSecondReading => Reading::Free,
            Self::StayPeer | Self::ProbeAgain | Self::Claim => Reading::NoneKept,
        }
    }
}

#[cfg(kani)]
mod proofs;
