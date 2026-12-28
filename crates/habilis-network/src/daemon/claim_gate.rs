//! Whether a probe of the public rendezvous lets this member claim it.

/// What a probe of the public rendezvous says to do. One free reading is not enough to claim: one probe can read
/// free while a live holder is slow to answer (a lost datagram, a holder in the middle of a bind), and a claim on
/// it stands up a second copy of the id. A claim needs two free readings in a row, and a reading of a rival
/// or a probe with no reading between them starts the count again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClaimGate {
    /// The probe read the rendezvous free for the first time: remember it, and wait for the next probe.
    WaitForSecondReading,
    /// The probe found a rival that holds the rendezvous: stay a peer.
    StayPeer,
    /// The second free reading in a row: claim the rendezvous.
    Claim,
    /// The probe read nothing: it says neither "held" nor "free", so the next probe is a first one.
    AskAgain,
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
            (Probe::ReadFree, Reading::NoneKept) => Self::WaitForSecondReading,
            (Probe::ReadFree, Reading::Free) => Self::Claim,
            (Probe::ReadNothing, _) => Self::AskAgain,
        }
    }

    /// The reading that the next probe finds: only the first free reading is kept.
    pub(super) fn reading_after(self) -> Reading {
        match self {
            Self::WaitForSecondReading => Reading::Free,
            Self::StayPeer | Self::Claim | Self::AskAgain => Reading::NoneKept,
        }
    }
}

#[cfg(kani)]
mod proofs;
