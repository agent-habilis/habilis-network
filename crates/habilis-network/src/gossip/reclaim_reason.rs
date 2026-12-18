//! Why the loss of a link arms the fast reclaim of the beacon.

/// The signal that armed the fast reclaim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReclaimReason {
    /// The link that was lost was the beacon, and it was not let go on purpose.
    RendezvousLoss,
    /// That was the last tracked peer.
    LastPeer,
    /// No live beacon link is held and one is wanted.
    Beaconless,
}

/// Why a `NeighborDown` arms the fast reclaim burst, if it does — the
/// event-driven half of beacon failover, as opposed to waiting out a heal
/// tick. The first signal that holds is the reason.
///
/// Three signals, all meaning "there may be no beacon and we could be the one
/// to stand it up":
///
/// - `rendezvous_lost` — the link we lost *was* the beacon, and we did not let
///   it go on purpose.
/// - `links_left == 0` — that was our last tracked peer; we are isolated.
/// - `!rendezvous_linked` — we hold no live beacon link at all, and want one
///   (`rendezvous_wanted`: a node with enough links to others has let go of it
///   on purpose). This is the case the first two miss and the one the
///   kill-the-producer drill lives in:
///   two tabs plus an origin, the origin dies, and each tab is still linked to
///   the other. Not isolated, and the tab that meshed via the origin's *peer*
///   endpoint never had a rendezvous link to lose — so nothing armed, and
///   failover waited out the 15s heal cadence.
///
/// The narrow gate this replaces existed to keep a plain `HyParView` shuffle (a
/// peer flapping while others remain) from making initial multi-node
/// convergence pay a needless ~6s bind storm on every non-beacon node. That
/// storm needed a *claim*, and a claim needs a probe that says the rendezvous
/// is free — which during convergence it is not. The probe could only say so
/// because it was dialing an id it had no way to resolve; see
/// `beacon::spawn_rival_probe`. **This widening is only safe with that fix**:
/// a convergence-time probe now finds the origin's beacon and nobody binds.
///
/// Losing the rendezvous arms it even when this node has links enough to be
/// done with the beacon: it may be dead, and failover needs someone to notice.
/// Losing a link we released on purpose is no loss, and arms nothing.
pub(super) fn reclaim_reason(
    rendezvous_lost: bool,
    links_left: usize,
    beacon_wanted_but_unlinked: bool,
) -> Option<ReclaimReason> {
    if rendezvous_lost {
        Some(ReclaimReason::RendezvousLoss)
    } else if links_left == 0 {
        Some(ReclaimReason::LastPeer)
    } else if beacon_wanted_but_unlinked {
        Some(ReclaimReason::Beaconless)
    } else {
        None
    }
}

#[cfg(kani)]
mod proofs;
