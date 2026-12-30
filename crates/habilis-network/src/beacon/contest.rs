use iroh::address_lookup::memory;
use iroh::{Endpoint, EndpointId};

use super::{Miss, RendezvousParams, RungWatch, Seat, claim, keep_close};

/// Two holders of one beacon: this node and a rival that it has read. One struct for the pair,
/// because both are an `EndpointId` and a swap compiles and flips the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Contest<Peer = EndpointId> {
    pub(crate) own: Peer,
    pub(crate) rival: Peer,
}

impl<Peer: Ord> Contest<Peer> {
    /// Whether this holder lets go of its beacon for the rival: the lower member id keeps the
    /// rendezvous. Both holders compute it from the same two ids, so exactly one yields.
    pub(crate) fn own_yields(&self) -> bool {
        self.rival < self.own
    }
}

/// Apply an off-loop probe's verdict: claim the rendezvous if it is free.
///
/// Re-checks the beacon slot first, because up to `HEAL_PROBE` passed
/// while the probe ran and the loop kept moving — a reclaim tick or a
/// re-stand-up may have taken the role in the meantime, and claiming twice
/// binds the duplicate same-id copy the probe exists to prevent.
pub(crate) async fn claim_after_probe(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &memory::MemoryLookup,
    mut seat: Seat<'_>,
    rungs: &mut RungWatch,
) -> Result<(), Miss> {
    if !releasable(&mut seat) {
        return Err(Miss::SlotTaken);
    }
    let held = claim::claim_holder(params, peer, peer_book, seat.current, rungs).await;
    Miss::of(held).map_or(Ok(()), Err)
}

/// Whether the beacon slot is free to (re)claim: empty, or holding a
/// rendezvous whose co-host task has ended.
///
/// A dead one is [`super::Rendezvous::shed_then`], never dropped: the co-host *task*
/// ending says nothing about the endpoint, which is still open and still
/// registered under `rendezvous_id`. Dropping it there abandons a live socket
/// — iroh logs `Endpoint dropped without calling Endpoint::close` and joiners
/// keep resolving to a corpse until the QUIC idle timeout.
pub(crate) fn releasable(seat: &mut Seat<'_>) -> bool {
    if seat
        .current
        .as_ref()
        .is_some_and(|rendezvous| !rendezvous.task.is_finished())
    {
        return false;
    }
    if let Some(dead) = seat.current.take() {
        tracing::info!(target: "habilis_network::beacon", "beacon released (co-host task ended); attempting re-stand-up");
        keep_close(seat.closing, dead.shed_then());
    }
    true
}

#[cfg(kani)]
mod proofs;
