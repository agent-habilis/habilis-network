use std::collections::HashMap;
use std::marker::PhantomData;
use std::time::Duration;

use crate::protocol::AuthorKey;
use crate::util::clock::Instant;
use crate::util::moment::Moment;
use crate::util::table::Table;
use crate::util::tuning::PARKED_LINK_STATE_TTL;

/// Link vectors that arrived before their signer proved an endpoint, one per signing key: a newer
/// one replaces the older. The proof comes with the `PeerInfo` of the signer, which can arrive a few
/// milliseconds after its first vector, now that vectors go out when a link
/// comes up. A vector that is dropped there is waited for until the next tick, 15 s on, and the
/// session that it makes possible comes too late for the route that it carries.
///
/// The rules take the clock and the table as parameters (`Time`, `Held`), so that a proof runs them on an
/// array and a count of seconds; a node runs them on a `HashMap` and `Instant`.
#[cfg(feature = "multihop")]
#[derive(Debug, Clone)]
pub(crate) struct ParkedLinkStates<
    Signer = AuthorKey,
    Vector = habilis_network_iroh_multihop_transport::LinkVector,
    Time = Instant,
    Held = Waiting<Signer, Vector, Time>,
> {
    by_signer: Held,
    cap: usize,
    ttl: Duration,
    keys: PhantomData<(Signer, Vector, Time)>,
}

/// The vectors that wait, by signer, on a node.
#[cfg(feature = "multihop")]
type Waiting<Signer, Vector, Time> = HashMap<Signer, Parked<Vector, Time>>;

/// A vector that waits, and when its signer first made it wait.
#[cfg(feature = "multihop")]
#[derive(Debug, Clone, Copy)]
pub(crate) struct Parked<Vector, Time> {
    vector: Vector,
    since: Time,
}

#[cfg(feature = "multihop")]
impl<Signer, Vector, Time, Held> ParkedLinkStates<Signer, Vector, Time, Held>
where
    Time: Moment,
    Held: Table<Signer, Parked<Vector, Time>> + Default,
{
    /// A park of at most `cap` signers, whose vectors wait `ttl`.
    pub(crate) fn with_limits(cap: usize, ttl: Duration) -> Self {
        Self {
            by_signer: Held::default(),
            cap,
            ttl,
            keys: PhantomData,
        }
    }

    /// Park `vector` for `signer` at `now`, in place of the one that waited. Whether it was kept: the
    /// vector of a signer that does not wait yet is refused at the cap. A vector that replaces another keeps
    /// the time of the first.
    pub(crate) fn park_at(&mut self, signer: Signer, vector: Vector, now: Time) -> bool {
        let since = match self.by_signer.get(&signer) {
            Some(parked) => parked.since,
            None if self.by_signer.len() >= self.cap => return false,
            None => now,
        };
        self.by_signer.insert(signer, Parked { vector, since });
        true
    }

    /// Drop the vectors that waited longer than the `ttl`, so the slot of a signer that never proves goes to
    /// another. The wait counts from the first vector of the signer: a vector that replaces it keeps that
    /// time, so a signer that sends again does not renew its slot.
    pub(crate) fn expire(&mut self, now: Time) {
        let ttl = self.ttl;
        self.by_signer
            .retain(|_, parked| now.since(parked.since) <= ttl);
    }

    /// The vector that waits for `signer`, if any.
    pub(crate) fn take(&mut self, signer: &Signer) -> Option<Vector> {
        self.by_signer.remove(signer).map(|parked| parked.vector)
    }
}

#[cfg(feature = "multihop")]
impl ParkedLinkStates {
    pub(crate) fn new(cap: usize) -> Self {
        Self::with_limits(cap, PARKED_LINK_STATE_TTL)
    }

    /// Park `vector` for `signer` now.
    pub(crate) fn park(
        &mut self,
        signer: AuthorKey,
        vector: habilis_network_iroh_multihop_transport::LinkVector,
    ) -> bool {
        self.park_at(signer, vector, Instant::now())
    }
}

#[cfg(feature = "multihop")]
impl Default for ParkedLinkStates {
    fn default() -> Self {
        Self::new(super::MAX_PARKED_LINK_STATES)
    }
}

#[cfg(all(kani, feature = "multihop"))]
mod proofs;

#[cfg(all(test, feature = "multihop"))]
mod tests {
    use crate::util::tuning::{LINKSTATE_INTERVAL, PARKED_LINK_STATE_TTL};

    #[test]
    fn a_parked_vector_waits_for_the_next_vector_tick_of_its_signer_and_one_more() {
        assert_eq!(
            PARKED_LINK_STATE_TTL,
            LINKSTATE_INTERVAL.saturating_mul(2),
            "the wait is counted in vector ticks, so the base is LINKSTATE_INTERVAL"
        );
    }
}
