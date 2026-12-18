//! Whether a signer takes an endpoint that others may hold, by the stamp of its `PeerInfo`.

/// Who else holds the endpoint that a signer claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OtherHolders {
    /// Nobody else: the signer holds the endpoint alone, or the endpoint is new.
    None,
    /// Other signers hold it, and none of them is live.
    NotLive,
    /// A signer other than the claimant holds it and is live.
    Live,
}

/// What a claim of an endpoint comes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EndpointClaim<Stamp> {
    /// The claim is refused: its stamp is not newer than the stamp that the endpoint holds, and a live signer holds it.
    Refuse,
    /// The claimant takes the endpoint, which is then stamped `stamp`.
    Take {
        /// The stamp that the endpoint keeps.
        stamp: Stamp,
    },
}

impl<Stamp: Ord + Copy> EndpointClaim<Stamp> {
    /// The claim of an endpoint that holds stamp `held` (none if it has none) by a `PeerInfo` stamped `stamp`.
    ///
    /// A live holder keeps the endpoint against a stamp that is not newer. A holder that is not live holds it against
    /// nothing, so a restart whose clock is behind takes it, and the endpoint is stamped with the stamp of the new
    /// signer, so that the next restart is judged against it. A signer that holds the endpoint alone never lowers its
    /// stamp.
    pub(super) fn of(held: Option<Stamp>, stamp: Stamp, others: OtherHolders) -> Self {
        let outranked = held.is_some_and(|held| stamp <= held);
        if outranked && others == OtherHolders::Live {
            return Self::Refuse;
        }
        let kept = if others == OtherHolders::None {
            stamp.max(held.unwrap_or(stamp))
        } else {
            stamp
        };
        Self::Take { stamp: kept }
    }
}

#[cfg(kani)]
mod proofs;
