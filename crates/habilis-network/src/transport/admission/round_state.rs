//! What holds the negotiation slot of a peer.

use n0_future::task::AbortHandle;

use super::Round;

/// The role of this node in a round: it offered, or it answers an offer of the peer. A paced offer of the underlay counts
/// as an answer: no offer of the peer takes its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Side {
    /// This node made the offer.
    Offering,
    /// This node answers the offer of the peer.
    Answering,
}

/// The round that holds the negotiation slot of a peer, and the role of this node in it: an offer
/// that it made, or an answer to an offer of the peer. One value, so a slot cannot be an offer with no
/// round, or hold a round with no role.
#[derive(Debug, Clone)]
pub(crate) enum RoundState<Abort = AbortHandle> {
    /// No round holds the slot.
    Free,
    /// A round that this node offered holds the slot.
    Offering(Round<Abort>),
    /// A round that answers an offer of the peer holds the slot.
    Answering(Round<Abort>),
}

impl<Abort> RoundState<Abort> {
    /// The state of a round that was admitted in `side`, before its task runs.
    pub(crate) fn admitted(side: Side) -> Self {
        match side {
            Side::Offering => Self::Offering(Round::Admitted),
            Side::Answering => Self::Answering(Round::Admitted),
        }
    }

    /// Whether a round holds the slot, in either role.
    pub(crate) fn is_held(&self) -> bool {
        !matches!(self, Self::Free)
    }

    /// Whether the round that holds the slot is an offer of this node.
    pub(crate) fn is_offering(&self) -> bool {
        matches!(self, Self::Offering(_))
    }

    /// Whether the round that holds the slot is one that no offer of the peer gives up: an answer, or a paced offer.
    pub(crate) fn is_answering(&self) -> bool {
        matches!(self, Self::Answering(_))
    }

    /// The handle of the task of the round that holds the slot, once it runs.
    pub(crate) fn running(&self) -> Option<&Abort> {
        match self {
            Self::Offering(Round::Running(abort)) | Self::Answering(Round::Running(abort)) => {
                Some(abort)
            }
            Self::Free | Self::Offering(Round::Admitted) | Self::Answering(Round::Admitted) => None,
        }
    }

    /// The same round in the same role, with its task recorded. A free slot has no round to record it in: the
    /// handle is given back.
    pub(crate) fn with_task(self, abort: Abort) -> Result<Self, Abort> {
        match self {
            Self::Offering(_) => Ok(Self::Offering(Round::Running(abort))),
            Self::Answering(_) => Ok(Self::Answering(Round::Running(abort))),
            Self::Free => Err(abort),
        }
    }
}
