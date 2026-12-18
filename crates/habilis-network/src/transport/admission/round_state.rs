//! What holds the negotiation slot of a peer.

use n0_future::task::AbortHandle;

use super::Round;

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
    /// Whether a round holds the slot, in either role.
    pub(crate) fn is_held(&self) -> bool {
        !matches!(self, Self::Free)
    }

    /// Whether the round that holds the slot is an offer of this node.
    pub(crate) fn is_offering(&self) -> bool {
        matches!(self, Self::Offering(_))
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

    /// The same round in the same role, with its task recorded; a free slot stays free.
    pub(crate) fn with_task(self, abort: Abort) -> Self {
        match self {
            Self::Offering(_) => Self::Offering(Round::Running(abort)),
            Self::Answering(_) => Self::Answering(Round::Running(abort)),
            Self::Free => Self::Free,
        }
    }
}
