//! What holds the negotiation slot of a peer.

use n0_future::task::AbortHandle;

use super::Round;

/// The role of this node in a round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Side {
    /// This node made the offer, and it gives way to the offer of a peer that wins.
    Offering,
    /// This node made the offer, and no offer of the peer ends it: to the rendezvous, or over the underlay.
    OfferingFirmly,
    /// This node answers the offer of the peer.
    Answering,
}

/// The round that holds the negotiation slot of a peer, and the role of this node in it. One value, so a
/// slot has no role with no round, and no round with no role.
#[derive(Debug, Clone)]
pub(crate) enum RoundState<Abort = AbortHandle> {
    /// No round holds the slot.
    Free,
    /// A round holds the slot.
    Held {
        /// The role of this node in the round.
        side: Side,
        /// How far the round is.
        round: Round<Abort>,
    },
}

impl<Abort> RoundState<Abort> {
    /// The state of a round that was admitted in `side`, before its task runs.
    pub(crate) fn admitted(side: Side) -> Self {
        Self::Held {
            side,
            round: Round::Admitted,
        }
    }

    /// Whether a round holds the slot, in any role.
    pub(crate) fn is_held(&self) -> bool {
        !matches!(self, Self::Free)
    }

    /// Whether the round that holds the slot is an offer of this node that gives way to an offer of the peer.
    pub(crate) fn is_offering(&self) -> bool {
        self.has_side(Side::Offering)
    }

    /// Whether the round that holds the slot answers an offer of the peer.
    pub(crate) fn is_answering(&self) -> bool {
        self.has_side(Side::Answering)
    }

    fn has_side(&self, wanted: Side) -> bool {
        matches!(self, Self::Held { side, .. } if *side == wanted)
    }

    /// The handle of the task of the round that holds the slot, once it runs.
    pub(crate) fn running(&self) -> Option<&Abort> {
        match self {
            Self::Held {
                round: Round::Running(abort),
                ..
            } => Some(abort),
            Self::Free
            | Self::Held {
                round: Round::Admitted,
                ..
            } => None,
        }
    }

    /// The same round in the same role, with its task recorded. A free slot has no round to record it in: the
    /// handle is given back.
    pub(crate) fn with_task(self, abort: Abort) -> Result<Self, Abort> {
        match self {
            Self::Held { side, .. } => Ok(Self::Held {
                side,
                round: Round::Running(abort),
            }),
            Self::Free => Err(abort),
        }
    }
}
