//! Why a round asks for the slot of a peer.

use super::Side;

/// Why a round asks for the negotiation slot of a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claim {
    /// To answer an offer of the peer.
    Answer,
    /// To answer an offer of the peer that wins over an offer of this node: the answer takes the slot of that offer.
    AnswerOfWinner,
    /// To offer to the peer, because a user of this node waits for the session.
    Open,
    /// To offer to the peer, at the pace of the mesh.
    Offer,
    /// To offer to the rendezvous or over the underlay, at the pace of the mesh. No offer of the peer takes the slot.
    PacedOffer,
}

impl Claim {
    /// The role of this node in the round.
    pub(crate) fn side(self) -> Side {
        match self {
            Self::Answer | Self::AnswerOfWinner => Side::Answering,
            Self::Open | Self::Offer => Side::Offering,
            Self::PacedOffer => Side::OfferingFirmly,
        }
    }

    /// Whether the round waits for the pace of the offers to the peer.
    pub(crate) fn is_paced(self) -> bool {
        match self {
            Self::Offer | Self::PacedOffer => true,
            Self::Answer | Self::AnswerOfWinner | Self::Open => false,
        }
    }
}
