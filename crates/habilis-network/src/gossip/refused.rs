//! What the roster gate does with a frame of a session that it refused.

use crate::protocol::{MessageKind, PresenceSubtype};

/// The part of a frame kind that the refusal reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KindClass {
    /// A `left`: the goodbye of the key that signed it.
    Goodbye,
    /// An `alive` beat: the proof of its session is the next thing to ask.
    Alive,
    /// Another kind that changes the roster or the routes of a peer.
    Membership,
    /// An address card: it only gives an address.
    PeerInfo,
    /// Every other kind. Data is stored and relayed, and it changes no roster entry.
    Data,
}

impl KindClass {
    /// The class of a frame kind.
    pub(super) fn of(kind: &MessageKind) -> Self {
        match kind {
            MessageKind::Presence {
                subtype: PresenceSubtype::Left,
            } => Self::Goodbye,
            MessageKind::Presence {
                subtype: PresenceSubtype::Alive,
            } => Self::Alive,
            MessageKind::PeerInfo => Self::PeerInfo,
            MessageKind::Presence {
                subtype: PresenceSubtype::Joined,
            }
            // A presence subtype that is added later is membership, as a join is.
            | MessageKind::Presence { .. }
            | MessageKind::Ping
            | MessageKind::Pong { .. }
            | MessageKind::LinkState => Self::Membership,
            MessageKind::App { .. }
            | MessageKind::ProofRequest { .. }
            | MessageKind::SliceRoot { .. }
            | MessageKind::SlicePull { .. }
            | MessageKind::SlicePageRequest { .. }
            | MessageKind::SlicePage { .. }
            | MessageKind::State
            | MessageKind::Meta
            // A kind that is added later is data until a rule above names it: it is relayed and it
            // changes no roster entry.
            | _ => Self::Data,
        }
    }
}

/// The facts that decide the step of a refused frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RefusedFacts {
    /// The kind of the frame.
    pub(super) class: KindClass,
    /// Its signer is in the roster or the quiet set.
    pub(super) key_known: bool,
    /// Its signer is not in the roster and claims a nickname that a member holds, or ours.
    pub(super) claims_held_nickname: bool,
}

/// What follows from a refused frame. The gate runs the effects: this type only names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refused {
    /// The signer of a goodbye leaves: its session ends and the frame goes no further.
    EndSession,
    /// The frame is relayed with the mark of a refused frame, and it yields no observation.
    Relay {
        /// Keep the address of the card for the key, as no hint.
        retain_address: bool,
        /// Ask the session for its proof.
        ask_proof: bool,
    },
    /// The frame yields nothing.
    Drop {
        /// Ask the session for its proof.
        ask_proof: bool,
    },
}

impl Refused {
    /// The step of a refused frame. A goodbye of a key that the roster holds ends its session, whatever
    /// nickname the frame names. Data and address cards pass with the mark of a refusal, and a card also
    /// keeps its address. A frame that changes the roster or the routes yields nothing. The session is
    /// asked for its proof on an `alive` beat, whoever sends it, and on any other frame but a goodbye
    /// when it claims a held nickname: the ask is also how it learns that this node refuses it, and a
    /// node that sends data sends no `alive`.
    pub(super) fn of(facts: RefusedFacts) -> Self {
        match facts.class {
            KindClass::Goodbye if facts.key_known => Self::EndSession,
            KindClass::PeerInfo | KindClass::Data => Self::Relay {
                retain_address: facts.class == KindClass::PeerInfo,
                ask_proof: facts.claims_held_nickname,
            },
            KindClass::Alive => Self::Drop { ask_proof: true },
            KindClass::Membership => Self::Drop {
                ask_proof: facts.claims_held_nickname,
            },
            KindClass::Goodbye => Self::Drop { ask_proof: false },
        }
    }
}

#[cfg(kani)]
mod proofs;
