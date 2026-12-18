//! What a `PeerInfo` of a peer that is not linked asks of this node: dial it, wait for it to dial, or leave it.

/// The facts that decide whether a `PeerInfo` makes this node dial its sender. `Node` is the endpoint id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DialFacts<Node> {
    /// The sender was not known before this `PeerInfo`.
    pub(super) first_sighting: bool,
    /// The endpoint id of this node.
    pub(super) own: Node,
    /// The endpoint id of the sender.
    pub(super) peer: Node,
    /// Whether the sender is linked, and if not whether this node wants another link.
    pub(super) link: LinkRoom,
    /// A dial to the sender started within the relink cooldown.
    pub(super) on_cooldown: bool,
    /// The sender refused a graft and its backoff has not ended.
    pub(super) blocked: bool,
}

/// The link of this node to the sender of a `PeerInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LinkRoom {
    /// A gossip link to the sender is up.
    Linked,
    /// No link to the sender, and this node holds all the links it wants.
    Full,
    /// No link to the sender, and this node holds fewer links than it wants.
    Open,
}

/// What this node does with the dial hint of a `PeerInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DialPlan {
    /// The other end has the lower endpoint id and dials: this node waits.
    Defer,
    /// This node asks the gossip actor to graft the sender.
    Dial,
    /// The link is up, or full, or on cooldown, or blocked: nothing to do.
    Hold,
}

impl DialPlan {
    /// The plan for one `PeerInfo`. On a first sighting only the end with the lower endpoint id dials, so
    /// that the two ends of a new pair do not open a connection each. The tie-break defers a dial and
    /// never vetoes one: the next copy of the `PeerInfo` is no first sighting.
    pub(super) fn of<Node: Ord>(facts: &DialFacts<Node>) -> Self {
        if facts.first_sighting && facts.own > facts.peer {
            Self::Defer
        } else if facts.link == LinkRoom::Open && !facts.on_cooldown && !facts.blocked {
            Self::Dial
        } else {
            Self::Hold
        }
    }
}

#[cfg(kani)]
mod proofs;
