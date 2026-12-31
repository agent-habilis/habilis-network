//! Who asked for a lane session.

/// Who asked for the session with a peer. A later one is stronger: a weaker asker never replaces it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum LaneAsker {
    /// A pass of this node: a graft, or the sweep of the routed pairs. Its offer waits while no unit is free.
    Pass,
    /// The gossip link of a proven pair went down, and the pair reads as the relay. The offer waits for no unit, and its
    /// session evicts nobody: the peer can end the link itself.
    LostLink,
    /// A send of this node. Its session can evict.
    Send,
}
