//! Why an inbound connection is refused.

/// Why a negotiation was not admitted. Diagnostic — every arm means "not now".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// A round for this peer is already running.
    InFlight,
    /// We already hold a usable session with this peer.
    HaveSession,
    /// This peer refused us at *its* cap recently.
    Cooling,
    /// We evicted this peer lately, and the node is at `2C`: its session would take the place of another peer.
    Evicted,
    /// The Router is shutting down.
    ShuttingDown,
    /// A test denied this peer: no round with it, offered or answered.
    Denied,
    /// This node rides multihop for the peer (it is pinned): a session would take a unit, or evict a
    /// peer, at the ceiling that pinned it.
    Pinned,
    /// The table of a route edge is at its cap: the units and the rounds in flight reach it, and
    /// nobody is evicted for a newcomer. The offerer waits as for any cap refusal.
    AtCapacity,
}
