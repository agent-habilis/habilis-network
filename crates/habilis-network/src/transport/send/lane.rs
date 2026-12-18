//! The plane a message takes: gossip or unicast.

/// The lane a directed frame to `nick` would take right now — `Route`
/// stripped of its endpoint payload so the roster can serialize it. Sharing
/// `directed_endpoint` keeps the surfaced column from ever drifting from the
/// real send decision.
///
/// # Examples
///
/// A lane says which path a frame takes to its peer.
///
/// ```
/// use habilis_network::embed::Lane;
///
/// assert!(matches!(Lane::Unicast, Lane::Unicast));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Lane {
    /// A direct unicast send.
    Unicast,
    /// A send through other members.
    Multihop,
    /// The peer's only path is the relay, as a probe proved it. Only reported on a mesh whose relay
    /// is lookup only, where that path carries no payload; elsewhere it reads
    /// `unicast`.
    #[serde(rename = "relay-only")]
    RelayOnly,
    /// No path to the peer.
    Unreachable,
}

/// What the lane of a directed frame is read from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LaneFacts {
    /// An endpoint is known for the peer.
    pub(crate) endpoint_known: bool,
    /// A probe proved that the only path to the peer is the relay, which carries no payload on this mesh.
    pub(crate) relay_only: bool,
    /// This node is meshed: the peer in the live gossip mesh is the signal that a direct unicast path is expected.
    pub(crate) meshed: bool,
}

impl Lane {
    /// The lane of a frame to a peer with these facts: no endpoint is no path, and a relay-only pair is not a
    /// unicast one.
    pub(crate) fn of(facts: LaneFacts) -> Self {
        match facts {
            LaneFacts {
                endpoint_known: false,
                ..
            } => Self::Unreachable,
            LaneFacts {
                relay_only: true, ..
            } => Self::RelayOnly,
            LaneFacts { meshed: true, .. } => Self::Unicast,
            LaneFacts { meshed: false, .. } => Self::Multihop,
        }
    }
}

#[cfg(kani)]
mod proofs;
