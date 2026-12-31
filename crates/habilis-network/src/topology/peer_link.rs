use serde::Serialize;

use super::{PathLabel, PathPlace};
use crate::protocol::AuthorKey;
use crate::util::js_number::JsUint;

/// One peer that the node holds a connection, a session or a gossip link to.
///
/// ```no_run
/// use habilis_network::topology::PeerLink;
///
/// # fn demo(link: &PeerLink) -> bool {
/// link.neighbor
/// # }
/// ```
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct PeerLink {
    /// The endpoint id of the peer, in hex.
    pub endpoint: String,
    /// The nickname of the peer, when the roster knows it.
    pub nickname: Option<String>,
    /// The path that frames to the peer take now. A [`Self::pinned`] peer reads `multihop` until
    /// it opens a connection to this node, and then it can read `udp`. `null` in JSON when no
    /// connection to it is open: a session that no connection rides yet, or a gossip link whose
    /// connection closed and whose end the gossip layer has not reported yet.
    pub path: Option<PathLabel>,
    /// For a multihop path, the endpoint id of the first hop of the route that the topology gives
    /// now, in hex. It is the route that a send would take, not a reading of the path in use.
    /// `None` when [`Self::path`] is not `multihop`, for a pinned peer too.
    pub via: Option<String>,
    /// Whether the peer is a gossip neighbor (in the active view).
    pub neighbor: bool,
    /// Whether the dial of this node to the peer was a multihop dial. It does not say what frames
    /// take now: while the peer holds a connection that it opened to this node, the path selector
    /// is not held to multihop. [`Self::path`] says what they take.
    pub pinned: bool,
    /// Whether the connection or the session of the peer took no unit of the ceiling: it counts
    /// toward the total cap only, and it closes after it has been idle.
    pub extra: bool,
    /// The author key of the peer, the one of its roster row. Absent until the peer proved that
    /// the endpoint is its own, and for the rendezvous.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<AuthorKey>,
    /// Each kind of path that is open to the peer now, over every connection to it, best first:
    /// `udp` and `relay` together mean a direct path with the relay kept beside it. [`Self::path`]
    /// is the one in use. Empty, and absent from the JSON, when no connection is open.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<PathLabel>,
    /// The smoothed round trip to the peer in milliseconds, as the transport measured it on the
    /// best path in use. Absent while nothing came back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtt_ms: Option<JsUint>,
    /// Where the far end of the path in use is, the path that [`Self::path`] and
    /// [`Self::rtt_ms`] are about. Absent for a route through other members, while no
    /// connection is open, and where the node cannot tell, as in a browser for a direct path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub place: Option<PathPlace>,
}
