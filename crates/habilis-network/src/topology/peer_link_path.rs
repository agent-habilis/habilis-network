//! One open path of a peer, as the snapshot tells it.

use std::time::Duration;

use serde::Serialize;

use super::{PathLabel, PathPlace};
use crate::util::js_number::JsUint;

/// One kind of path that is open to a peer: the best one of its kind, a selected one before one
/// that nothing is sent on.
///
/// ```no_run
/// use habilis_network::topology::{PathPlace, PeerLinkPath};
///
/// # fn demo(open: &PeerLinkPath) -> bool {
/// open.place == Some(PathPlace::Network)
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct PeerLinkPath {
    /// The kind of the path.
    pub path: PathLabel,
    /// The smoothed round trip of this path in milliseconds. Absent while nothing came back on
    /// it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtt_ms: Option<JsUint>,
    /// Where the far end of this path is. Absent for a route through other members, and where
    /// the node cannot tell, as in a browser for a direct path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub place: Option<PathPlace>,
}

/// A round trip in milliseconds, rounded up.
pub(super) fn millis(rtt: Duration) -> JsUint {
    JsUint::saturating(u64::try_from(rtt.as_micros().div_ceil(1_000)).unwrap_or(u64::MAX))
}
