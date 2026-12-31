//! What the prober does next for a path.

use super::path_kind::PathKind;

/// What a change of the selected path asks of the race.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PathAction {
    /// A direct path is selected: the peer is proven direct again, which
    /// frees frames parked while it was not.
    Proven,
    /// UDP is back: the session only holds a direct-peer slot now.
    Detach,
    /// The direct path is gone: race again.
    Rerace,
}

/// Pure: the race's answer to `selected` becoming the selected path, `None` when no path is
/// selected any more.
pub(crate) fn path_action(selected: Option<PathKind>, has_session: bool) -> PathAction {
    match selected {
        Some(PathKind::Udp) if has_session => PathAction::Detach,
        // A pair on multihop is off the relay but has no lane: race for one.
        None | Some(PathKind::Relay | PathKind::Multihop) => PathAction::Rerace,
        Some(PathKind::Udp | PathKind::WebRtc) => PathAction::Proven,
    }
}

#[cfg(kani)]
mod proofs;
