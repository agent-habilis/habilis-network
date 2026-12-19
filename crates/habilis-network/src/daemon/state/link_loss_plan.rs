//! What a proven pair does after its gossip link went down.

use crate::transport::probe::PathKind;

/// The step after a link loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LinkLossPlan {
    /// The pair reads as the relay: offer it a session now, and graft when it attaches.
    RelayRace,
    /// Graft the peer again after the re-graft wait.
    Regraft,
    /// Nothing: the peer is not proven, or it is on its relink cooldown and the heal tick takes it.
    Leave,
}

impl LinkLossPlan {
    /// The plan for a pair. `direct` is whether the pair read `Direct`, `path` is the path that it reads, if any, and
    /// `on_cooldown` is whether the peer is on its relink cooldown. A pair that is not proven gets neither step.
    /// A relay path races a session whatever the cooldown, and never re-grafts. Any other path, or none, re-grafts
    /// unless the peer is on its cooldown. The two steps exclude each other.
    pub(crate) fn of(direct: bool, path: Option<PathKind>, on_cooldown: bool) -> Self {
        if !direct {
            Self::Leave
        } else if path == Some(PathKind::Relay) {
            Self::RelayRace
        } else if on_cooldown {
            Self::Leave
        } else {
            Self::Regraft
        }
    }
}

#[cfg(kani)]
mod proofs;
