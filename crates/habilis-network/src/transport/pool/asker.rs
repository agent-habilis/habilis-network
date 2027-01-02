//! Who asks the pool for a connection.

use super::hold::Hold;
use crate::transport::ceiling::DialReason;

/// Who asks the pool for a connection. It decides the hold of the connection, and what the caller can do when it takes
/// the place of a dialer that left: only a send makes room for itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Asker {
    /// A send that a caller of this node waits for. At the ceiling its dial evicts a peer.
    Send,
    /// A frame that answers no request, as a backfill. Its dial evicts nobody.
    Courtesy,
    /// A direct-path probe. Its dial evicts nobody.
    Probe,
}

impl Asker {
    /// The hold of a connection that the caller dialed.
    pub(super) fn hold(self) -> Hold {
        match self {
            Self::Send => Hold::Used,
            Self::Courtesy => Hold::Answered,
            Self::Probe => Hold::Probing,
        }
    }

    /// Whether a dial for this caller may evict at the ceiling.
    pub(super) fn reason(self) -> DialReason {
        match self {
            Self::Send => DialReason::Demand,
            Self::Courtesy | Self::Probe => DialReason::Unprompted,
        }
    }
}
