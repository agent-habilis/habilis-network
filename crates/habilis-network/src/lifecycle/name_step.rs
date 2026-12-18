//! Whether a frame sets the nickname of its key, by the watermark of the nickname.

use habilis_network_protocol::UnixSecs;

/// What a frame is, for the nickname that it carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NameClaim {
    /// A goodbye can name any nickname, and the departure reads the one that the roster recorded.
    Goodbye,
    /// The stamp is past the bound of a clock ahead of ours, so it must not become the newest stamp of the nickname.
    FarAhead,
    /// Any other frame.
    Ordinary,
}

/// What the roster does with the nickname of a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NameStep {
    /// The key keeps the nickname that it has, and the watermark stays.
    Keep,
    /// The key takes the nickname, and the watermark moves to the stamp of the frame.
    Take,
}

/// The step of a frame stamped `incoming` against the watermark `held` of the nickname of its key (the stamp of the newest
/// frame that set it, if any). A frame that is not newer than the watermark is a stored copy (a relay, a backfill answer) and
/// carries the nickname that the key had then, so it never gives back a nickname that the key left; a stamp far ahead
/// never moves the watermark, and a goodbye never sets a nickname. So the watermark only rises.
pub(super) fn name_step(held: Option<UnixSecs>, incoming: UnixSecs, claim: NameClaim) -> NameStep {
    if claim != NameClaim::Ordinary {
        return NameStep::Keep;
    }
    if held.is_none_or(|newest| incoming > newest) {
        NameStep::Take
    } else {
        NameStep::Keep
    }
}

#[cfg(kani)]
mod proofs;
