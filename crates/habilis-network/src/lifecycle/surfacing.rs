//! Whether a frame shows its sender to the operator, and how: one rule for the frames that observe reads and the `joined`
//! that `handle_presence` reads.

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::EventLoopState;
use crate::gossip::event::NodeEvent;
use crate::protocol::{AuthorKey, Nickname};

use super::membership_update::MembershipUpdate;

/// How a frame entered the roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Entry {
    /// The sender was quiet and the frame proves that it is back.
    Returned,
    /// The frame proves no presence.
    Stale,
    /// The sender was in the roster, or it joined with this frame.
    Steady,
}

impl Entry {
    /// The entry that a membership update says. A return comes first: it is shown whatever else the update says.
    pub(super) fn of(update: &MembershipUpdate) -> Self {
        if update.returned {
            Self::Returned
        } else if update.stale {
            Self::Stale
        } else {
            Self::Steady
        }
    }
}

/// What the roster and the operator know of the sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Standing {
    /// The sender is not in the roster: a durable frame of a peer that was not seen does not put it there.
    NotInRoster,
    /// In the roster, and its arrival was never shown.
    New,
    /// In the roster, and its return was held back: the operator read "timed out" and read no return.
    HeldBack,
    /// Its arrival was shown.
    Surfaced,
}

/// The facts that decide what a frame shows of its sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SurfaceInput {
    /// How the frame entered the roster.
    pub(super) entry: Entry,
    /// The sender is shown: its frame is past the join horizon, or a run of its frames proves that it sends now.
    pub(super) shown: bool,
    /// The frame proves that the sender is present.
    pub(super) proves: bool,
    /// What the roster and the operator know of the sender.
    pub(super) standing: Standing,
}

/// What a frame does about showing its sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Surfacing {
    /// Nothing is shown.
    Nothing,
    /// The sender returned and is not shown yet: the return waits for a frame that shows it.
    HoldBack,
    /// The sender is shown as returned: the operator read "timed out" for it.
    Return,
    /// The sender is shown as arrived.
    Arrive,
}

impl Surfacing {
    /// The step of a frame. A peer that returned is shown as returned, or held back until a frame shows it. A peer in
    /// the roster that was never shown is shown by a frame that proves that it sends now, as arrived, or as
    /// returned when its return was held back: the operator read "timed out" for it, whatever kind of frame
    /// shows it.
    pub(super) fn of(input: SurfaceInput) -> Self {
        match (input.entry, input.shown) {
            (Entry::Returned, false) => Self::HoldBack,
            (Entry::Returned, true) => Self::Return,
            (Entry::Steady, true) if input.proves => match input.standing {
                Standing::New => Self::Arrive,
                Standing::HeldBack => Self::Return,
                Standing::NotInRoster | Standing::Surfaced => Self::Nothing,
            },
            (Entry::Stale | Entry::Steady, _) => Self::Nothing,
        }
    }
}

/// What the silence of a peer past the alive timeout does to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Silence {
    /// The key is not in the roster: nothing to evict.
    Absent,
    /// A peer that was shown leaves the roster and is remembered as quiet, and the operator reads that it timed out.
    Timeout,
    /// A peer that was never shown leaves the roster silently: nobody saw it arrive, so nobody sees it leave.
    Ghost,
}

impl Silence {
    /// The step of the silence sweep for a key of this standing. The operator reads a timeout exactly for a peer
    /// whose arrival (or return) was shown.
    pub(super) fn of(standing: Standing) -> Self {
        match standing {
            Standing::NotInRoster => Self::Absent,
            Standing::Surfaced => Self::Timeout,
            Standing::New | Standing::HeldBack => Self::Ghost,
        }
    }
}

/// Show `key` as returned: it is shown from now on, and its return is no longer held back.
pub(super) fn show_return(
    key: AuthorKey,
    nickname: &Nickname,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    state.clock_evidence.returned_unshown.remove(&key);
    state.surfaced.insert(key);
    state.write_peer_count();
    context.sink.emit(NodeEvent::PeerReturn {
        nickname: nickname.clone(),
        key,
    });
    tracing::info!(target: "habilis_network::lifecycle", nickname = %nickname, "peer returned");
}

/// The standing of `key` for [`SurfaceInput`].
pub(super) fn standing_of(key: &AuthorKey, state: &EventLoopState) -> Standing {
    if !state.peers.contains(key) {
        Standing::NotInRoster
    } else if state.surfaced.contains(key) {
        Standing::Surfaced
    } else if state.clock_evidence.returned_unshown.contains(key) {
        Standing::HeldBack
    } else {
        Standing::New
    }
}

#[cfg(kani)]
mod proofs;
