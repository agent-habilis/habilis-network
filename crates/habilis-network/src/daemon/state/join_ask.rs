//! The last `Join` that a starved node asked for, and the peer that it went to.

use std::time::Duration;

/// The fallback `Join` of a starved node: whether one was asked, since when, and who got it. The stamp and
/// the target are one value, so a target never outlives its stamp: the stamp of a new `Join` has no target, and
/// clearing the target clears the stamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinAsk<Time, Peer> {
    /// No `Join` was asked, or the last one reached nobody.
    Never,
    /// A `Join` was asked at `at`.
    Asked {
        /// When it was asked.
        at: Time,
        /// The peer that it went to, once it has gone out.
        target: Option<Peer>,
    },
}

impl<Time: Copy, Peer: Copy + Eq> JoinAsk<Time, Peer> {
    /// Whether the last `Join` is as old as `window`, or there is none. `elapsed` reads the span between two instants.
    pub(crate) fn waited(
        &self,
        now: Time,
        window: Duration,
        elapsed: impl Fn(Time, Time) -> Duration,
    ) -> bool {
        match self {
            Self::Never => true,
            Self::Asked { at, .. } => elapsed(now, *at) >= window,
        }
    }

    /// A `Join` is asked at `now`. The target of the one before does not belong to this stamp.
    pub(crate) fn stamp(now: Time) -> Self {
        Self::Asked {
            at: now,
            target: None,
        }
    }

    /// The `Join` that was stamped goes to `peer`. With no stamp there is nothing to aim.
    #[must_use]
    pub(crate) fn aimed(self, peer: Peer) -> Self {
        match self {
            Self::Asked { at, .. } => Self::Asked {
                at,
                target: Some(peer),
            },
            Self::Never => Self::Never,
        }
    }

    /// `peer` closed the dial as relay-only. When it is the target, that `Join` reached nobody and causes no churn,
    /// so the stamp is cleared and the node keeps its next one. Whether it was cleared comes with the new value.
    #[must_use]
    pub(crate) fn refused_by(self, peer: Peer) -> (Self, bool) {
        match self {
            Self::Asked {
                target: Some(target),
                ..
            } if target == peer => (Self::Never, true),
            Self::Asked { .. } | Self::Never => (self, false),
        }
    }
}

#[cfg(kani)]
mod proofs;
