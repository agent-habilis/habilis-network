//! The outcome of a direct probe of one peer.

use std::sync::{Arc, Weak};

use iroh::EndpointId;

use crate::daemon::state::EventLoopState;
use crate::util::clock::Instant;

/// A probe's verdict, reported back to the event loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DirectOutcome {
    pub(crate) peer: EndpointId,
    pub(crate) direct: bool,
    /// The session came from an offer of the peer that this node answered. The answerer grafts and
    /// flushes only when a frame is held for the peer, see [`DirectOutcome::applies`].
    pub(crate) answered: bool,
    /// The mark of the probe that gave this verdict, `None` for a verdict of a session. It goes
    /// with the verdict: the probe is in flight until the loop has read it, see
    /// `EventLoopState::probe_in_flight`.
    // Arc: the state holds a `Weak` of it.
    pub(crate) running: Option<Arc<()>>,
}

impl DirectOutcome {
    /// Whether the loop acts on this outcome at `now`. An answered session is not a verdict of
    /// this node's own probe: it matters only when a frame is held for the peer, which waits for
    /// the attach to be flushed.
    pub(crate) fn applies(&self, state: &EventLoopState, now: Instant) -> bool {
        !self.answered || state.lane_session_wanted(self.peer, now)
    }

    /// Whether this is the verdict of a probe whose mark the state holds no more: the peer was
    /// forgotten, or a later probe of it started, between the queueing and the read.
    pub(crate) fn of_a_probe_that_is_gone(&self, state: &EventLoopState) -> bool {
        let Some(running) = &self.running else {
            return false;
        };
        let live = state.direct_probes.get(&self.peer).and_then(Weak::upgrade);
        !live.is_some_and(|live| Arc::ptr_eq(&live, running))
    }

    /// Whether this is the success of a session of this node's own offer that is not attached any
    /// more: it was taken back between the queueing of the outcome and its read, and nothing is left
    /// to mark or graft. Not an answered one: its offerer detaches it when UDP won, and the frame
    /// that is held for the peer waits for it.
    pub(crate) fn of_a_session_that_is_gone(&self, state: &EventLoopState) -> bool {
        self.direct
            && !self.answered
            && self.running.is_none()
            && !state
                .webrtc
                .as_ref()
                .is_some_and(|handle| handle.has_session(&self.peer))
    }
}
