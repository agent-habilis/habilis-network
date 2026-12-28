//! The outcome of a direct probe of one peer.

use std::sync::{Arc, Weak};

use iroh::EndpointId;

use crate::daemon::state::EventLoopState;
use crate::transport::RoundEpoch;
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
    /// The round that attached the session of this outcome, `None` for a verdict of a probe.
    pub(crate) round: Option<RoundEpoch>,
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

    /// Whether this is the outcome of a round that is stale: it was taken back, or a later round
    /// took its slot. A round that ended by itself is live, also when its session went before this
    /// read (UDP took over, the ceiling or the idle sweep took it): the peer is still grafted.
    /// A success whose session is gone has 2 exceptions, because the sample drops a slot that
    /// holds nothing, and its epoch with it, so a take-back can show only in the state: a peer of
    /// which the state keeps no verdict at all, and a peer that a probe runs for, which brings
    /// its own.
    pub(crate) fn of_a_round_that_is_gone(&self, state: &EventLoopState) -> bool {
        let Some(round) = self.round else {
            return false;
        };
        if !state.webrtc_admission.is_live_round(self.peer, round) {
            return true;
        }
        let attached = state
            .webrtc
            .as_ref()
            .is_some_and(|handle| handle.has_session(&self.peer));
        self.direct
            && !self.answered
            && !attached
            && (!state.direct.contains_key(&self.peer) || state.probe_in_flight(self.peer))
    }
}
