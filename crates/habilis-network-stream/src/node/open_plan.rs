//! What opening a stream does about the data channel and the relay, decided from four facts.

/// Whether a data channel to the producer can carry the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LaneState {
    /// One end does not allow a data channel.
    Unavailable,
    /// Both ends allow one, and no session is open yet.
    Ready,
    /// A data channel session to the producer is open already.
    Open,
}

/// What the node knows when it opens a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OpenFacts {
    /// The pair has no direct path, so only a data channel or the relay could carry the bytes.
    pub(super) needs_lane: bool,
    /// What a data channel can do.
    pub(super) lane: LaneState,
    /// Both ends allow the relay.
    pub(super) relay_ok: bool,
}

/// What the node does with the data channel before it connects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LanePlan {
    /// No data channel is dialed: the pair needs none, cannot make one, or has one.
    Skip,
    /// A data channel is dialed first, and a failure to dial is ignored: the relay is allowed and carries the stream.
    Try,
    /// A data channel is dialed first, and a failure to dial ends the open: the relay is refused, so nothing else
    /// could carry the stream.
    Require,
}

/// The plan of one open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OpenPlan {
    /// The only path left is the relay that the stream refuses, so the open ends before it dials anything.
    RefuseRelay,
    /// Dial as `lane` says, connect, and when `require_direct` is set close a connection that the relay carries.
    Connect {
        /// The data channel before the connection.
        lane: LanePlan,
        /// A relay path ends the open: the relay is refused.
        require_direct: bool,
    },
}

impl OpenPlan {
    /// The plan for `facts`. A relay that is refused makes a direct path the only one that serves, in every plan
    /// that connects; a pair that needs a data channel and cannot make one, with the relay refused, ends at once.
    pub(super) fn of(facts: OpenFacts) -> Self {
        if facts.needs_lane && facts.lane == LaneState::Unavailable && !facts.relay_ok {
            return Self::RefuseRelay;
        }
        let dial = facts.needs_lane && facts.lane == LaneState::Ready;
        let lane = match (dial, facts.relay_ok) {
            (false, _) => LanePlan::Skip,
            (true, true) => LanePlan::Try,
            (true, false) => LanePlan::Require,
        };
        Self::Connect {
            lane,
            require_direct: !facts.relay_ok,
        }
    }
}

#[cfg(kani)]
mod proofs;
