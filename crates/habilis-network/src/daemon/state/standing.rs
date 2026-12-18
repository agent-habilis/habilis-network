/// How far a member has got on its way into the mesh, apart from the state of its overlay ([`super::Overlay`]).
/// A member holds each step in a set while the step is true, so one step can hold while another is off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Standing {
    /// Goes off when the receiver stream terminally ends; IPC keeps working for `msg` / `poll`
    /// after that.
    GossipOpen,
    /// The gossip stream dropped events: the next heal tick subscribes again.
    Lagged,
    /// Set once we've broadcast our arrival (`joined` + `PeerInfo`). The announce is deferred to
    /// the first `NeighborUp` so it isn't lost into an unconnected overlay; subsequent neighbors
    /// only get a (log-invisible) `PeerInfo` re-send.
    Announced,
    /// Whether the event loop is serving IPC yet. Not set at start (the pre-loop state-file write
    /// reports "identity up, not yet serving"); set once the loop is draining, so a state-file
    /// reader (a readiness gate) can gate on a write that means the daemon will answer.
    Ready,
}
