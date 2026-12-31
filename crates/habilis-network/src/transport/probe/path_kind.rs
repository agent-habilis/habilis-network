//! The kind of path a peer's connection is on.

/// Which kind of path iroh has selected to a peer, as the race sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum PathKind {
    Udp,
    WebRtc,
    /// A multihop route through other members. It is not on the relay, but a
    /// pair on it has no lane of its own: a UDP path or a `WebRTC` session ranks
    /// above it.
    Multihop,
    Relay,
}
