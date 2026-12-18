//! The kind of path a peer's connection is on.

/// Which kind of path iroh has selected to a peer, as the race sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum PathKind {
    Ip,
    WebRtc,
    /// A multihop route through other members. It is not on the relay, but a
    /// pair on it has no lane of its own: an IP path or a `WebRTC` session ranks
    /// above it.
    Multihop,
    Relay,
    None,
}
