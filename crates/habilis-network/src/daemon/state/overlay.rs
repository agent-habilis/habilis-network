/// Whether the gossip overlay of this member carries traffic. One value, so a member cannot be meshed and
/// degraded at once, and a member that never meshed cannot be degraded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Overlay {
    /// The member has no link to a real peer yet. Outbound user messages are buffered, and relayed inbound
    /// traffic does not change that: the first real-peer `NeighborUp` does.
    #[default]
    NeverMeshed,
    /// The member has a link to a real peer: user content is delivered.
    Meshed,
    /// A fault path (starvation recovery, a hard resume edge) found the overlay suspect after it was meshed:
    /// outbound user content is buffered until the first proof of live traffic.
    Degraded,
}

impl Overlay {
    /// Whether user content is delivered.
    pub(crate) fn is_meshed(self) -> bool {
        self == Self::Meshed
    }

    /// Whether a fault suspects the overlay of a member that was meshed.
    #[cfg(any(test, kani))]
    pub(crate) fn is_degraded(self) -> bool {
        self == Self::Degraded
    }

    /// The overlay after a fault path suspected it: only a meshed member is degraded. A member that never meshed
    /// has no overlay to suspect, and one that is degraded already stays so.
    pub(crate) fn faulted(self) -> Self {
        match self {
            Self::Meshed | Self::Degraded => Self::Degraded,
            Self::NeverMeshed => Self::NeverMeshed,
        }
    }

    /// The overlay after a verified inbound message, and whether that message healed it: inbound traffic proves a
    /// live path to a degraded member, and means nothing to the others.
    pub(crate) fn inbound(self) -> (Self, bool) {
        match self {
            Self::Degraded => (Self::Meshed, true),
            Self::Meshed | Self::NeverMeshed => (self, false),
        }
    }
}

#[cfg(kani)]
mod proofs;
