//! The far end of the candidate pair that ICE selected for a session.

use std::fmt;
use std::net::SocketAddr;

/// Where a session sends now. It is for the engine, which classifies the address and never
/// hands it out.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SelectedRemote {
    address: SocketAddr,
    relayed: bool,
}

impl SelectedRemote {
    /// The far end at `address`, `relayed` when it is a TURN candidate.
    #[must_use]
    pub fn new(
        address: SocketAddr,
        // true when a TURN server relays the candidate
        relayed: bool,
    ) -> Self {
        Self { address, relayed }
    }

    /// The address of the remote candidate.
    #[must_use]
    pub fn address(self) -> SocketAddr {
        self.address
    }

    /// Whether the remote candidate is one that a TURN server relays.
    #[must_use]
    pub fn is_relayed(self) -> bool {
        self.relayed
    }
}

/// Prints no address.
impl fmt::Debug for SelectedRemote {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SelectedRemote")
            .field("relayed", &self.relayed)
            .finish_non_exhaustive()
    }
}
