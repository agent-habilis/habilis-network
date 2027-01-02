//! The session of a round that is not in the ledger yet.

use habilis_network_iroh_webrtc_transport::{HeldSessions, WebRtcHandle};
use iroh::EndpointId;

/// The session that a round attached, until the ledger has its unit. A drop ends exactly this session, so a round that
/// is cancelled at any await leaves none behind: a session with no unit refuses each later round of the peer until it
/// is idle for long.
#[derive(Debug)]
#[must_use = "a drop ends the session"]
pub(crate) struct OwnedSession {
    handle: WebRtcHandle,
    peer: EndpointId,
    /// Names the session by its number. `None` once the ledger has the session.
    owned: Option<HeldSessions>,
}

impl OwnedSession {
    /// Own the session with `peer` that the attach gave as `attached`.
    pub(crate) fn new(handle: &WebRtcHandle, peer: EndpointId, attached: HeldSessions) -> Self {
        Self {
            handle: handle.clone(),
            peer,
            owned: Some(attached),
        }
    }

    /// The ledger has the session: its unit ends it from here on.
    pub(crate) fn keep(mut self) {
        self.owned = None;
    }

    /// End the session. Whether it was still there.
    pub(crate) fn end(mut self) -> bool {
        self.detach()
    }

    fn detach(&mut self) -> bool {
        self.owned
            .take()
            .is_some_and(|owned| self.handle.detach_held(&self.peer, &owned))
    }
}

impl Drop for OwnedSession {
    fn drop(&mut self) {
        let _ = self.detach();
    }
}
