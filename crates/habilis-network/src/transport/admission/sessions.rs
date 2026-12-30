//! The sessions the admission counts against the cap.

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::EndpointId;

/// What the table needs from a `WebRTC` hub. A trait so a test can stand in
/// for sessions, which cannot be negotiated inside a unit test.
pub(crate) trait Sessions: Send + Sync + 'static {
    fn has_session(&self, peer: &EndpointId) -> bool;
    /// The peers that hold a live session now.
    fn live_peers(&self) -> Vec<EndpointId>;
    /// End the session of `peer`. `true` if there was one.
    fn detach(&self, peer: &EndpointId) -> bool;
}

/// A hub that holds no session: the stand-in that lets a test open an offer round on a node
/// whose real hub already holds a session of the peer, the state of a crossed pair.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct NoSessions;

#[cfg(test)]
impl Sessions for NoSessions {
    fn has_session(&self, _peer: &EndpointId) -> bool {
        false
    }

    fn live_peers(&self) -> Vec<EndpointId> {
        Vec::new()
    }

    fn detach(&self, _peer: &EndpointId) -> bool {
        false
    }
}

impl Sessions for WebRtcHandle {
    fn has_session(&self, peer: &EndpointId) -> bool {
        WebRtcHandle::has_session(self, peer)
    }

    fn live_peers(&self) -> Vec<EndpointId> {
        self.live_peer_ids().collect()
    }

    fn detach(&self, peer: &EndpointId) -> bool {
        WebRtcHandle::detach(self, peer)
    }
}
