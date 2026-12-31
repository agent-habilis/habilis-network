use std::collections::HashMap;

use iroh_base::EndpointId;

/// The live sessions at one moment. It names each session and not only its peer, so a session that a peer opened after
/// that moment is not one of them. An attach gives the value that names only the session it attached.
///
/// # Examples
///
/// End the session with a peer only if it is one that was live before. The doc test compiles it but does not run it.
///
/// ```no_run
/// # #[cfg(any(feature = "native", feature = "web"))]
/// # mod with_a_backend {
/// use habilis_network_iroh_webrtc_transport::WebRtcHandle;
/// use habilis_network_iroh_webrtc_transport::iroh_base::EndpointId;
///
/// # fn demo(handle: WebRtcHandle, peer: EndpointId) -> bool {
/// let held = handle.held_sessions();
/// // Something slow happens, and the peer can open another session in the meantime.
/// handle.detach_held(&peer, &held)
/// # }
/// # }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeldSessions(HashMap<EndpointId, u64>);

impl HeldSessions {
    pub(crate) fn new(generations: HashMap<EndpointId, u64>) -> Self {
        Self(generations)
    }

    pub(crate) fn generation_of(&self, remote: &EndpointId) -> Option<u64> {
        self.0.get(remote).copied()
    }
}
