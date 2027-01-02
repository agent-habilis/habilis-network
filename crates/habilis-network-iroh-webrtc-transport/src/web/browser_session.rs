use iroh_base::EndpointId;

use crate::HeldSessions;

use std::fmt;
/// A negotiated browser session attached into a [`BrowserHubTransport`](super::BrowserHubTransport).
///
/// # Examples
///
/// It holds a browser peer connection, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_webrtc_transport::BrowserSession;
///
/// # fn demo(session: BrowserSession) {
/// drop(session);
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone)]
pub struct BrowserSession {
    /// The endpoint id of the peer.
    pub remote: EndpointId,
    /// Names this session and no other, for [`detach_held`](crate::WebRtcHandle::detach_held).
    pub attached: HeldSessions,
}

impl fmt::Debug for BrowserSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BrowserSession")
            .field("remote", &self.remote)
            .field("attached", &self.attached)
            .finish()
    }
}
