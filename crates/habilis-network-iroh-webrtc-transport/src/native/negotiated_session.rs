use std::net::SocketAddr;

use str0m::Rtc;
use str0m::channel::ChannelId;
use tokio::net::UdpSocket;

use std::fmt;

use crate::native::remote_watch::RemoteWatch;
/// A `WebRTC` data channel negotiated via JSEP and ready to carry datagrams —
/// the value handed to [`crate::WebRtcTransport::attach`].
///
/// # Examples
///
/// It is the open data channel that a finished negotiation produces, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_webrtc_transport::NegotiatedSession;
///
/// # fn demo(session: NegotiatedSession) {
/// drop(session);
/// # }
/// ```
pub struct NegotiatedSession {
    pub(crate) rtc: Rtc,
    pub(crate) socket: UdpSocket,
    pub(crate) channel_id: ChannelId,
    pub(crate) advertised: SocketAddr,
    pub(crate) remote: RemoteWatch,
}

impl fmt::Debug for NegotiatedSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NegotiatedSession")
            .field("advertised", &self.advertised)
            .finish_non_exhaustive()
    }
}
