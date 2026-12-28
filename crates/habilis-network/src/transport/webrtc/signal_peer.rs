//! A peer that serves the signal, for a test outside this module that needs a real session.

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::protocol::Router;
use iroh::{Endpoint, EndpointAddr, EndpointId};

use super::ice_profile::IceProfile;
use super::{dial_signal, tests};
use crate::lookup;
use crate::transport::SignalAdmission;

/// An endpoint with `WebRTC`, and its handle: offline, loopback only.
pub(crate) async fn node() -> (Endpoint, WebRtcHandle) {
    tests::endpoint().await
}

/// A peer that answers the signal.
pub(crate) struct SignalPeer {
    endpoint: Endpoint,
    router: Router,
}

impl SignalPeer {
    pub(crate) async fn new() -> Self {
        let (endpoint, hub) = node().await;
        let router = tests::serve(&endpoint, &hub, &SignalAdmission::new(8));
        Self { endpoint, router }
    }

    pub(crate) fn id(&self) -> EndpointId {
        self.endpoint.id()
    }

    pub(crate) fn address(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    pub(crate) async fn close(self) {
        self.router.shutdown().await.expect("shutdown");
        self.endpoint.close().await;
    }

    /// Attach a session with this peer to `handle`, as a round of the node does.
    pub(crate) async fn attach_to(&self, handle: &WebRtcHandle) {
        let (dialer, _) = node().await;
        dial_signal::dial_signal_with(
            &dialer,
            &lookup::address_book(&dialer),
            self.address(),
            handle,
            tests::quick(),
            IceProfile { host_only: true },
        )
        .await
        .expect("a signalling round");
        assert!(handle.has_session(&self.id()), "no session");
        dialer.close().await;
    }
}
