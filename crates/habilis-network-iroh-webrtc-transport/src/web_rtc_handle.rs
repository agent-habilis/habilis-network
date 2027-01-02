use iroh::endpoint::transports;

use crate::{AttachError, HeldSessions, SelectedRemote, web_rtc_preferred};
#[cfg(all(feature = "web", not(feature = "native")))]
use crate::{BrowserHubTransport, BrowserSessionGuard, DataChannelCounters, SessionCounts};
#[cfg(feature = "native")]
use crate::{NegotiatedSession, WebRtcTransport};
#[cfg(any(feature = "native", feature = "web"))]
use tokio::sync::Notify;

#[cfg(any(
    all(feature = "web", not(feature = "native")),
    all(
        all(feature = "web", not(feature = "native")),
        any(feature = "native", feature = "web")
    ),
    all(any(feature = "native", feature = "web"), feature = "native"),
    feature = "native"
))]
use std::sync;
/// A registered `WebRTC` transport, ready to hand to an iroh endpoint builder.
///
/// The same name on both targets so a consumer's wiring code is written once:
/// which backend it wraps is decided by the feature, not by the caller. Cheap
/// to clone — it is a handle, and every clone shares one session registry.
///
/// # Examples
///
/// A handle wraps a transport, and it starts with no session.
///
/// ```
/// use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};
/// use iroh_base::SecretKey;
///
/// let id = SecretKey::from_bytes(&[1u8; 32]).public();
/// let handle = WebRtcHandle::new(WebRtcTransport::new(id));
/// assert_eq!(handle.session_count(), 0);
/// ```
#[cfg(any(feature = "native", feature = "web"))]
#[derive(Debug, Clone)]
pub struct WebRtcHandle {
    #[cfg(feature = "native")]
    // the handle and the endpoint share the transport
    inner: sync::Arc<WebRtcTransport>,
    #[cfg(all(feature = "web", not(feature = "native")))]
    // the handle and the page share the hub
    inner: sync::Arc<BrowserHubTransport>,
}

#[cfg(feature = "native")]
impl WebRtcHandle {
    /// Wrap a host transport.
    #[must_use]
    // the handle keeps the transport the endpoint shares
    pub fn new(transport: sync::Arc<WebRtcTransport>) -> Self {
        Self { inner: transport }
    }

    /// The transport to register with `Builder::add_custom_transport`.
    ///
    /// Registration is deliberately additive rather than a `Preset`: a preset
    /// would make `WebRTC` the endpoint's *only* transport, which is right for a
    /// browser and wrong for a native peer that should still prefer iroh's own
    /// hole-punched paths.
    #[must_use]
    // the endpoint builder takes its own clone of the transport
    pub fn transport(&self) -> sync::Arc<WebRtcTransport> {
        sync::Arc::clone(&self.inner)
    }

    /// The path selector that keeps the relay a rendezvous, for
    /// `Builder::path_selector`. Install it wherever [`Self::transport`] is
    /// registered — see `crate::web_rtc_preferred` for why registering the transport
    /// alone is not enough.
    #[must_use]
    // trait object: the endpoint builder takes the selector by Arc
    pub fn path_selector(&self) -> sync::Arc<dyn transports::PathSelector> {
        // trait object: the endpoint builder takes the selector by Arc
        sync::Arc::new(web_rtc_preferred::WebRtcPreferred::new(
            self.inner.local_id(),
        ))
    }

    /// Attach a negotiated session for `remote`.
    ///
    /// Gives the value that names this session and no other, for [`detach_held`](Self::detach_held).
    ///
    /// # Errors
    /// [`AttachError::AlreadyAttached`] when the registry already holds a live session
    /// for `remote`, or [`AttachError::Retired`] when it ends before it is recorded.
    pub fn attach(
        &self,
        remote: iroh_base::EndpointId,
        session: NegotiatedSession,
    ) -> Result<HeldSessions, AttachError> {
        self.inner.attach(remote, session)
    }

    /// Whether a usable session for `remote` exists.
    #[must_use]
    pub fn has_session(&self, remote: &iroh_base::EndpointId) -> bool {
        self.inner.has_session(remote)
    }

    /// How many usable sessions this handle's registry holds.
    #[must_use]
    pub fn session_count(&self) -> usize {
        self.inner.session_count()
    }

    /// The remote ids of every live session.
    pub fn live_peer_ids(&self) -> impl Iterator<Item = iroh_base::EndpointId> {
        self.inner.live_peer_ids()
    }

    /// A wake that rings each time a live session ends, whatever ended it. See
    /// `WebRtcTransport::session_ended`.
    #[must_use]
    // the registry and each holder that waits for a session end share the wake
    pub fn session_ended(&self) -> sync::Arc<Notify> {
        self.inner.session_ended()
    }

    /// Tear down the session for `remote`, if any.
    #[must_use]
    pub fn detach(&self, remote: &iroh_base::EndpointId) -> bool {
        self.inner.detach(remote)
    }

    /// The live sessions of this moment, for a later [`detach_held`](Self::detach_held).
    #[must_use]
    pub fn held_sessions(&self) -> HeldSessions {
        self.inner.held_sessions()
    }

    /// Tears down the session for `remote` if it is the one that `held` names. A session that came up later stays.
    /// Returns whether it was torn down.
    #[must_use]
    pub fn detach_held(&self, remote: &iroh_base::EndpointId, held: &HeldSessions) -> bool {
        self.inner.detach_held(remote, held)
    }

    /// Tests only: abort every session without a close. See
    /// `WebRtcTransport::abort_sessions`.
    #[cfg(feature = "test-hooks")]
    #[must_use]
    pub fn abort_sessions(&self) -> usize {
        self.inner.abort_sessions()
    }

    /// Where the session with `remote` sends now, or `None` until the first datagram after the
    /// attach. For the engine.
    #[doc(hidden)]
    #[must_use]
    pub fn selected_remote(&self, remote: &iroh_base::EndpointId) -> Option<SelectedRemote> {
        self.inner.selected_remote(remote)
    }
}

#[cfg(all(feature = "web", not(feature = "native")))]
impl WebRtcHandle {
    /// Wrap a browser hub transport (consumer or producer).
    #[must_use]
    // the handle keeps the hub the page shares
    pub fn new(transport: sync::Arc<BrowserHubTransport>) -> Self {
        Self { inner: transport }
    }

    /// Empty hub for `local`, ready to register and later [`Self::attach`].
    #[must_use]
    pub fn hub(local: iroh_base::EndpointId) -> Self {
        Self::new(BrowserHubTransport::new(local))
    }

    /// The transport to register with `Builder::add_custom_transport`.
    #[must_use]
    // the endpoint builder takes its own clone of the hub
    pub fn transport(&self) -> sync::Arc<BrowserHubTransport> {
        sync::Arc::clone(&self.inner)
    }

    /// The path selector that keeps the relay a rendezvous, for
    /// `Builder::path_selector`. Install it wherever [`Self::transport`] is
    /// registered — see [`crate::web_rtc_preferred`] for why registering the transport
    /// alone is not enough.
    #[must_use]
    // trait object: the endpoint builder takes the selector by Arc
    pub fn path_selector(&self) -> sync::Arc<dyn transports::PathSelector> {
        // trait object: the endpoint builder takes the selector by Arc
        sync::Arc::new(web_rtc_preferred::WebRtcPreferred::new(
            self.inner.local_id(),
        ))
    }

    /// Attach a negotiated browser session for `remote`.
    ///
    /// Prefer calling [`crate::BrowserPendingOffer::complete`] /
    /// [`crate::BrowserPendingAnswer::complete`], which attach themselves; this is
    /// the escape hatch when the session pieces are already in hand.
    ///
    /// # Errors
    /// The peer's slot is already claimed. The handles passed in are closed
    /// before returning.
    pub fn attach_parts(
        &self,
        remote: iroh_base::EndpointId,
        peer_connection: web_sys::RtcPeerConnection,
        data_channel: web_sys::RtcDataChannel,
        callbacks: Vec<wasm_bindgen::JsValue>,
    ) -> Result<BrowserSessionGuard, AttachError> {
        self.inner
            .attach(remote, peer_connection, data_channel, callbacks)
    }

    /// Whether a usable session for `remote` exists.
    #[must_use]
    pub fn has_session(&self, remote: &iroh_base::EndpointId) -> bool {
        self.inner.has_session(remote)
    }

    /// How many usable sessions this handle's registry holds.
    #[must_use]
    pub fn session_count(&self) -> usize {
        self.inner.session_count()
    }

    /// Endpoint ids of every live session.
    pub fn live_peer_ids(&self) -> impl Iterator<Item = iroh_base::EndpointId> {
        self.inner.live_peer_ids()
    }

    /// A wake that rings each time a live session ends, whatever ended it. See
    /// `BrowserHubTransport::session_ended`.
    #[must_use]
    // the registry and each holder that waits for a session end share the wake
    pub fn session_ended(&self) -> sync::Arc<Notify> {
        self.inner.session_ended()
    }

    /// `RTCPeerConnection.connectionState` of a live session, if any.
    #[must_use]
    pub fn session_state(
        &self,
        remote: &iroh_base::EndpointId,
    ) -> Option<web_sys::RtcPeerConnectionState> {
        self.inner.session_state(remote)
    }

    /// The peer connection behind a live session, if any.
    #[must_use]
    pub fn peer_connection(
        &self,
        remote: &iroh_base::EndpointId,
    ) -> Option<web_sys::RtcPeerConnection> {
        self.inner.peer_connection(remote)
    }

    /// Selected ICE remote candidate for a live session, if any.
    pub async fn selected_remote_candidate(
        &self,
        remote: &iroh_base::EndpointId,
    ) -> Option<(String, String)> {
        self.inner.selected_remote_candidate(remote).await
    }

    /// Bytes and messages this session's data channel has carried.
    ///
    /// The measure to use when the question is "did our traffic move?" — see
    /// [`BrowserHubTransport::data_channel_bytes`] for why the ICE candidate
    /// pair is not a dependable stand-in for it.
    pub async fn data_channel_bytes(
        &self,
        remote: &iroh_base::EndpointId,
    ) -> Option<DataChannelCounters> {
        self.inner.data_channel_bytes(remote).await
    }

    /// What this session's outbound lane did with the datagrams QUIC handed it
    /// — sent, and dropped by each of the three routes that can drop one.
    ///
    /// The lane is lossy by design and silent by consequence: `poll_send`
    /// cannot park without stalling every transport, so it discards and
    /// reports success. A consumer diagnosing a stalled transfer — or deciding
    /// whether to demote a peer to the relay — otherwise has nothing to go on
    /// but the transfer not finishing. See [`crate::SessionCounters`].
    #[must_use]
    pub fn session_counters(&self, remote: &iroh_base::EndpointId) -> Option<SessionCounts> {
        self.inner.session_counters(remote)
    }

    /// The live sessions of this moment, for a later [`detach_held`](Self::detach_held).
    #[must_use]
    pub fn held_sessions(&self) -> HeldSessions {
        self.inner.held_sessions()
    }

    /// Tears down the session for `remote` if it is the one that `held` names. A session that came up later stays.
    /// Returns whether it was torn down.
    #[must_use]
    pub fn detach_held(&self, remote: &iroh_base::EndpointId, held: &HeldSessions) -> bool {
        self.inner.detach_held(remote, held)
    }

    /// The browser does not say where a session sends, so this is `None`. For the engine.
    #[doc(hidden)]
    #[must_use]
    pub fn selected_remote(&self, _remote: &iroh_base::EndpointId) -> Option<SelectedRemote> {
        None
    }

    /// Tear down the session for `remote`, if any.
    #[must_use]
    pub fn detach(&self, remote: &iroh_base::EndpointId) -> bool {
        self.inner.detach(remote)
    }
}
