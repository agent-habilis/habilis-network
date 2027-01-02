use crate::SelectedRemote;
use std::io;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use iroh::EndpointId;
use iroh::endpoint::Builder;
use iroh::endpoint::presets::{Minimal, Preset};
use iroh::endpoint::transports::{CustomEndpoint, CustomTransport};
use iroh_base::CustomAddr;
use n0_watcher::Watchable;
use tokio::sync::{Notify, mpsc};

use super::driver;
use super::inbound_packet::InboundPacket;
use super::negotiated_session::NegotiatedSession;
use super::session_handle::SessionHandle;
use super::session_registry::SessionRegistry;
use super::web_rtc_endpoint::WebRtcEndpoint;
use crate::attach_error::AttachError;
use crate::{HeldSessions, IN_QUEUE, OUT_QUEUE, custom_addr};

use std::fmt;
/// Factory for the `WebRTC` datagram lane of one iroh endpoint.
///
/// Sessions (one data channel per remote peer) are negotiated out of band
/// via [`crate::offer`]/[`crate::answer`] and adopted with [`Self::attach`];
/// iroh then sees the remote as reachable at its `WebRTC` [`CustomAddr`] and
/// runs QUIC over the channel like over any other path.
///
/// # Examples
///
/// A new transport has its own endpoint id and no session.
///
/// ```
/// use habilis_network_iroh_webrtc_transport::WebRtcTransport;
/// use iroh_base::SecretKey;
///
/// let id = SecretKey::from_bytes(&[1u8; 32]).public();
/// let transport = WebRtcTransport::new(id);
/// assert_eq!(transport.local_id(), id);
/// assert_eq!(transport.session_count(), 0);
/// ```
pub struct WebRtcTransport {
    local_id: EndpointId,
    // the transport and the endpoint share the session registry
    registry: Arc<SessionRegistry>,
    inbound_tx: mpsc::Sender<InboundPacket>,
    inbound_rx: Mutex<Option<mpsc::Receiver<InboundPacket>>>,
    local_addrs: Watchable<Vec<CustomAddr>>,
}

impl WebRtcTransport {
    /// A transport for `local_id`, with no sessions yet.
    #[must_use]
    // the transport is shared by the endpoint builder and the caller
    pub fn new(local_id: EndpointId) -> Arc<Self> {
        let (inbound_tx, inbound_rx) = mpsc::channel(IN_QUEUE);
        // the transport is shared by the endpoint builder and the caller
        Arc::new(Self {
            local_id,
            registry: SessionRegistry::new(),
            inbound_tx,
            inbound_rx: Mutex::new(Some(inbound_rx)),
            local_addrs: Watchable::new(vec![custom_addr(local_id)]),
        })
    }

    /// The endpoint id of this node.
    #[must_use]
    pub fn local_id(&self) -> EndpointId {
        self.local_id
    }

    /// Adopts a negotiated session for `remote` and starts its driver.
    ///
    /// Gives the value that names this session and no other, for [`detach_held`](Self::detach_held).
    ///
    /// # Errors
    /// [`AttachError::AlreadyAttached`] when a live session for `remote` already
    /// exists, or [`AttachError::Retired`] when the session ends before it is recorded.
    pub fn attach(
        &self,
        remote: EndpointId,
        session: NegotiatedSession,
    ) -> Result<HeldSessions, AttachError> {
        let (out_tx, out_rx) = mpsc::channel(OUT_QUEUE);
        // the drop counter is shared with the session handles
        let dropped_tx = Arc::new(AtomicU64::new(0));
        // Claim the slot *before* spawning. The driver retires its own
        // generation when it ends, and a session that fails immediately does
        // that while this call is still returning — against an empty registry,
        // that removal is lost and the record below becomes permanent.
        let reservation = self
            .registry
            .reserve(remote)
            .ok_or(AttachError::AlreadyAttached(remote))?;
        let generation = reservation.generation();
        let watch = session.remote.clone();
        let task = tokio::spawn(driver::drive_session(
            session,
            remote,
            generation,
            Arc::clone(&self.registry),
            out_rx,
            self.inbound_tx.clone(),
            Arc::clone(&dropped_tx),
        ));
        // `None` means the driver already failed and retired its own
        // generation while this spawn was returning. The handle drops, which
        // aborts the task rather than recording a session nothing pumps.
        let guard = reservation
            .fulfil(SessionHandle::new(out_tx, dropped_tx, watch, task))
            .ok_or(AttachError::Retired(remote))?;
        let attached = guard.session();
        guard.commit();
        tracing::debug!(%remote, "webrtc session attached");
        Ok(attached)
    }

    /// Tears down the session for `remote`, if any. Returns whether one
    /// existed. A later [`Self::attach`] may replace it.
    pub fn detach(&self, remote: &EndpointId) -> bool {
        self.registry.remove(remote)
    }

    /// The live sessions of this moment, for a later [`detach_held`](Self::detach_held).
    #[must_use]
    pub fn held_sessions(&self) -> HeldSessions {
        self.registry.held()
    }

    /// Tears down the session for `remote` if it is the one that `held` names. A session that came up later stays.
    /// Returns whether it was torn down.
    #[must_use]
    pub fn detach_held(&self, remote: &EndpointId, held: &HeldSessions) -> bool {
        self.registry.remove_held(remote, held)
    }

    /// Tests only: drop every session at once, which aborts their driver tasks
    /// without a close, as a process that died leaves them. The far ends find out
    /// only when ICE consent times out.
    #[cfg(feature = "test-hooks")]
    #[must_use]
    pub fn abort_sessions(&self) -> usize {
        self.registry.clear_after(SessionHandle::cut)
    }

    /// Where the session with `remote` sends now, or `None` until the first datagram after the
    /// attach. For the engine.
    #[doc(hidden)]
    #[must_use]
    pub fn selected_remote(&self, remote: &EndpointId) -> Option<SelectedRemote> {
        let selected = self
            .registry
            .with_live(remote, |handle| handle.remote.selected());
        selected.flatten()
    }

    /// Whether a session with `remote` is open.
    #[must_use]
    pub fn has_session(&self, remote: &EndpointId) -> bool {
        self.registry.is_live(remote)
    }

    /// The number of open sessions.
    #[must_use]
    pub fn session_count(&self) -> usize {
        self.registry.live_len()
    }

    /// The remote ids of every live session.
    pub fn live_peer_ids(&self) -> impl Iterator<Item = EndpointId> {
        self.registry.live_ids().into_iter()
    }

    /// A wake that rings each time a live session ends: a [`detach`](Self::detach), the
    /// close of the far end, or a session whose driver stopped. A holder that builds on
    /// [`live_peer_ids`](Self::live_peer_ids) reads it again then.
    #[must_use]
    // the registry and each holder that waits for a session end share the wake
    pub fn session_ended(&self) -> Arc<Notify> {
        self.registry.ended()
    }

    /// A builder preset that makes this the endpoint's *only* transport
    /// (no UDP, no relay) — for tests and single-purpose peers like a browser
    /// tab. A consumer that wants `WebRTC` to stay additive calls
    /// `Builder::add_custom_transport` directly instead.
    pub fn preset(self: &Arc<Self>) -> impl Preset {
        ExclusivePreset {
            factory: Arc::clone(self),
        }
    }
}

impl fmt::Debug for WebRtcTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sessions = self.registry.live_len();
        formatter
            .debug_struct("WebRtcTransport")
            .field("local_id", &self.local_id)
            .field("sessions", &sessions)
            .finish_non_exhaustive()
    }
}

impl CustomTransport for WebRtcTransport {
    fn bind(&self) -> io::Result<Box<dyn CustomEndpoint>> {
        let receiver = {
            let mut slot = self
                .inbound_rx
                .lock()
                .expect("inbound receiver mutex poisoned");
            slot.take()
                .ok_or_else(|| io::Error::other("WebRtcTransport is already bound to an endpoint"))
        }?;
        Ok(Box::new(WebRtcEndpoint::new(
            custom_addr(self.local_id),
            self.local_addrs.clone(),
            receiver,
            Arc::clone(&self.registry),
        )))
    }
}

struct ExclusivePreset {
    // the preset holds the transport it installs
    factory: Arc<WebRtcTransport>,
}

impl Preset for ExclusivePreset {
    fn apply(self, builder: Builder) -> Builder {
        // `Minimal` supplies the mandatory TLS crypto provider.
        let base = Minimal
            .apply(builder)
            .clear_ip_transports()
            .clear_relay_transports();
        base.clear_address_lookup()
            .add_custom_transport(self.factory)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    #[cfg(feature = "test-hooks")]
    use iroh::EndpointId;
    use iroh::SecretKey;
    use tokio::time;

    use super::WebRtcTransport;
    use crate::native::ice_config::IceConfig;
    use crate::native::{pending_answer, pending_offer};

    /// An attached session says where it sends: here the loopback candidate of the far side.
    #[test]
    fn an_attached_session_names_the_remote_of_its_selected_pair() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ice = IceConfig::loopback_only();
            let near_id = SecretKey::generate().public();
            let far_id = SecretKey::generate().public();
            let (offer, offer_envelope) = pending_offer::offer_with(near_id, &ice)
                .await
                .expect("offer");
            let (answer, answer_envelope) =
                pending_answer::answer_with(far_id, &offer_envelope, &ice)
                    .await
                    .expect("answer");
            let deadline = Duration::from_secs(30);
            let (near, far) = tokio::join!(
                offer.complete(&answer_envelope, deadline),
                answer.complete(deadline),
            );
            let near_transport = WebRtcTransport::new(near_id);
            let far_transport = WebRtcTransport::new(far_id);
            assert_eq!(
                near_transport.selected_remote(&far_id),
                None,
                "no session, no remote"
            );
            near_transport
                .attach(far_id, near.expect("the offerer connects"))
                .expect("attach the offerer");
            far_transport
                .attach(near_id, far.expect("the answerer connects"))
                .expect("attach the answerer");

            // A session says where it sends with its first datagram, so one goes each way. The
            // driver notes the address before it sends, so it is there once the datagram is.
            let ends = [(&near_transport, far_id), (&far_transport, near_id)];
            for (transport, remote) in ends {
                let sent = transport.registry.with_live(&remote, |session| {
                    session.out_tx.try_send(Bytes::from_static(b"datagram"))
                });
                sent.expect("an attached session").expect("a free queue");
            }
            for (transport, _) in ends {
                let receiver = transport.inbound_rx.lock().expect("receiver").take();
                let mut receiver = receiver.expect("the transport is not bound");
                let arrived = time::timeout(Duration::from_secs(20), receiver.recv()).await;
                let packet = arrived.expect("in time").expect("a datagram");
                assert_eq!(&packet.payload[..], b"datagram", "what the far side sent");
            }
            let selected = near_transport
                .selected_remote(&far_id)
                .expect("named by the first datagram");

            assert!(
                selected.address().ip().is_loopback(),
                "the far side is here"
            );
            assert!(!selected.is_relayed(), "no TURN server is in play");
        });
    }

    /// Whether the far side of an attached pair still holds its session a while after `end` ran
    /// on the near side. A close takes far less than the wait, and ICE consent far more.
    #[cfg(feature = "test-hooks")]
    async fn far_session_stays(end: impl FnOnce(&WebRtcTransport, &EndpointId)) -> bool {
        let ice = IceConfig::loopback_only();
        let near_id = SecretKey::generate().public();
        let far_id = SecretKey::generate().public();
        let (offer, offer_envelope) = pending_offer::offer_with(near_id, &ice)
            .await
            .expect("offer");
        let (answer, answer_envelope) = pending_answer::answer_with(far_id, &offer_envelope, &ice)
            .await
            .expect("answer");
        let deadline = Duration::from_secs(30);
        let (near, far) = tokio::join!(
            offer.complete(&answer_envelope, deadline),
            answer.complete(deadline),
        );
        let near_transport = WebRtcTransport::new(near_id);
        let far_transport = WebRtcTransport::new(far_id);
        near_transport
            .attach(far_id, near.expect("the offerer connects"))
            .expect("attach the offerer");
        far_transport
            .attach(near_id, far.expect("the answerer connects"))
            .expect("attach the answerer");

        end(&near_transport, &far_id);

        time::sleep(Duration::from_secs(3)).await;
        far_transport.has_session(&near_id)
    }

    /// A process that died sends no close: the far side keeps its session until ICE consent
    /// times out.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn an_aborted_session_sends_no_close() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let stays = Box::pin(far_session_stays(|near, _| {
                assert_eq!(near.abort_sessions(), 1, "one session to abort");
            }))
            .await;

            assert!(stays, "a close reached the far side");
        });
    }

    /// The control of the test above: a detach closes, so the far session is gone in the same
    /// wait.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_detached_session_sends_a_close() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let stays = Box::pin(far_session_stays(|near, far_id| {
                assert!(near.detach(far_id), "one session to detach");
            }))
            .await;

            assert!(!stays, "no close reached the far side");
        });
    }
}
