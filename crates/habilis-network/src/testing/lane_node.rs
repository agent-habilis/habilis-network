#[cfg(feature = "host")]
use crate::transport::UdpTransport;

#[cfg(feature = "host")]
use iroh::{EndpointId, SecretKey};

#[cfg(feature = "host")]
use crate::daemon::state::EventLoopState;
#[cfg(feature = "host")]
use crate::lifecycle::AliveClock;
#[cfg(feature = "host")]
use crate::protocol::identity::Identity;
#[cfg(feature = "host")]
use crate::protocol::{AuthorKey, Nickname};

#[cfg(feature = "host")]
#[cfg(feature = "host")]
use crate::daemon::handler_ctx;
#[cfg(feature = "host")]
#[cfg(feature = "host")]
use crate::gossip::event;
#[cfg(feature = "host")]
#[cfg(feature = "host")]
use crate::protocol::messages;

#[cfg(feature = "host")]
#[cfg(feature = "host")]
use crate::protocol;
#[cfg(feature = "host")]
#[cfg(feature = "host")]
use crate::transport;
#[cfg(feature = "host")]
#[cfg(feature = "host")]
use iroh_gossip as net;
#[cfg(feature = "host")]
#[cfg(feature = "host")]
use iroh_gossip as proto;
/// A real endpoint with a `WebRTC` handle, a gossip sender and everything a [`HandlerCtx`] borrows,
/// for a test that goes through the code that offers a session. The peer `bob` is a lane peer: it
/// has a relay address and no IP, so no frame can be sent to it before its session.
///
/// [`HandlerCtx`]: crate::daemon::handler_ctx::HandlerCtx
#[cfg(feature = "host")]
#[derive(Debug, Clone)]
pub(crate) struct LaneNode {
    pub(crate) endpoint: iroh::Endpoint,
    pub(crate) handle: habilis_network_iroh_webrtc_transport::WebRtcHandle,
    pub(crate) bob: EndpointId,
    pub(crate) gossip: net::Gossip,
    pub(crate) sender: transport::MeshSender,
    pub(crate) mesh: protocol::MeshId,
    pub(crate) identity: Identity,
    pub(crate) our_pubkey: AuthorKey,
    pub(crate) alive_clock: AliveClock,
    pub(crate) author: Nickname,
    pub(crate) sink: event::SilentSink,
    /// Whether the endpoint has UDP: [`Self::state`] says it as the endpoint has it.
    udp: UdpTransport,
}

#[cfg(feature = "host")]
impl LaneNode {
    /// A node with no UDP: it meets each peer over a session.
    pub(crate) async fn start() -> Self {
        Self::bind(UdpTransport::Absent, SecretKey::generate()).await
    }

    /// A node with UDP: it can dial the IP address of a peer.
    pub(crate) async fn with_udp() -> Self {
        Self::with_udp_and_key(SecretKey::generate()).await
    }

    /// Like [`Self::with_udp`], for a test that needs the node to have the lower or the higher id of a pair.
    pub(crate) async fn with_udp_and_key(key: SecretKey) -> Self {
        Self::bind(UdpTransport::Present, key).await
    }

    async fn bind(udp: UdpTransport, key: SecretKey) -> Self {
        use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};
        use iroh::endpoint::presets;

        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let transport = handle.transport();
        let base = iroh::Endpoint::builder(presets::Minimal).secret_key(key);
        let builder = base
            .relay_mode(iroh::RelayMode::Disabled)
            .clear_address_lookup()
            .add_custom_transport(transport);
        let builder = match udp {
            UdpTransport::Present => builder,
            UdpTransport::Absent => builder.clear_ip_transports(),
        };
        let endpoint = builder.bind().await.expect("bind a loopback endpoint");
        let gossip = net::Gossip::builder().spawn(endpoint.clone());
        let topic = gossip
            .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
            .await
            .expect("subscribe to a peerless topic");
        let (gossip_sender, _receiver) = topic.split();
        let identity = Identity::generate();
        let our_pubkey = identity.author_key();
        let alive_clock = AliveClock::new(our_pubkey);
        Self {
            endpoint,
            handle,
            bob: super::endpoint_id(77),
            gossip,
            sender: transport::MeshSender::new(gossip_sender).alive_clock(alive_clock.clone()),
            mesh: protocol::MeshId::from("test"),
            our_pubkey,
            alive_clock,
            identity,
            author: super::nick("alice"),
            sink: event::SilentSink,
            udp,
        }
    }

    /// Stops the gossip actor: a request to the sender returns an error from here on.
    pub(crate) async fn stop_gossip(&self) {
        super::stop_gossip(&self.gossip, &self.sender).await;
    }

    pub(crate) fn context(&self) -> handler_ctx::HandlerCtx<'_> {
        handler_ctx::HandlerCtx {
            sender: &self.sender,
            endpoint: &self.endpoint,
            mesh: &self.mesh,
            author: &self.author,
            identity: &self.identity,
            our_pubkey: self.our_pubkey,
            max_connections: 16,
            rendezvous_id: super::endpoint_id(9),
            external_msg_tx: None,
            sink: &self.sink,
        }
    }

    /// A state that has this node's `WebRTC` handle and knows `bob` by a relay address.
    pub(crate) fn state(&self) -> EventLoopState {
        let mut state = super::fresh_state();
        state.identity = self.identity.clone().into();
        state.alive_clock = self.alive_clock.clone();
        state.webrtc = Some(self.handle.clone());
        state.local_udp_transport = self.udp;
        state.unicast_pool = transport::UnicastPool::new(self.endpoint.clone(), false);
        state
            .names
            .insert(super::test_key("bob"), super::nick("bob"));
        state.bind_peer_endpoint(
            super::test_key("bob"),
            super::nick("bob"),
            iroh::EndpointAddr::new(self.bob)
                .with_relay_url("https://relay.invalid".parse().expect("relay url")),
        );
        state
    }

    pub(crate) fn frame_to_bob(&self) -> messages::Verified {
        protocol::Message::new_pong(
            &self.mesh,
            &self.author,
            super::test_key("bob"),
            &protocol::MessageId::random(),
        )
        .sign(&self.identity)
    }
}
