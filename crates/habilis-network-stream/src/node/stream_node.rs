//! The stream node: one endpoint that serves and opens streams.

use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use habilis_network::iroh::Endpoint;
use habilis_network::iroh::address_lookup::memory::MemoryLookup;
use habilis_network::iroh::protocol::Router;
use habilis_network::net::direct::{
    IceProfile, MAX_CONNECTIONS, MESH_WEBRTC_SIGNAL_ALPN, NUDGE_ALPN, NudgeAcceptor,
    PROBE_DEADLINE, PayloadPath, SignalAdmission, UdpTransport, WebRtcHandle, WebRtcSignalAcceptor,
    build_peer_webrtc, open_session, pair_needs_lane, wait_direct,
};
use habilis_network::net::{TransportOpts, add_peer_addr, address_book};
use habilis_network::protocol::{
    LookupOpts, MeshConfig, RelayChoice, RelayList, RelayListError, Transport, TransportPolicy,
};
use habilis_network::util::tuning::{MINT_ONLINE_WAIT, RENDEZVOUS_CLOSE, ROUTER_SHUTDOWN};
use zeroize::Zeroizing;

use super::StreamOpts;
use super::open_plan::{LanePlan, LaneState, OpenFacts, OpenPlan};
use crate::code;
use crate::error::StreamError;
use crate::hash::{ID_LEN, SECRET_LEN, StreamHash, StreamId, StreamSecret};
use crate::produce::{Producer, Registry, StreamAcceptor};
use crate::read::{Reader, Refused};

use habilis_network::net::EndpointError;
#[cfg(target_arch = "wasm32")]
use habilis_network::runtime;
use n0_future::time;
/// One endpoint serving and opening streams. It never joins a gossip mesh.
///
/// # Examples
///
/// A node binds an endpoint, and it creates the streams that it serves. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_stream::{StreamError, StreamNode, StreamOpts};
///
/// # async fn demo() -> Result<(), StreamError> {
/// let node = StreamNode::bind(&StreamOpts::default()).await?;
/// let mut producer = node.create().await;
/// producer.write(b"hello").await?;
/// producer.close().await?;
/// node.close().await;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct StreamNode {
    pub(super) endpoint: Endpoint,
    pub(super) router: Router,
    /// The sessions of this node, offered and answered.
    pub(super) webrtc: WebRtcHandle,
    /// The rounds of this node, offered and answered: the signal acceptor holds the same table.
    admission: SignalAdmission,
    // the node shares the registry with its producers and its acceptor
    registry: Arc<Registry>,
    lookups: LookupOpts,
    pub(super) transport: TransportPolicy,
    pub(super) transports: TransportOpts,
    ice: IceProfile,
    /// The address book of the endpoint: the producers this node has opened, and
    /// the peers of its `WebRTC` sessions.
    producers: MemoryLookup,
}

impl StreamNode {
    /// Stand up an endpoint with `opts`.
    ///
    /// # Errors
    /// # Errors
    /// [`StreamError::Options`] for a transport a stream does not use,
    /// [`StreamError::Bind`] when the relay list or the node does not start.
    pub async fn bind(options: &StreamOpts) -> Result<Self, StreamError> {
        if options.transport.contains(&Transport::Multihop) {
            return Err(StreamError::Options(
                "a stream has no multihop: it is one direct lane",
            ));
        }
        // An empty list is `udp,webrtc` for a stream: the mesh default has multihop.
        let list = if options.transport.is_empty() {
            &[Transport::Udp, Transport::WebRtc][..]
        } else {
            &options.transport
        };
        let relays =
            relay_list(&options.relay_urls).map_err(StreamError::bind("parse the relay list"))?;
        let config = MeshConfig::resolve(&options.lookup, relays, list)
            .map_err(StreamError::bind("resolve the mesh config"))?;
        let transports = TransportOpts::default().within(&config.transport);
        Self::bind_with(config.lookups, config.transport, transports).await
    }

    /// Stand up an endpoint that can reach the producer of `hash`: the hash's
    /// own lookups and transport list, narrowed to what this target has.
    ///
    /// # Errors
    /// # Errors
    /// As [`bind`](Self::bind): [`StreamError::Bind`] when the node does not start.
    pub async fn bind_for(hash: &StreamHash) -> Result<Self, StreamError> {
        let transports = TransportOpts::default().within(&hash.transport);
        Self::bind_with(hash.lookups.clone(), hash.transport.clone(), transports).await
    }

    async fn bind_with(
        lookups: LookupOpts,
        transport: TransportPolicy,
        transports: TransportOpts,
    ) -> Result<Self, StreamError> {
        #[cfg(target_arch = "wasm32")]
        runtime::refuse_in_browser(&lookups, &transport, transports)
            .map_err(StreamError::bind("start the stream node"))?;
        let (endpoint, webrtc) = build_peer_webrtc(&lookups, transports)
            .await
            .map_err(StreamError::bind("start the stream node"))?;
        let producers = address_book(&endpoint);
        // the producers and the acceptor share this registry with the node
        let registry = Arc::new(Registry::default());
        let ice = IceProfile::default().host_only(lookups.is_loopback());
        let mut router = Router::builder(endpoint.clone()).accept(
            crate::STREAM_ALPN,
            StreamAcceptor {
                registry: Arc::clone(&registry),
                relay_transport: PayloadPath::from(transport.allows(Transport::Relay)),
            },
        );
        let admission = SignalAdmission::new(MAX_CONNECTIONS);
        if transports.webrtc {
            let endpoint_id = endpoint.id();
            let acceptor: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                webrtc.clone(),
                endpoint.clone(),
                producers.clone(),
                endpoint_id,
                admission.clone(),
                ice,
            );
            router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, acceptor);
            // The answerer of a session dials this when the session attaches.
            router = router.accept(NUDGE_ALPN, NudgeAcceptor::new());
        }
        let router = router.spawn();
        Ok(Self {
            endpoint,
            router,
            webrtc,
            admission,
            registry,
            lookups,
            transport,
            transports,
            ice,
            producers,
        })
    }

    /// Open a new stream and return its writing end. Hand its
    /// [`hash`](Producer::hash) to the one consumer.
    ///
    /// With a relay lookup, it first waits (at most `MINT_ONLINE_WAIT`, once) for
    /// the endpoint to reach its home relay, so the hash carries it. Here and
    /// not in `bind`: a node that only reads never pays for it.
    pub async fn create(&self) -> Producer {
        use rand::RngCore as _;
        // `online` resolves only once a home relay is reached, so without a
        // relay lookup it would cost the whole wait.
        if self.lookups.relay_lookup != RelayChoice::Disabled {
            let _ = time::timeout(MINT_ONLINE_WAIT, self.endpoint.online()).await;
        }
        let mut id = [0; ID_LEN];
        let mut secret = Zeroizing::new([0; SECRET_LEN]);
        rand::rng().fill_bytes(&mut id);
        rand::rng().fill_bytes(&mut *secret);
        let hash = StreamHash {
            address: self.endpoint.addr(),
            lookups: self.lookups.clone(),
            transport: self.transport.clone(),
            id: StreamId::from(id),
            secret: StreamSecret::from(secret),
        };
        Producer::new(hash, Arc::clone(&self.registry))
    }

    /// Take the consumer slot of the stream behind `hash`.
    ///
    /// # Errors
    /// # Errors
    /// [`StreamError::Refused`] when the producer refuses the hash, or the only path is
    /// a relay the stream refuses. [`StreamError::Open`] when the producer cannot be
    /// reached or the stream cannot be opened.
    pub async fn open(&self, hash: &StreamHash) -> Result<Reader, StreamError> {
        let needs_lane = pair_needs_lane(&hash.address, UdpTransport::from(self.transports.udp));
        // A data channel needs `webrtc` on both ends: the producer's list is in
        // the hash, and a producer without it answers no offer. The relay carries
        // the bytes only if both lists allow it: the producer enforces its own, so
        // this side enforces the consumer's.
        let lane_allowed = self.transports.webrtc && hash.transport.allows(Transport::WebRtc);
        let lane_state = if !lane_allowed {
            LaneState::Unavailable
        } else if needs_lane && self.webrtc.has_session(&hash.address.id) {
            LaneState::Open
        } else {
            LaneState::Ready
        };
        let relay_ok: bool =
            self.transport.allows(Transport::Relay) && hash.transport.allows(Transport::Relay);
        let plan = OpenPlan::of(OpenFacts {
            needs_lane,
            lane: lane_state,
            relay_ok,
        });
        // Only a data channel could carry the bytes, and the pair has none:
        // what is left is the relay the stream refuses, so say so now rather
        // than after the direct-path probe.
        let OpenPlan::Connect {
            lane,
            require_direct,
        } = plan
        else {
            return Err(StreamError::Refused(Refused::RelayRefused));
        };
        add_peer_addr(&self.producers, hash.address.clone());
        // The WebRTC lane first: the connect below then finds the session's
        // path in the address book and can start on the data channel, rather
        // than on the relay a later attach would have to move it off.
        if lane != LanePlan::Skip
            && let Err(error) = open_session(
                &self.endpoint,
                &self.producers,
                hash.address.clone(),
                &self.webrtc,
                &self.admission,
                self.ice,
            )
            .await
            && lane == LanePlan::Require
        {
            if matches!(error, EndpointError::CapRefused { .. }) {
                return Err(StreamError::Refused(Refused::AtCap));
            }
            return Err(StreamError::Open {
                step: "open a WebRTC lane to the producer",
                source: error.into(),
            });
        }
        let connection = self
            .endpoint
            .connect(hash.address.clone(), crate::STREAM_ALPN)
            .await
            .map_err(StreamError::open("connect to the producer"))?;
        if require_direct && !wait_direct(&connection, PROBE_DEADLINE).await {
            connection.close(code::RELAY_REFUSED.into(), b"relay path refused");
            return Err(StreamError::Refused(Refused::RelayRefused));
        }
        let (mut send, recv) = connection
            .open_bi()
            .await
            .map_err(StreamError::open("open the stream"))?;
        send.write_all(hash.header_bytes().as_slice())
            .await
            .map_err(StreamError::open("send the stream hash"))?;
        send.finish()
            .map_err(StreamError::open("send the stream hash"))?;
        Ok(Reader::new(connection, recv))
    }

    /// Shut the node down, for every clone of it. Every stream still open is abandoned, and an [`open`](Self::open)
    /// that runs in another clone fails.
    ///
    /// Once it returns, the node holds no `WebRTC` session and gets none. The task that drove a session can run for up
    /// to 1 s more, to tell the far end that the session closed. The shutdown of the router has the limit
    /// `ROUTER_SHUTDOWN`: past it the endpoint is closed anyway, with a warning. An `open` that is held and not polled
    /// makes the close wait for that limit. Poll the close to its end: one that is dropped in the middle leaves the node
    /// half closed.
    pub async fn close(self) {
        self.close_within(ROUTER_SHUTDOWN).await;
    }

    /// [`Self::close`] with the limit of the shutdown of the router.
    ///
    /// Its twin for a mesh node is `close_router_within` in `habilis-network/src/daemon/shutdown/owned_endpoints.rs`.
    /// Past the limit the shutdown is polled on, not dropped: the task of the router aborts when it drops, and iroh
    /// does not resume a close of the endpoint that the task began.
    pub(super) async fn close_within(self, limit: Duration) {
        self.registry.clear();
        // Ends the rounds of the node, offered and answered, before it closes the endpoint.
        let mut shutdown = pin!(self.router.shutdown());
        let is_late = time::timeout(limit, shutdown.as_mut()).await.is_err();
        if is_late {
            tracing::warn!(
                target: "habilis_network::lifecycle",
                "router shutdown did not end in time; closing its endpoint"
            );
        }
        // It returns at once when the router began the close: the shutdown then ends it.
        let closing = async {
            self.endpoint.close().await;
            if is_late && !self.endpoint.is_closed() {
                let _ = shutdown.await;
            }
        };
        if time::timeout(RENDEZVOUS_CLOSE, closing).await.is_err() {
            tracing::warn!(
                target: "habilis_network::lifecycle",
                "the endpoint of the router did not close in time; abandoning it"
            );
        }
        // Last, so that the connections above close over the sessions that carry them.
        for peer in self.webrtc.live_peer_ids() {
            let _ = self.webrtc.detach(&peer);
        }
    }
}

/// The list `urls` name, or `None` for the default. Parsed as one list, so an
/// empty or bad entry is an error rather than a shrunk list.
fn relay_list(urls: &[String]) -> Result<Option<RelayList>, RelayListError> {
    if urls.is_empty() {
        return Ok(None);
    }
    let list: Result<RelayList, _> = urls.join(",").parse();
    list.map(Some)
}
