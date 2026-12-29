//! The mesh's `WebRTC` signalling plane: how two peers that cannot reach each
//! other over IP still end up holding a direct data channel.
//!
//! The engine already carries a `WebRtcHandle` into `build_endpoint`
//! (`lookup::TransportHandles`), but until this module nothing ever *filled*
//! it: the transport was registered and permanently empty, because a session
//! only exists once two peers have exchanged SDP, and nothing exchanged SDP.
//! This is that exchange.
//!
//! **The relay is the rendezvous.** One short-lived connection on
//! [`MESH_WEBRTC_SIGNAL_ALPN`] carries one JSEP envelope each way and closes.
//! Any transport will do, and over the relay is the interesting case — it is a
//! browser's only way to reach a peer behind NAT, and the mesh's own bootstrap
//! already homes every member on a relay rung. No file or gossip payload ever
//! crosses it; it exists to introduce two peers to each other.
//!
//! **Why a session should exist before the peer is grafted.** A live
//! connection gains a newly attached transport's path only when another
//! connection to the peer completes: that is when iroh opens new paths and
//! re-runs selection (the pinned fork's Initial fan-out patch). Grafting on the
//! attach event gives the pair that connection. A connection that stays up
//! across a later attach, as in a re-race, is moved by a `nudge`.
//!
//! Both roles are written once and split by target only where the JSEP APIs
//! genuinely differ (str0m natively, `RTCPeerConnection` in a tab). The wire
//! format — `SignalEnvelope` — is shared, so a browser and a CLI peer
//! negotiate with each other without either knowing which it is talking to.

// Per-target JSEP: only these two helpers differ by backend. Everything above — the ALPN, the
// envelope framing, the identity rule, the logging — is written once.
#[cfg(not(target_arch = "wasm32"))]
mod backend_native;
#[cfg(target_arch = "wasm32")]
mod backend_web;
pub(crate) mod close_code;
pub(crate) mod consts;
pub(crate) mod dial_signal;
pub(crate) mod ice_profile;
pub(crate) mod lane_needs;
pub(crate) mod negotiate_session;
pub(crate) mod nudge_acceptor;
pub(crate) mod offer;
pub(crate) mod open_session;
pub(crate) mod rendezvous;
pub(crate) mod retry;
mod round_connection;
pub(crate) mod session_policy;
pub(crate) mod signal_deadlines;
#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) mod signal_peer;
pub(crate) mod udp_transport;
pub(crate) mod web_rtc_signal_acceptor;

pub use consts::{MESH_WEBRTC_SIGNAL_ALPN, NUDGE_ALPN};
pub use ice_profile::IceProfile;
pub use nudge_acceptor::NudgeAcceptor;
pub use open_session::open_session;
pub use session_policy::pair_needs_lane;
pub use udp_transport::UdpTransport;
pub use web_rtc_signal_acceptor::WebRtcSignalAcceptor;

#[cfg(not(target_arch = "wasm32"))]
use backend_native::{build_answer, build_offer};
#[cfg(target_arch = "wasm32")]
use backend_web::{build_answer, build_offer};

// Host-only: two real loopback endpoints and a tokio runtime. The logic under
// test is written once for both targets, but a browser cannot bind an endpoint.
//
// These are in-src rather than in `tests/` because `WebRtcSignalAcceptor` is
// `pub(crate)` — and it should stay that way. Before them this whole plane
// (the ALPN, the acceptor, the dialer, the retry tick) had no coverage
// anywhere in the workspace: `habilis-network-iroh-webrtc-transport`'s loopback test
// hands envelopes over in memory, and `agent-share`'s tests exercise the
// *share's* signal ALPN, not this one.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use crate::daemon::state::{DirectState, ProbeId, RendezvousFlag};
    use crate::transport::ceiling::DialReason;
    use crate::transport::webrtc::session_policy::Role;
    use std::time::Duration;
    #[cfg(feature = "iroh-test-utils")]
    use tokio::time::Instant as tokio_Instant;

    use habilis_network_iroh_webrtc_transport::WebRtcTransport;
    use iroh::endpoint::presets;
    use iroh::protocol::Router;
    use iroh::{RelayMap, RelayMode, SecretKey};

    use super::close_code::{CAP_REFUSED, SIGNAL_ABORTED, SIGNAL_FAILED};
    #[cfg(feature = "iroh-test-utils")]
    use super::nudge_acceptor;
    use super::signal_deadlines::SignalDeadlines;
    use super::{
        IceProfile, MESH_WEBRTC_SIGNAL_ALPN, NUDGE_ALPN, NudgeAcceptor, UdpTransport,
        WebRtcSignalAcceptor, backend_native, dial_signal, lane_needs, negotiate_session,
        open_session, rendezvous, retry, session_policy, web_rtc_signal_acceptor,
    };
    use crate::daemon::{event_loop, handler_ctx};
    use crate::lookup::{AddressBook, EndpointError};
    use crate::transport::admission::{Refusal, SignalAdmission};
    use crate::transport::probe::PathKind;
    use crate::util::tuning::MAX_CONNECTIONS;
    use habilis_network_iroh_webrtc_transport::{
        MAX_ENVELOPE_BYTES, Rung, SignalEnvelope, WebRtcHandle, block_rung,
    };
    use iroh::endpoint::{Connection, ConnectionError, IdleTimeout, QuicTransportConfig};
    use iroh::protocol::{AcceptError, ProtocolHandler};
    use iroh::{Endpoint, EndpointAddr, EndpointId};

    use crate::daemon::state;
    use crate::gossip::event;
    #[cfg(feature = "iroh-test-utils")]
    use crate::lookup::test_relay;
    use crate::transport::{PayloadPath, probe};
    use crate::util::{clock, tuning};
    use crate::{lookup, testing, transport};
    use iroh_gossip::api::Event;
    use iroh_gossip::net::Gossip as irohgossip_Gossip;
    use iroh_gossip::proto;
    use n0_future::time::Instant as n0future_Instant;
    #[cfg(feature = "iroh-test-utils")]
    use std::mem;
    use std::net::{Ipv4Addr, Ipv4Addr as std_Ipv4Addr, SocketAddr, UdpSocket};
    use std::sync::{Arc, Mutex as std_Mutex, mpsc as std_mpsc};
    use std::time::Instant as std_Instant;
    use std::{future, thread};
    use tokio::sync::{Notify, mpsc, oneshot, watch};
    use tokio::{runtime, time};
    fn relay_addr() -> iroh::TransportAddr {
        iroh::TransportAddr::Relay("https://relay.example".parse().expect("a relay url"))
    }

    /// A browser: relay only, because wasm has no IP stack.
    fn browser_shaped(id: EndpointId) -> EndpointAddr {
        EndpointAddr::from_parts(id, [relay_addr()])
    }

    /// A native peer: always advertises at least one IP transport.
    fn native_shaped(id: EndpointId) -> EndpointAddr {
        EndpointAddr::from_parts(
            id,
            [
                iroh::TransportAddr::Ip("127.0.0.1:4433".parse().expect("a socket address")),
                relay_addr(),
            ],
        )
    }

    /// The lane is for peers that cannot be reached any other way.
    ///
    /// A regression guard, not a unit test of a one-liner: without this gate the
    /// mesh negotiated a data channel with *every* peer, so two native peers ran
    /// gossip over a transport measured at 6× less throughput and 36× the
    /// latency of the QUIC path they already had.
    #[test]
    fn a_udp_pair_races_until_udp_is_selected() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            session_policy::wants_session(false, None, false),
            "a udp pair races the punch"
        );
        assert!(
            !session_policy::wants_session(false, Some(PathKind::Ip), false),
            "udp won; no round"
        );
        assert!(
            session_policy::wants_session(true, None, false),
            "a lane pair always negotiates"
        );
        assert!(
            session_policy::wants_session(true, Some(PathKind::Ip), true),
            "a lane pair's session is its only direct path"
        );
    }

    // A pair proven direct with no session proved its UDP path; a cold or
    // idled-out pool must not start the race again on every alive tick.
    #[test]
    fn a_proven_udp_pair_is_not_raced_again() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            !session_policy::wants_session(false, None, true),
            "proven direct, no live connection to read"
        );
        assert!(
            !session_policy::wants_session(false, Some(PathKind::WebRtc), true),
            "proven direct, riding a session"
        );
    }

    // The proof of a direct path is a state of the engine, and only a watcher on a
    // pooled connection takes it back. When the admission table reads the relay as the
    // selected path, the proof is stale: the pair offers, as one that was never proven.
    #[test]
    fn a_proven_pair_that_reads_as_relay_is_offered_a_session() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            session_policy::wants_session(false, Some(PathKind::Relay), true),
            "a proven pair that reads as relay is offered a session"
        );
    }

    // Only the lower id watches a pooled connection, so when the higher id is the one
    // that sends, the lower id never sees the direct path go. The higher id then offers
    // by itself, once its own reading contradicts the proof; the lower id wins a crossing.
    #[test]
    fn the_higher_id_offers_when_the_proof_of_a_direct_path_is_stale() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            session_policy::waits_for_the_offer(Role::Higher, false, None, false),
            "nothing to say"
        );
        assert!(
            session_policy::waits_for_the_offer(Role::Higher, false, Some(PathKind::Ip), true),
            "the proof holds"
        );
        assert!(
            !session_policy::waits_for_the_offer(Role::Higher, true, None, false),
            "a frame is held for the peer"
        );
        assert!(
            !session_policy::waits_for_the_offer(Role::Higher, false, Some(PathKind::Relay), true),
            "the pair reads as relay although it was proven"
        );
        assert!(
            session_policy::waits_for_the_offer(Role::Higher, false, Some(PathKind::Relay), false),
            "never proven: the lower id offers"
        );
        assert!(
            !session_policy::waits_for_the_offer(Role::Lower, false, Some(PathKind::Ip), true),
            "the lower id never waits"
        );
    }

    // Only the relay reads below a session: multihop is peer to peer, so its proof stays, and an
    // unproven pair has no proof to take back.
    #[test]
    fn only_a_proven_pair_on_the_relay_reads_below_a_session() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            session_policy::reads_below_a_session(Some(PathKind::Relay), true),
            "a proven pair on the relay is demoted"
        );
        assert!(
            !session_policy::reads_below_a_session(Some(PathKind::Relay), false),
            "an unproven pair on the relay has no proof to take back"
        );
        for kind in [
            Some(PathKind::Ip),
            Some(PathKind::WebRtc),
            Some(PathKind::Multihop),
            None,
        ] {
            assert!(
                !session_policy::reads_below_a_session(kind, true),
                "{kind:?}"
            );
        }
    }

    // A pair that multihop carries is off the relay, so it is proven direct, but a
    // session ranks above multihop. The pair offers whether or not a pooled
    // connection exists: the kind comes from the watcher, or from the admission
    // table when the pool has closed an idle connection.
    #[test]
    fn a_pair_on_multihop_is_offered_a_session_even_when_proven_direct() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            session_policy::wants_session(false, Some(PathKind::Multihop), true),
            "a pair on multihop is offered a session even when proven direct"
        );
        let watched_after_the_pool_closed_it = None;
        let read_from_the_admission_table = Some(PathKind::Multihop);
        let kind = probe::pair_kind(
            watched_after_the_pool_closed_it,
            read_from_the_admission_table,
        );
        assert!(
            session_policy::wants_session(false, kind, true),
            "an idle pair on multihop still offers"
        );
    }

    #[test]
    fn only_a_peer_without_ip_needs_the_webrtc_lane() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = SecretKey::from_bytes(&[5u8; 32]).public();
        assert!(
            lane_needs::needs_webrtc_lane(&browser_shaped(id)),
            "a browser-shaped peer needs the webrtc lane"
        );
        assert!(
            !lane_needs::needs_webrtc_lane(&native_shaped(id)),
            "a native-shaped peer does not need the webrtc lane"
        );

        // Nothing advertised at all is not browser-shaped: a native peer with
        // its IP transports cleared keeps its relay transport, which is
        // `browser_shaped` above. An address with no transports at all only
        // ever means "not known yet", and reading it as a browser would let
        // the retry pass open a lane with every native peer. See
        // `an_address_with_no_transports_is_unknown_not_a_browser`.
        assert!(
            !lane_needs::needs_webrtc_lane(&EndpointAddr::new(id)),
            "a peer with an ip address does not need the webrtc lane"
        );
    }

    /// A mixed pair needs the lane **whichever end is looking**.
    ///
    /// This is the case the first version of the gate got wrong. The lower
    /// `EndpointId` dials, so when a browser is the lower id it is the browser
    /// that evaluates the gate — and it sees the *native* peer's IP. Testing
    /// only the remote made it skip, while the native peer sat waiting to be
    /// dialled, and the pair silently never got a channel.
    /// **An address we know nothing about is not a browser.**
    ///
    /// The retry pass had no address to hand and built a bare one, which has no
    /// transports at all. That reads as "advertises no IP", so every native peer
    /// looked like a browser and the pass opened a data channel with all of
    /// them, spending the direct-peer slots that browsers actually need.
    #[test]
    fn an_address_with_no_transports_is_unknown_not_a_browser() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = SecretKey::from_bytes(&[7u8; 32]).public();
        assert!(
            !lane_needs::needs_webrtc_lane(&EndpointAddr::new(id)),
            "an address carrying no transports says nothing about the peer"
        );
        // The real relay-only shape still must.
        assert!(
            lane_needs::needs_webrtc_lane(&browser_shaped(id)),
            "an address with no transports is unknown, not a browser"
        );
    }

    #[test]
    fn a_mixed_pair_needs_the_lane_from_either_side() {
        let _guard = ::habilis_network_test_tracing::init();
        let browser = browser_shaped(SecretKey::from_bytes(&[6u8; 32]).public());
        let native = native_shaped(SecretKey::from_bytes(&[7u8; 32]).public());

        let pair_needs_lane = |local: &EndpointAddr, remote: &EndpointAddr| {
            lane_needs::needs_webrtc_lane(remote) || lane_needs::needs_webrtc_lane(local)
        };

        assert!(
            pair_needs_lane(&browser, &native),
            "browser looking at a native peer must still offer"
        );
        assert!(
            pair_needs_lane(&native, &browser),
            "native looking at a browser must still offer"
        );
        assert!(
            pair_needs_lane(&browser, &browser),
            "two browsers have no other transport"
        );
        assert!(
            !pair_needs_lane(&native, &native),
            "two native peers must stay on iroh's own transports"
        );
    }

    /// **A node's own lane is a fact about the node, not about its address
    /// snapshot.** A browser whose relay link just dropped has an empty
    /// endpoint address for a moment; read through `needs_webrtc_lane` that
    /// is "unknown", and a pair with a native peer was left on iroh's own
    /// transports — which a browser does not have. Observed in Safari: every
    /// probe timed out and the peer stayed relay-only for good.
    #[test]
    fn a_node_without_ip_needs_the_lane_even_while_its_own_address_is_empty() {
        let _guard = ::habilis_network_test_tracing::init();
        let native = native_shaped(SecretKey::from_bytes(&[7u8; 32]).public());
        // The address is not consulted at all for the local end; a node
        // without IP transports needs the lane, full stop.
        assert!(
            session_policy::pair_needs_lane(&native, UdpTransport::Absent),
            "a node with no IP transport must offer whatever its address says"
        );
        assert!(
            lane_needs::local_needs_webrtc_lane(UdpTransport::Absent),
            "a node without ip needs the lane even while its own address is empty"
        );
        assert!(
            !session_policy::pair_needs_lane(&native, UdpTransport::Present),
            "two IP-capable peers stay on iroh's own transports"
        );
    }

    /// Short enough that a test finishes, long enough that a loopback dial and
    /// a QUIC handshake comfortably fit inside it.
    pub(super) fn quick() -> SignalDeadlines {
        SignalDeadlines {
            exchange: Duration::from_millis(400),
            round: Duration::from_millis(900),
        }
    }

    /// Offline: loopback only, no relay, no address lookup.
    pub(super) async fn endpoint() -> (Endpoint, WebRtcHandle) {
        let key = SecretKey::generate();
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let transport = handle.transport();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled);
        let builder = builder
            .clear_address_lookup()
            .add_custom_transport(transport);
        let on_loopback = builder
            .clear_ip_transports()
            .bind_addr((Ipv4Addr::LOCALHOST, 0));
        let listening = on_loopback.expect("a loopback address");
        let endpoint: Endpoint = listening.bind().await.expect("bind loopback endpoint");
        (endpoint, handle)
    }

    /// **A test endpoint is on loopback only.** A process of the host that kept the port of an earlier holder dials an
    /// address of the host, and the router of the test logs a WARN for its protocol.
    #[test]
    fn a_test_endpoint_is_bound_on_loopback_only() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (node, _hub) = endpoint().await;
                let (keyed, _keyed_hub) = endpoint_with(SecretKey::generate()).await;

                assert_loopback_only(&node);
                assert_loopback_only(&keyed);

                node.close().await;
                keyed.close().await;
            },
        );
    }

    fn assert_loopback_only(endpoint: &Endpoint) {
        let bound = endpoint.bound_sockets();
        let mut addresses = bound.iter();
        let on_loopback = addresses.all(|address| address.ip().is_loopback());
        assert!(!bound.is_empty() && on_loopback, "bound on {bound:?}");
    }

    /// [`endpoint`] with the key given.
    async fn endpoint_with(key: SecretKey) -> (Endpoint, WebRtcHandle) {
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let transport = handle.transport();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled);
        let builder = builder
            .clear_address_lookup()
            .add_custom_transport(transport);
        let on_loopback = builder
            .clear_ip_transports()
            .bind_addr((Ipv4Addr::LOCALHOST, 0));
        let listening = on_loopback.expect("a loopback address");
        let endpoint: Endpoint = listening.bind().await.expect("bind loopback endpoint");
        (endpoint, handle)
    }

    pub(super) fn serve(
        endpoint: &Endpoint,
        handle: &WebRtcHandle,
        admission: &SignalAdmission,
    ) -> Router {
        serve_within(endpoint, handle, admission, quick())
    }

    /// [`serve`] with the deadlines given.
    fn serve_within(
        endpoint: &Endpoint,
        handle: &WebRtcHandle,
        admission: &SignalAdmission,
        deadlines: SignalDeadlines,
    ) -> Router {
        let signal = acceptor(endpoint, handle, admission, deadlines);
        let router = Router::builder(endpoint.clone());
        let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
        let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
        router.spawn()
    }

    /// [`serve`], and a protocol that only holds a connection. A test that dials over the session uses
    /// that one: the signal acceptor takes a new connection for a new offer.
    fn serve_and_hold(
        endpoint: &Endpoint,
        handle: &WebRtcHandle,
        admission: &SignalAdmission,
    ) -> Router {
        let signal = acceptor(endpoint, handle, admission, quick());
        let router = Router::builder(endpoint.clone());
        let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
        let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
        let router = router.accept(transport::UNICAST_ALPN, HoldUnicast);
        router.spawn()
    }

    /// The signal acceptor of a test node.
    fn acceptor(
        endpoint: &Endpoint,
        handle: &WebRtcHandle,
        admission: &SignalAdmission,
        deadlines: SignalDeadlines,
    ) -> WebRtcSignalAcceptor {
        let book = lookup::address_book(&endpoint.clone());
        let signal: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
            handle.clone(),
            endpoint.clone(),
            book,
            endpoint.id(),
            admission.clone(),
            // Host candidates only: these tests must not touch STUN.
            IceProfile { host_only: true },
        );
        signal.deadlines(deadlines)
    }

    /// Wait for `check` to hold, or give up. Polling beats a fixed sleep: the
    /// release happens on a spawned task's drop, which has no completion signal
    /// to await.
    async fn until(mut check: impl FnMut() -> bool) -> bool {
        for _ in 0..100 {
            if check() {
                return true;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
        check()
    }

    /// A peer that connects and never opens a stream must not pin the answer
    /// task, and must not pin its admission slot either.
    ///
    /// Before the deadline and the guard, `answer_one` blocked on `accept_bi`
    /// forever — the peer's QUIC keep-alives meant the connection never idled
    /// out — and the task was detached from the Router's `JoinSet`, so nothing
    /// reaped it.
    #[test]
    fn a_connection_that_never_opens_a_stream_is_released() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);

                let (client, _client_hub) = endpoint().await;
                let connection = client
                    .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                    .await
                    .expect("dial the signal ALPN");
                assert!(
                    until(|| admission.in_flight() == 1).await,
                    "the offer should have been admitted"
                );

                // Never open a bi-stream; just hold the connection open.
                assert!(
                    until(|| admission.in_flight() == 0).await,
                    "a stalled offer must release its slot on the exchange deadline"
                );
                assert_eq!(
                    server_hub.session_count(),
                    0,
                    "a connection that never opens a stream holds no session"
                );

                connection.close(0u32.into(), b"done");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// One peer, many connections, one task.
    ///
    /// Admission is keyed by the TLS-proven remote id and happens *before* the
    /// spawn, so a peer cannot multiply our task count by reconnecting. It used
    /// to be able to: every connection spawned its own detached task holding
    /// its own `Connection`, with nothing bounding either.
    #[test]
    fn many_connections_from_one_peer_yield_one_task() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);

                let (client, _client_hub) = endpoint().await;
                let mut conns = Vec::new();
                for _ in 0..5 {
                    conns.push(
                        client
                            .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                            .await
                            .expect("dial the signal ALPN"),
                    );
                }

                // Give every accept a chance to run, then assert the ceiling held
                // throughout rather than only at the end.
                for _ in 0..12 {
                    assert!(
                        admission.in_flight() <= 1,
                        "one peer must never hold more than one slot"
                    );
                    time::sleep(Duration::from_millis(25)).await;
                }

                for connection in conns {
                    connection.close(0u32.into(), b"done");
                }
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// **A node with a ceiling of two holds four sessions that wait for their link, and the fifth offer
    /// is answered.**
    ///
    /// The ceiling is the setting of the node (C). No offer is refused for it. The session
    /// that was used least recently is detached when the fifth attaches, so the node keeps
    /// twice the ceiling.
    #[test]
    fn a_node_with_a_ceiling_of_two_answers_a_fifth_offer_and_detaches_the_oldest() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(2);
                let router = serve(&server, &server_hub, &admission);

                let mut clients = Vec::new();
                for _ in 0..5 {
                    let (client, client_hub) = endpoint().await;
                    dial_signal::dial_signal_with(
                        &client,
                        &lookup::address_book(&client),
                        server.addr(),
                        &client_hub,
                        quick(),
                        IceProfile { host_only: true },
                    )
                    .await
                    .expect("every offer attaches");
                    clients.push((client, client_hub));
                }

                assert!(
                    until(|| !server_hub.has_session(&clients[0].0.id())).await,
                    "the least recently used session is detached"
                );
                for (client, _) in &clients[1..] {
                    assert!(
                        server_hub.has_session(&client.id()),
                        "each later session is still attached at a ceiling of two"
                    );
                }
                assert_eq!(
                    server_hub.session_count(),
                    4,
                    "the node holds twice its ceiling"
                );

                router.shutdown().await.expect("shutdown");
                for (client, _) in clients {
                    client.close().await;
                }
                server.close().await;
            },
        );
    }

    /// **The evicted peer reads code 11 on its offer.** At a ceiling of one, the third session
    /// evicts the first. The first peer offers again at once, and the dialer reads the refusal as the
    /// `EVICTED` code, so it can wait instead of taking the place back.
    #[test]
    fn a_peer_whose_session_was_evicted_reads_the_evicted_code_on_its_next_offer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(1);
                let router = serve(&server, &server_hub, &admission);

                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                let (third, third_hub) = endpoint().await;
                for (client, hub) in [
                    (&first, &first_hub),
                    (&second, &second_hub),
                    (&third, &third_hub),
                ] {
                    dial_signal::dial_signal_with(
                        client,
                        &lookup::address_book(client),
                        server.addr(),
                        hub,
                        quick(),
                        IceProfile { host_only: true },
                    )
                    .await
                    .expect("an offer attaches");
                }
                assert!(
                    until(|| !server_hub.has_session(&first.id())).await,
                    "the first session was evicted"
                );
                assert!(
                    until(|| !first_hub.has_session(&server.id())).await,
                    "the evicted peer reads the end of its session, and only then offers again"
                );

                let error = dial_signal::dial_signal_with(
                    &first,
                    &lookup::address_book(&first),
                    server.addr(),
                    &first_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect_err("the evicted peer is refused for a minute");
                assert!(
                    matches!(error, EndpointError::CapRefused { .. }),
                    "the dialer reads the refusal as a code to wait on: {error:#}"
                );
                assert!(
                    server_hub.has_session(&third.id()),
                    "the newcomer keeps its place"
                );

                router.shutdown().await.expect("shutdown");
                first.close().await;
                second.close().await;
                third.close().await;
                server.close().await;
            },
        );
    }

    /// The offer of an evicted peer is refused, and our own offer to that peer goes on: the pair keeps one of the two rounds.
    #[test]
    fn the_refused_offer_of_the_lower_id_leaves_our_offer_alone() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let mut keys = [SecretKey::generate(), SecretKey::generate()];
                keys.sort_by_key(SecretKey::public);
                let [lower, higher] = keys;
                let (server, server_hub) = endpoint_with(higher).await;
                let admission = SignalAdmission::new(1);
                let router = serve(&server, &server_hub, &admission);
                let (first, first_hub) = endpoint_with(lower).await;
                let (second, second_hub) = endpoint().await;
                let (third, third_hub) = endpoint().await;
                let offer = async |client: &Endpoint, hub: &WebRtcHandle| {
                    let book = lookup::address_book(client);
                    let ice = IceProfile { host_only: true };
                    dial_signal::dial_signal_with(client, &book, server.addr(), hub, quick(), ice)
                        .await
                };
                for (client, hub) in [
                    (&first, &first_hub),
                    (&second, &second_hub),
                    (&third, &third_hub),
                ] {
                    offer(client, hub).await.expect("an offer attaches");
                }
                assert!(
                    until(|| !first_hub.has_session(&server.id())).await,
                    "the third session evicted the first"
                );

                let ours = admission
                    .try_admit_offer(first.id(), &server_hub)
                    .expect("our offer to the evicted peer");
                let refused = offer(&first, &first_hub).await;
                assert!(refused.is_err(), "the evicted peer is refused");
                assert!(
                    admission.negotiating(first.id()),
                    "the refused offer ended our round, and the pair has none"
                );

                drop(ours);
                router.shutdown().await.expect("shutdown");
                first.close().await;
                second.close().await;
                third.close().await;
                server.close().await;
            },
        );
    }

    /// `Router::shutdown` must reach the spawned answer tasks.
    ///
    /// They are not in the Router's own `JoinSet` — spawning is deliberate, so
    /// a multi-second negotiation does not serialize inbound offers, and so the
    /// browser's `!Send` JSEP future has somewhere to live. `ProtocolHandler`'s
    /// `shutdown` hook is what replaces that reachability.
    /// Like [`endpoint`], but with the address-lookup store intact, so
    /// `add_peer_addr` has somewhere to register and a bare-id dial has
    /// something to resolve through.
    async fn endpoint_with_lookup() -> (Endpoint, WebRtcHandle) {
        let key = SecretKey::generate();
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let transport = handle.transport();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled)
            .add_custom_transport(transport);
        let endpoint: Endpoint = builder.bind().await.expect("bind loopback endpoint");
        (endpoint, handle)
    }

    /// Like [`endpoint_with_lookup`], with the path selector of the product and no IP path to select.
    /// The signal round of a loopback pair goes over IP, and iroh looks for no other address of a peer
    /// while an IP path is selected. The block is for this endpoint only.
    async fn endpoint_that_selects_no_ip() -> (Endpoint, WebRtcHandle) {
        let key = SecretKey::generate();
        block_rung(key.public(), Rung::Ip, true);
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled);
        let builder = builder.add_custom_transport(handle.transport());
        let builder = builder.path_selector(handle.path_selector());
        let endpoint: Endpoint = builder.bind().await.expect("bind loopback endpoint");
        (endpoint, handle)
    }

    /// A gossip gate that keeps what became of each connection that reached it, for the text of a
    /// failed test.
    #[derive(Debug, Clone)]
    struct WatchedGate<Gate> {
        gate: Gate,
        // The router holds the gate, and the test reads what it saw.
        seen: Arc<std_Mutex<Vec<String>>>,
    }

    impl<Gate: ProtocolHandler> ProtocolHandler for WatchedGate<Gate> {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let index = {
                let mut seen = self.seen.lock().expect("no poison");
                seen.push("held by the gate".to_owned());
                seen.len() - 1
            };
            let watched = connection.clone();
            let outcome = self.gate.accept(connection).await;
            let reason = watched.close_reason();
            let state: String =
                reason.map_or_else(|| "open".to_owned(), |reason| format!("closed: {reason:?}"));
            let all_paths = watched.paths();
            let mut paths = Vec::new();
            for path in all_paths.iter() {
                let (address, selected) = (path.remote_addr(), path.is_selected());
                paths.push(format!("{address:?} selected: {selected}"));
            }
            self.seen.lock().expect("no poison")[index] = format!("{state}, paths {paths:?}");
            outcome
        }

        async fn shutdown(&self) {
            self.gate.shutdown().await;
        }
    }

    /// The selected path of `connection`, read until it is the session or 2 s are over.
    async fn session_or_other_path(connection: &Connection) -> PathKind {
        let deadline = time::Instant::now() + Duration::from_secs(2);
        while probe::selected_kind(connection) != PathKind::WebRtc
            && time::Instant::now() < deadline
        {
            time::sleep(Duration::from_millis(20)).await;
        }
        probe::selected_kind(connection)
    }

    /// **The load-bearing assumption of the whole `WebRTC` lane**: after a
    /// session is attached and [`register_session_addr`] has run, a dial by
    /// *bare id* — which is all iroh-gossip's actor ever dials with — must
    /// resolve to the custom-transport path and connect over the data
    /// channel. The client selects no IP path and has no relay, so a success
    /// here is that resolution working and nothing else.
    #[test]
    fn a_bare_id_dial_resolves_to_the_attached_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint_with_lookup().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve_and_hold(&server, &server_hub, &admission);

                let (client, client_hub) = endpoint_that_selects_no_ip().await;
                dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    server.addr(),
                    &client_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the signal round must attach a session");
                assert!(
                    client_hub.has_session(&server.id()),
                    "a bare id dial resolves to the attached session"
                );

                web_rtc_signal_acceptor::register_session_addr(
                    &lookup::address_book(&client),
                    server.id(),
                );

                let connection: Connection = time::timeout(
                    Duration::from_secs(10),
                    client.connect(EndpointAddr::new(server.id()), transport::UNICAST_ALPN),
                )
                .await
                .expect("a bare-id dial must not hang")
                .expect("a bare-id dial must resolve through the registered custom address");
                let selected = session_or_other_path(&connection).await;
                connection.close(0u32.into(), b"done");
                assert_eq!(selected, PathKind::WebRtc, "the dial rides the session");

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The address of a peer in the book is replaced when the peer tells a new one. The address of its
    /// attached session is no word of the peer, so it stays, and it goes when the session is gone.
    #[test]
    fn a_new_address_of_a_peer_keeps_the_address_of_its_attached_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint_with_lookup().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);

                let (client, client_hub) = endpoint_with_lookup().await;
                let mut state = testing::fresh_state();
                state.webrtc = Some(client_hub.clone());
                state.address_book = lookup::address_book(&client);
                let session = iroh::TransportAddr::Custom(
                    habilis_network_iroh_webrtc_transport::custom_addr(server.id()),
                );
                let in_book = |node: &state::EventLoopState| {
                    let info = node.address_book.info_of(server.id());
                    info.expect("the book has the peer").into_endpoint_addr()
                };
                let tells = |node: &mut state::EventLoopState, port: u16| {
                    let at = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
                    let address = EndpointAddr::new(server.id()).with_ip_addr(at);
                    let number = u32::from(port);
                    node.note_card_address(testing::test_key("bob"), number, address.clone());
                    node.register_addresses(server.id());
                    address
                };

                let before = tells(&mut state, 4001);
                assert_eq!(in_book(&state), before, "no session is attached");
                dial_signal::dial_signal_with(
                    &client,
                    &state.address_book,
                    server.addr(),
                    &client_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the signal round must attach a session");
                web_rtc_signal_acceptor::register_session_addr(&state.address_book, server.id());

                let mut during = tells(&mut state, 4002);
                during.addrs.insert(session);
                assert_eq!(in_book(&state), during, "the session is attached");

                assert!(client_hub.detach(&server.id()), "a session is attached");
                assert!(
                    until(|| !client_hub.has_session(&server.id())).await,
                    "the session is gone"
                );
                let after = tells(&mut state, 4003);
                assert_eq!(in_book(&state), after, "the session is gone");

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The **reverse** of [`a_bare_id_dial_resolves_to_the_attached_session`],
    /// and the direction the native/web matrix caught missing: the *answerer*
    /// dialing the *offerer* by bare id. The production acceptor registers the
    /// offerer's custom address on attach, and a data channel is symmetric —
    /// so this dial must ride the session exactly like the forward one. In the
    /// matrix, every conn dialed in this direction sat on the relay until the
    /// accept gate refused it.
    #[test]
    fn a_bare_id_dial_rides_the_session_from_the_answerer_too() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint_that_selects_no_ip().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);

                let (client, client_hub) = endpoint_with_lookup().await;
                let client_admission = SignalAdmission::new(MAX_CONNECTIONS);
                let client_router = serve_and_hold(&client, &client_hub, &client_admission);
                dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    server.addr(),
                    &client_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the signal round must attach a session");
                assert!(
                    until(|| server_hub.has_session(&client.id())).await,
                    "the answerer's hub must hold the session"
                );
                // `register_session_addr` runs in the acceptor task right after the
                // attach the poll above observed; give it a beat to land.
                time::sleep(Duration::from_millis(200)).await;

                let connection: Connection = time::timeout(
                    Duration::from_secs(10),
                    server.connect(EndpointAddr::new(client.id()), transport::UNICAST_ALPN),
                )
                .await
                .expect("an answerer's bare-id dial must not hang")
                .expect(
                    "an answerer's bare-id dial must resolve through the registered custom address",
                );
                let selected = session_or_other_path(&connection).await;
                connection.close(0u32.into(), b"done");
                assert_eq!(selected, PathKind::WebRtc, "the dial rides the session");

                router.shutdown().await.expect("shutdown");
                client_router.shutdown().await.expect("shutdown");
                server.close().await;
                client.close().await;
            },
        );
    }

    /// The whole lookup-only browser story in one offline test: with a
    /// session attached and its address registered, an **iroh-gossip graft
    /// by bare id** must connect over the session and pass the lookup-only
    /// accept gate. This is the layer above [`a_bare_id_dial_resolves_to_the_attached_session`]:
    /// the gossip actor does its own dialing, and it is the actor's dial —
    /// not ours — that the rendezvous link depends on.
    #[test]
    fn a_gossip_graft_by_bare_id_rides_the_attached_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use futures_util::StreamExt as _;
                use iroh_gossip::net::{GOSSIP_ALPN, Gossip};

                let (server, server_hub) = endpoint_that_selects_no_ip().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let server_gossip = Gossip::builder().spawn(server.clone());
                // One Router for both ALPNs: `Router::spawn` overrides the endpoint's
                // ALPN list, so a second Router silently unregisters the first's.
                let book = lookup::address_book(&server.clone());
                let signal: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                    server_hub.clone(),
                    server.clone(),
                    book,
                    server.id(),
                    admission.clone(),
                    IceProfile { host_only: true },
                );
                let signal = signal.deadlines(quick());
                let router = Router::builder(server.clone());
                let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
                let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
                let gate = super::super::DirectOnlyGossip::new(
                    server_gossip.clone(),
                    PayloadPath::DirectOnly,
                    None,
                    super::super::PathGate::SelectedOnly,
                );
                let gate = WatchedGate {
                    gate,
                    seen: Arc::default(),
                };
                let at_the_gate = Arc::clone(&gate.seen);
                let router = router.accept(GOSSIP_ALPN, gate);
                let router: Router = router.spawn();

                let (client, client_hub) = endpoint_that_selects_no_ip().await;
                let client_gossip = Gossip::builder().spawn(client.clone());

                dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    server.addr(),
                    &client_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the signal round must attach a session");
                web_rtc_signal_acceptor::register_session_addr(
                    &lookup::address_book(&client),
                    server.id(),
                );

                let topic = proto::TopicId::from_bytes([9u8; 32]);
                let mut server_topic = server_gossip
                    .subscribe(topic, vec![])
                    .await
                    .expect("server subscribes");
                let mut client_topic = client_gossip
                    .subscribe(topic, vec![server.id()])
                    .await
                    .expect("client subscribes and grafts by bare id");

                // The first events of each side. A stream that ended gives `None` at once, again and again.
                let mut events = Vec::new();
                let linked = time::timeout(Duration::from_secs(20), async {
                    loop {
                        tokio::select! {
                            event = client_topic.next() => {
                                if matches!(
                                    event,
                                    Some(Ok(Event::NeighborUp(id))) if id == server.id()
                                ) {
                                    return;
                                }
                                if let Some(event) = event && events.len() < 16 {
                                    events.push(format!("client: {event:?}"));
                                }
                            }
                            event = server_topic.next() => {
                                if let Some(event) = event && events.len() < 16 {
                                    events.push(format!("server: {event:?}"));
                                }
                            }
                        }
                    }
                })
                .await;
                let at_the_gate = at_the_gate.lock().expect("no poison").clone();
                let at_the_server = server_hub.has_session(&client.id());
                let at_the_client = client_hub.has_session(&server.id());
                let case: &str = if !(at_the_server && at_the_client) {
                    "(c) a session ended"
                } else if at_the_gate.is_empty() {
                    "(a) no dial reached the gate"
                } else if !at_the_gate.iter().any(|seen| seen.starts_with("open")) {
                    "(b) the gate let no dial through"
                } else {
                    "(d) a dial is through and no neighbour came"
                };
                assert!(
                    linked.is_ok(),
                    "{case}: the graft dial must ride the attached session through the lookup-only \
                     gate. A session at the server: {at_the_server}, at the client: {at_the_client}. \
                     The gossip connections at the gate: {at_the_gate:?}. The events: {events:?}"
                );

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The failing browser topology, natively: both ends also hold a relay
    /// path. The graft's connection then opens over the relay first, and the
    /// lookup-only gate passes only if selection *migrates* to the attached
    /// session within the hold. This is the exact cell the matrix kept
    /// failing; everything below the relay's presence is covered by
    /// [`a_gossip_graft_by_bare_id_rides_the_attached_session`].
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_gossip_graft_prefers_the_session_over_the_relay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use futures_util::StreamExt as _;
                use iroh_gossip::net::{GOSSIP_ALPN, Gossip};

                let _ = tracing_subscriber::fmt()
                    .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                    .with_test_writer()
                    .try_init();

                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let with_relay = |key: SecretKey, handle: &WebRtcHandle, browser_shaped: bool| {
                    let relay_url = relay_url.clone();
                    let transport = handle.transport();
                    let selector = handle.path_selector();
                    async move {
                        let builder = Endpoint::builder(presets::Minimal)
                            .secret_key(key)
                            .relay_mode(RelayMode::custom([relay_url]));
                        let builder = builder
                            .add_custom_transport(transport)
                            .path_selector(selector);
                        // A browser has no IP stack: without this, localhost punches
                        // a UDP path inside the held connection and the gate passes
                        // on a path a tab could never have.
                        let builder = if browser_shaped {
                            builder.clear_ip_transports()
                        } else {
                            builder
                        };
                        builder.bind().await.expect("bind endpoint with relay")
                    }
                };
                let server_key = SecretKey::generate();
                let server_hub = WebRtcHandle::new(WebRtcTransport::new(server_key.public()));
                let server = with_relay(server_key, &server_hub, false).await;
                let client_key = SecretKey::generate();
                let client_hub = WebRtcHandle::new(WebRtcTransport::new(client_key.public()));
                let client = with_relay(client_key, &client_hub, true).await;

                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let server_gossip = Gossip::builder().spawn(server.clone());
                let book = lookup::address_book(&server.clone());
                let signal: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                    server_hub.clone(),
                    server.clone(),
                    book,
                    server.id(),
                    admission.clone(),
                    IceProfile { host_only: true },
                );
                let router = Router::builder(server.clone());
                let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
                let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
                let router = router.accept(
                    GOSSIP_ALPN,
                    super::super::DirectOnlyGossip::new(
                        server_gossip.clone(),
                        PayloadPath::DirectOnly,
                        None,
                        super::super::PathGate::SelectedOnly,
                    ),
                );
                let router: Router = router.spawn();

                let client_gossip = Gossip::builder().spawn(client.clone());
                // The relay-homed address, as `register_rendezvous` hands a joiner.
                let relay_addr = EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());
                dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    relay_addr,
                    &client_hub,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                )
                .await
                .expect("the signal round must attach a session over the relay");
                web_rtc_signal_acceptor::register_session_addr(
                    &lookup::address_book(&client),
                    server.id(),
                );

                let topic = proto::TopicId::from_bytes([11u8; 32]);
                let mut server_topic = server_gossip
                    .subscribe(topic, vec![])
                    .await
                    .expect("server subscribes");
                let mut client_topic = client_gossip
                    .subscribe(topic, vec![server.id()])
                    .await
                    .expect("client subscribes and grafts by bare id");

                let linked = time::timeout(Duration::from_secs(40), async {
                    loop {
                        tokio::select! {
                            event = client_topic.next() => {
                                if matches!(
                                    event,
                                    Some(Ok(Event::NeighborUp(id))) if id == server.id()
                                ) {
                                    return;
                                }
                            }
                            event = server_topic.next() => {
                                let _ = event;
                            }
                        }
                    }
                })
                .await;
                assert!(
                    linked.is_ok(),
                    "with a session attached, the graft must not stay pinned to the relay"
                );

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A pair with no UDP: the higher id (the answerer of the session round)
    /// dials a connection over the relay, and the lower id offers a session
    /// while that connection is still held. iroh opens a new path only from the
    /// client side of a connection, and only on a path event of its own
    /// endpoint. The offerer's nudge reaches the answerer's endpoint as an
    /// inbound connect, which gives it no event for the connection it dialed, so
    /// the answerer must nudge once after its attach. Without it the accepted
    /// connection stays on the relay and the relay policy closes it.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_connection_dialed_by_the_answerer_leaves_the_relay_when_the_session_attaches() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::{AcceptError, ProtocolHandler};

                const HOLD_ALPN: &[u8] = b"habilis-mesh/test-hold/0";

                #[derive(Debug, Clone)]
                struct Hold(mpsc::Sender<bool>);
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        let direct = super::super::payload_path::wait_direct(
                            &connection,
                            Duration::from_secs(12),
                        )
                        .await;
                        let _ = self.0.send(direct).await;
                        connection.closed().await;
                        Ok(())
                    }
                }

                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let bind = |key: SecretKey, handle: &WebRtcHandle| {
                    let relay_url = relay_url.clone();
                    let transport = handle.transport();
                    let selector = handle.path_selector();
                    async move {
                        let builder = Endpoint::builder(presets::Minimal)
                            .secret_key(key)
                            .relay_mode(RelayMode::custom([relay_url]))
                            .add_custom_transport(transport);
                        builder
                            .path_selector(selector)
                            .clear_ip_transports()
                            .bind()
                            .await
                            .expect("bind endpoint with relay")
                    }
                };
                let (mut low_key, mut high_key) = (SecretKey::generate(), SecretKey::generate());
                if low_key.public() > high_key.public() {
                    mem::swap(&mut low_key, &mut high_key);
                }
                let low_hub = WebRtcHandle::new(WebRtcTransport::new(low_key.public()));
                let low = bind(low_key, &low_hub).await;
                let high_hub = WebRtcHandle::new(WebRtcTransport::new(high_key.public()));
                let high = bind(high_key, &high_hub).await;

                let (held_tx, mut held_rx) = mpsc::channel(1);
                let low_router: Router = Router::builder(low.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(HOLD_ALPN, Hold(held_tx))
                    .spawn();
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let book = lookup::address_book(&high.clone());
                let signal: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                    high_hub.clone(),
                    high.clone(),
                    book,
                    high.id(),
                    admission,
                    IceProfile { host_only: true },
                );
                let router = Router::builder(high.clone());
                let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
                let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
                let high_router: Router = router.spawn();

                let low_on_relay = EndpointAddr::new(low.id()).with_relay_url(relay_url.clone());
                let high_on_relay = EndpointAddr::new(high.id()).with_relay_url(relay_url.clone());
                let held = high
                    .connect(low_on_relay, HOLD_ALPN)
                    .await
                    .expect("the answerer dials the offerer over the relay");

                dial_signal::dial_signal_with(
                    &low,
                    &lookup::address_book(&low),
                    high_on_relay,
                    &low_hub,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                )
                .await
                .expect("the offerer attaches a session");
                web_rtc_signal_acceptor::register_session_addr(
                    &lookup::address_book(&low),
                    high.id(),
                );
                nudge_acceptor::nudge(&low, high.id()).await;

                let direct = time::timeout(Duration::from_secs(20), held_rx.recv())
                    .await
                    .expect("the held connection reports in time")
                    .expect("the channel is open");
                assert!(
                    direct,
                    "the connection that the answerer dialed must leave the relay once the session is attached"
                );

                held.close(0u32.into(), b"done");
                high_router.shutdown().await.expect("shutdown");
                low_router.shutdown().await.expect("shutdown");
                low.close().await;
                high.close().await;
            },
        );
    }

    /// A relayed connection still open when the session attaches, which is
    /// what the beacon's accept gate does to a graft for up to its deadline:
    /// iroh then holds a selected relay path to the remote and consults no
    /// address lookup for it, so registering the session address in a lookup
    /// alone left every later bare-id dial on the relay. Observed as a
    /// browser-first mesh cell that never linked.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_bare_id_dial_rides_the_session_past_a_held_relay_link() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::endpoint::Connection;
                use iroh::protocol::{AcceptError, ProtocolHandler};

                /// Keeps every accepted connection open until the dialer closes it.
                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }
                const HOLD_ALPN: &[u8] = b"habilis-network/test-hold";

                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                // No IP on either side, as between a tab and a tab-held beacon: the
                // relay and the session are the only paths there are.
                let relay_only = |key: SecretKey, handle: &WebRtcHandle| {
                    let builder = Endpoint::builder(presets::Minimal);
                    let builder = builder.secret_key(key);
                    let builder = builder.relay_mode(RelayMode::custom([relay_url.clone()]));
                    let builder = builder.add_custom_transport(handle.transport());
                    let builder = builder.path_selector(handle.path_selector());
                    let builder = builder.clear_ip_transports();
                    async move { builder.bind().await.expect("bind relay-only endpoint") }
                };
                let server_key = SecretKey::generate();
                let server_hub = WebRtcHandle::new(WebRtcTransport::new(server_key.public()));
                let server = relay_only(server_key, &server_hub).await;
                let client_key = SecretKey::generate();
                let client_hub = WebRtcHandle::new(WebRtcTransport::new(client_key.public()));
                let client = relay_only(client_key, &client_hub).await;

                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let book = lookup::address_book(&server.clone());
                let signal: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                    server_hub.clone(),
                    server.clone(),
                    book,
                    server.id(),
                    admission.clone(),
                    IceProfile { host_only: true },
                );
                let router = Router::builder(server.clone());
                let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
                let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
                let router = router.accept(HOLD_ALPN, Hold);
                let router: Router = router.spawn();

                let relay_addr = EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());
                let held = client
                    .connect(relay_addr.clone(), HOLD_ALPN)
                    .await
                    .expect("a relayed connection before any session");
                dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    relay_addr,
                    &client_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the signal round must attach a session");

                let connection: Connection = time::timeout(
                    Duration::from_secs(10),
                    client.connect(EndpointAddr::new(server.id()), HOLD_ALPN),
                )
                .await
                .expect("a bare-id dial must not hang")
                .expect("a bare-id dial must connect");
                let direct =
                    super::super::payload_path::wait_direct(&connection, Duration::from_secs(10))
                        .await;
                connection.close(0u32.into(), b"done");
                held.close(0u32.into(), b"done");
                assert!(
                    direct,
                    "a dial after the attach must reach the session, not only the relay"
                );

                router.shutdown().await.expect("shutdown");
                client.close().await;
                server.close().await;
            },
        );
    }

    /// An endpoint on the local relay, with its transports from `handle`. A browser-shaped one has
    /// no IP stack: without `clear_ip_transports`, localhost punches a UDP path inside the held
    /// connection and the gate passes on a path a tab could never have.
    #[cfg(feature = "iroh-test-utils")]
    async fn bind_with_relay(
        relay_url: iroh::RelayUrl,
        key: SecretKey,
        handle: &WebRtcHandle,
        browser_shaped: bool,
    ) -> Endpoint {
        let transport = handle.transport();
        let selector = handle.path_selector();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::custom([relay_url]));
        let builder = builder
            .add_custom_transport(transport)
            .path_selector(selector);
        let builder = if browser_shaped {
            builder.clear_ip_transports()
        } else {
            builder
        };
        builder.bind().await.expect("bind endpoint with relay")
    }

    /// The real join order: the graft is attempted *before* any session
    /// exists — the gate holds the relayed connection for its deadline and
    /// closes it — and only then does the session attach. The re-graft after
    /// the refusal must still link; if a refused connection poisons later
    /// dials to the same peer, this is the test that says so.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_graft_recovers_after_a_refused_relay_attempt() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use futures_util::StreamExt as _;
                use iroh_gossip::net::{GOSSIP_ALPN, Gossip};

                let _ = tracing_subscriber::fmt()
                    .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                    .with_test_writer()
                    .try_init();

                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let server_key = SecretKey::generate();
                let server_hub = WebRtcHandle::new(WebRtcTransport::new(server_key.public()));
                let server =
                    bind_with_relay(relay_url.clone(), server_key, &server_hub, false).await;
                let client_key = SecretKey::generate();
                let client_hub = WebRtcHandle::new(WebRtcTransport::new(client_key.public()));
                let client =
                    bind_with_relay(relay_url.clone(), client_key, &client_hub, true).await;

                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let server_gossip = Gossip::builder().spawn(server.clone());
                let book = lookup::address_book(&server.clone());
                let signal: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                    server_hub.clone(),
                    server.clone(),
                    book,
                    server.id(),
                    admission.clone(),
                    IceProfile { host_only: true },
                );
                let router = Router::builder(server.clone());
                let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
                let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
                let router = router.accept(
                    GOSSIP_ALPN,
                    super::super::DirectOnlyGossip::new(
                        server_gossip.clone(),
                        PayloadPath::DirectOnly,
                        None,
                        super::super::PathGate::SelectedOnly,
                    ),
                );
                let router: Router = router.spawn();

                let client_gossip = Gossip::builder().spawn(client.clone());
                // What register_rendezvous does for a joiner: the relay-homed
                // address, registered before the first graft dial.
                lookup::add_peer_addr(
                    &lookup::address_book(&client),
                    EndpointAddr::new(server.id()).with_relay_url(relay_url.clone()),
                );
                let topic = proto::TopicId::from_bytes([13u8; 32]);
                let mut server_topic = server_gossip
                    .subscribe(topic, vec![])
                    .await
                    .expect("server subscribes");
                // The graft attempt with nothing but the relay: held, then refused.
                let (client_sender, mut client_rx) = client_gossip
                    .subscribe(topic, vec![server.id()])
                    .await
                    .expect("client subscribes")
                    .split();

                // Outlast the gate's hold (15 s) so the refusal has happened.
                time::sleep(Duration::from_secs(17)).await;

                // Now the session, as the heal tick would drive it.
                let relay_addr = EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());
                dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    relay_addr,
                    &client_hub,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                )
                .await
                .expect("the signal round must attach a session over the relay");
                web_rtc_signal_acceptor::register_session_addr(
                    &lookup::address_book(&client),
                    server.id(),
                );

                let linked = time::timeout(Duration::from_secs(40), async {
                    loop {
                        client_sender
                            .join_peers(vec![server.id()])
                            .await
                            .expect("re-graft");
                        let deadline = tokio_Instant::now() + Duration::from_secs(5);
                        loop {
                            tokio::select! {
                                event = client_rx.next() => {
                                    if matches!(
                                        event,
                                        Some(Ok(Event::NeighborUp(id))) if id == server.id()
                                    ) {
                                        return;
                                    }
                                }
                                event = server_topic.next() => {
                                    let _ = event;
                                }
                                () = time::sleep_until(deadline) => {
                                    break;
                                }
                            }
                        }
                    }
                })
                .await;
                assert!(
                    linked.is_ok(),
                    "a refused relay-only graft must not poison the re-graft over the session"
                );

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// Offer to `server` and read its answer, then go no further: the answering side waits for a session that never
    /// comes. Gives the connection of that round.
    async fn offer_without_an_attach(
        client: &Endpoint,
        hub: &WebRtcHandle,
        server: &Endpoint,
    ) -> Connection {
        let round = offer_that_is_answered(client, hub, server);
        let (connection, _offer) = Box::pin(round).await;
        connection
    }

    /// Offer to `server` and read its answer: the answering side waits for the session now. Gives the connection of the
    /// round, and the offer with the answer to it.
    async fn offer_that_is_answered(
        client: &Endpoint,
        hub: &WebRtcHandle,
        server: &Endpoint,
    ) -> (Connection, backend_native::Offer) {
        let offer = super::build_offer(client.id(), hub, IceProfile { host_only: true })
            .await
            .expect("build an offer");
        let bytes = serde_json::to_vec(offer.envelope()).expect("the offer serializes");
        let connection = client
            .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
            .await
            .expect("dial the signal ALPN");
        let raw =
            web_rtc_signal_acceptor::exchange_envelopes(&connection, &bytes, server.id(), quick())
                .await
                .expect("the server answers the offer");
        let answer: SignalEnvelope = serde_json::from_slice(&raw).expect("the answer parses");
        (connection, offer.answer(answer))
    }

    /// What the offerer does once its offer is answered.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum AfterTheAnswer {
        Attaches,
        GivesUp,
        SaysNothing,
    }

    /// **A caller that finds a round ends as the answer to the peer does.** The answer left already, or it takes the place
    /// of an offer of this node that the call waits for. The call makes no offer of its own. It gets the session, or the
    /// error of the answer when the peer gives up or says nothing to the deadline.
    #[test]
    fn a_caller_that_finds_an_answer_ends_as_the_answer_does() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                for (then, our_offer_runs) in [
                    (AfterTheAnswer::Attaches, false),
                    (AfterTheAnswer::GivesUp, false),
                    (AfterTheAnswer::SaysNothing, false),
                    (AfterTheAnswer::Attaches, true),
                    (AfterTheAnswer::GivesUp, true),
                    (AfterTheAnswer::SaysNothing, true),
                ] {
                    let deadlines = match then {
                        AfterTheAnswer::SaysNothing => SignalDeadlines {
                            exchange: Duration::from_secs(2),
                            round: Duration::from_secs(1),
                        },
                        AfterTheAnswer::Attaches | AfterTheAnswer::GivesUp => {
                            SignalDeadlines::DEFAULT
                        }
                    };
                    // The offer of the lower id wins, so the peer has it.
                    let mut keys = [SecretKey::generate(), SecretKey::generate()];
                    keys.sort_by_key(SecretKey::public);
                    let [lower, higher] = keys;
                    let (server, server_hub) = endpoint_with(higher).await;
                    let rounds = SignalAdmission::new(MAX_CONNECTIONS);
                    let router = serve_within(&server, &server_hub, &rounds, deadlines);
                    let (client, client_hub) = endpoint_with(lower).await;
                    let peer = client.id();
                    let ours = our_offer_runs.then(|| {
                        rounds
                            .try_admit_offer(peer, &server_hub)
                            .expect("a free slot")
                    });
                    let mut round = Box::pin(offer_that_is_answered(&client, &client_hub, &server));
                    let found = if our_offer_runs {
                        None
                    } else {
                        Some(round.as_mut().await)
                    };

                    let book = lookup::address_book(&server);
                    let opened = open_session(
                        &server,
                        &book,
                        client.addr(),
                        &server_hub,
                        &rounds,
                        IceProfile { host_only: true },
                    );
                    let client_goes_on = async {
                        let (connection, offer) = match found {
                            Some(answered) => answered,
                            None => round.await,
                        };
                        match then {
                            AfterTheAnswer::Attaches => {
                                let attached = offer.complete(server.id(), &client_hub).await;
                                attached.expect("the offerer has the session");
                            }
                            AfterTheAnswer::GivesUp => {
                                connection.close(SIGNAL_ABORTED.into(), b"offer given up");
                            }
                            AfterTheAnswer::SaysNothing => {}
                        }
                        connection
                    };
                    let (opened, _connection) = tokio::join!(opened, client_goes_on);

                    let attaches = then == AfterTheAnswer::Attaches;
                    assert_eq!(
                        (opened.is_ok(), server_hub.has_session(&client.id())),
                        (attaches, attaches),
                        "the call ends as the answer does, {then:?}, our offer runs {our_offer_runs}: {opened:?}"
                    );
                    assert_eq!(
                        rounds.rounds_begun(),
                        1 + usize::from(our_offer_runs),
                        "no offer of the call, {then:?}, our offer runs {our_offer_runs}"
                    );
                    drop(ours);
                    router.shutdown().await.expect("shutdown");
                    client.close().await;
                }
            },
        );
    }

    /// **A peer has 1 round: the newest one.** A peer that gives its offer up and offers again is answered at once. The
    /// answer to the older offer has nobody to attach to, and it does not hold the place of the peer to its deadline.
    #[test]
    fn a_peer_that_gives_its_offer_up_is_answered_on_its_next_offer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router =
                    serve_within(&server, &server_hub, &admission, SignalDeadlines::DEFAULT);
                let (client, client_hub) = endpoint().await;

                drop(Box::pin(offer_without_an_attach(&client, &client_hub, &server)).await);
                let again = dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    server.addr(),
                    &client_hub,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                )
                .await;

                router.shutdown().await.expect("shutdown");
                client.close().await;
                server.close().await;
                again.expect("the next offer of the peer is answered");
            },
        );
    }

    /// **An answer ends when the peer says that it gave its offer up, and at no other close.** The offerer closes the
    /// connection of a round that is done too, and the answering side can still wait for its half of the session then.
    #[test]
    fn an_answer_ends_when_the_peer_gives_its_offer_up_and_not_when_its_round_is_done() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router =
                    serve_within(&server, &server_hub, &admission, SignalDeadlines::DEFAULT);

                let mut ended = Vec::new();
                for code in [0, SIGNAL_ABORTED] {
                    let (client, client_hub) = endpoint().await;
                    let round = offer_without_an_attach(&client, &client_hub, &server);
                    let connection = Box::pin(round).await;
                    let before = admission.in_flight();
                    connection.close(code.into(), b"test");
                    let gone = time::timeout(Duration::from_secs(2), async {
                        while admission.in_flight() == before {
                            time::sleep(Duration::from_millis(10)).await;
                        }
                    });
                    ended.push(gone.await.is_ok());
                    client.close().await;
                }

                router.shutdown().await.expect("shutdown");
                server.close().await;
                assert_eq!(
                    ended,
                    [false, true],
                    "whether the answer ended at the close of a round that is done, and of an offer given up"
                );
            },
        );
    }

    /// **An older connection that arrives late costs a peer one try.** On a slow path the connection of a round that the
    /// peer gave up can come up after the one of its next round, and it takes the place of that round. The peer reads
    /// the end of its round at once, not at a deadline, and its next offer gets the session.
    #[test]
    fn an_older_connection_that_comes_late_costs_the_peer_one_try() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router =
                    serve_within(&server, &server_hub, &admission, SignalDeadlines::DEFAULT);
                let (client, client_hub) = endpoint().await;

                let round = offer_without_an_attach(&client, &client_hub, &server);
                let newer = Box::pin(round).await;
                let older = client
                    .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                    .await
                    .expect("the older connection comes up");
                let told = time::timeout(Duration::from_secs(1), newer.closed()).await;
                older.close(SIGNAL_ABORTED.into(), b"offer given up");
                let again = dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    server.addr(),
                    &client_hub,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                )
                .await;

                router.shutdown().await.expect("shutdown");
                client.close().await;
                server.close().await;
                assert!(told.is_ok(), "the peer waits for the end of its round");
                again.expect("the next offer of the peer is answered");
            },
        );
    }

    /// A signal handler that never answers and tells the code of the close.
    #[derive(Debug, Clone)]
    struct CloseWatcher {
        offered: mpsc::UnboundedSender<()>,
        closed: mpsc::UnboundedSender<ConnectionError>,
    }

    impl ProtocolHandler for CloseWatcher {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let _streams = connection.accept_bi().await?;
            let _ = self.offered.send(());
            let _ = self.closed.send(connection.closed().await);
            Ok(())
        }
    }

    /// **An offer that is given up says so.** The answering side then keeps no place for it.
    #[test]
    fn an_offer_that_is_given_up_closes_with_the_code_that_says_so() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (offered_tx, mut offered) = mpsc::unbounded_channel();
                let (closed_tx, mut closed) = mpsc::unbounded_channel();
                let (server, _server_hub) = endpoint().await;
                let watcher = CloseWatcher {
                    offered: offered_tx,
                    closed: closed_tx,
                };
                let router = Router::builder(server.clone())
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, watcher)
                    .spawn();
                let (client, client_hub) = endpoint().await;

                let book = lookup::address_book(&client);
                let ice = IceProfile { host_only: true };
                let offer = Box::pin(dial_signal::dial_signal_with(
                    &client,
                    &book,
                    server.addr(),
                    &client_hub,
                    SignalDeadlines::DEFAULT,
                    ice,
                ));
                tokio::select! {
                    ended = offer => panic!("nobody answers the offer: {ended:?}"),
                    _ = offered.recv() => {}
                }
                let close = time::timeout(Duration::from_secs(5), closed.recv()).await;

                router.shutdown().await.expect("shutdown");
                client.close().await;
                server.close().await;
                let close = close.expect("the close comes at once").expect("a close");
                assert!(
                    matches!(
                        close,
                        ConnectionError::ApplicationClosed(ref reason)
                            if reason.error_code == SIGNAL_ABORTED.into()
                    ),
                    "the close does not say that the offer was given up: {close:?}"
                );
            },
        );
    }

    /// **The dial of an open ends when the offer of the peer takes the slot.** An offer that arrives late would end the
    /// session that the pair has by then.
    #[test]
    fn an_open_that_loses_its_slot_gives_its_offer_up_at_once() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (offered_tx, mut offered) = mpsc::unbounded_channel();
                let (closed_tx, mut closed) = mpsc::unbounded_channel();
                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                let ((lower, _lower_hub), (higher, higher_hub)) = if first.id() < second.id() {
                    ((first, first_hub), (second, second_hub))
                } else {
                    ((second, second_hub), (first, first_hub))
                };
                let watcher = CloseWatcher {
                    offered: offered_tx,
                    closed: closed_tx,
                };
                let router = Router::builder(lower.clone())
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, watcher)
                    .spawn();
                let book = lookup::address_book(&higher);
                let rounds = SignalAdmission::new(4);
                let open = Box::pin(open_session(
                    &higher,
                    &book,
                    lower.addr(),
                    &higher_hub,
                    &rounds,
                    IceProfile { host_only: true },
                ));

                let peer = lower.id();
                let claimed = async {
                    offered.recv().await.expect("the offer arrives");
                    let answer = rounds
                        .try_admit_answer(peer, &higher_hub, higher.id())
                        .expect("the offer of the lower id takes the slot");
                    let close = time::timeout(Duration::from_secs(5), closed.recv()).await;
                    drop(answer);
                    close
                };
                let close = tokio::select! {
                    ended = open => panic!("the open waits for the round of the peer: {ended:?}"),
                    close = claimed => close,
                };

                router.shutdown().await.expect("shutdown");
                higher.close().await;
                let close = close.expect("the close comes at once").expect("a close");
                assert!(
                    matches!(
                        close,
                        ConnectionError::ApplicationClosed(ref reason)
                            if reason.error_code == SIGNAL_ABORTED.into()
                    ),
                    "the close does not say that the offer was given up: {close:?}"
                );
            },
        );
    }

    /// A signal acceptor that tells of each offer that it has refused or taken.
    #[derive(Debug, Clone)]
    struct ToldAcceptor {
        acceptor: WebRtcSignalAcceptor,
        decided: mpsc::UnboundedSender<()>,
    }

    impl ProtocolHandler for ToldAcceptor {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let accepted = self.acceptor.accept(connection).await;
            let _ = self.decided.send(());
            accepted
        }
    }

    /// [`serve_within`] with a receiver that gets each decision about an offer.
    fn serve_told(
        endpoint: &Endpoint,
        handle: &WebRtcHandle,
        admission: &SignalAdmission,
        deadlines: SignalDeadlines,
    ) -> (Router, mpsc::UnboundedReceiver<()>) {
        let (decided, decisions) = mpsc::unbounded_channel();
        let acceptor = acceptor(endpoint, handle, admission, deadlines);
        let router = Router::builder(endpoint.clone())
            .accept(MESH_WEBRTC_SIGNAL_ALPN, ToldAcceptor { acceptor, decided })
            .spawn();
        (router, decisions)
    }

    /// Two nodes, the one with the lower id first.
    async fn endpoints_by_id() -> [(Endpoint, WebRtcHandle); 2] {
        let mut nodes = [endpoint().await, endpoint().await];
        nodes.sort_by_key(|(node, _hub)| node.id());
        nodes
    }

    /// **A crossed offer ends no open.** The open that made the offer, and the open that waits for the same round, both
    /// wait for the offer of the lower id and take its session.
    #[test]
    fn the_opens_of_a_crossed_offer_take_the_session_of_the_offer_that_won() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let ice = IceProfile { host_only: true };
                let deadlines = SignalDeadlines::DEFAULT;
                let [(lower, lower_hub), (higher, higher_hub)] = endpoints_by_id().await;
                let lower_rounds = SignalAdmission::new(4);
                let (lower_router, mut decisions) =
                    serve_told(&lower, &lower_hub, &lower_rounds, deadlines);
                let higher_rounds = SignalAdmission::new(4);
                let higher_router = serve_within(&higher, &higher_hub, &higher_rounds, deadlines);
                let winner = lower_rounds
                    .try_admit_offer(higher.id(), &lower_hub)
                    .expect("the lower id has a round of its own");

                let book = lookup::address_book(&higher);
                let open = || {
                    let peer = lower.addr();
                    Box::pin(open_session(
                        &higher,
                        &book,
                        peer,
                        &higher_hub,
                        &higher_rounds,
                        ice,
                    ))
                };
                let (mut offers, mut waits) = (open(), open());
                let refused = async {
                    let decision = decisions.recv().await;
                    decision.expect("the offer arrives");
                    time::sleep(Duration::from_millis(500)).await;
                };
                tokio::select! {
                    ended = &mut offers => panic!("the refusal ended the open that offers: {ended:?}"),
                    ended = &mut waits => panic!("the refusal ended the open that waits: {ended:?}"),
                    () = refused => {}
                }
                let lower_book = lookup::address_book(&lower);
                let offer = Box::pin(dial_signal::dial_signal(
                    &lower,
                    &lower_book,
                    higher.addr(),
                    &lower_hub,
                    deadlines,
                    ice,
                    &winner,
                ));
                let (offer, offers, waits) = tokio::join!(offer, offers, waits);

                lower_router.shutdown().await.expect("shutdown");
                higher_router.shutdown().await.expect("shutdown");
                offer.expect("the offer of the lower id attaches");
                offers.expect("the open that offered takes the session");
                waits.expect("the open that waited takes the session");
            },
        );
    }

    /// **An offer that won and then ends holds back no open.** The open waits for it for one exchange, and offers again.
    #[test]
    fn an_open_offers_again_when_the_offer_that_won_does_not_come() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let deadlines = SignalDeadlines {
                    exchange: Duration::from_secs(2),
                    round: Duration::from_secs(20),
                };
                let [(lower, lower_hub), (higher, higher_hub)] = endpoints_by_id().await;
                let lower_rounds = SignalAdmission::new(4);
                let (router, mut decisions) =
                    serve_told(&lower, &lower_hub, &lower_rounds, deadlines);
                let winner = lower_rounds
                    .try_admit_offer(higher.id(), &lower_hub)
                    .expect("the lower id has a round of its own");

                let book = lookup::address_book(&higher);
                let higher_rounds = SignalAdmission::new(4);
                let open = Box::pin(open_session::open_session_with(
                    &higher,
                    &book,
                    lower.addr(),
                    &higher_hub,
                    &higher_rounds,
                    deadlines,
                    IceProfile { host_only: true },
                ));
                let winner_ends = async {
                    let decision = decisions.recv().await;
                    decision.expect("the offer arrives");
                    drop(winner);
                };
                let both = async { tokio::join!(open, winner_ends).0 };
                let opened = time::timeout(Duration::from_secs(10), both).await;

                router.shutdown().await.expect("shutdown");
                higher.close().await;
                let opened = opened.expect("the open waits for an offer that does not come");
                opened.expect("the second offer attaches");
            },
        );
    }

    /// **A peer that restarts in a round is answered on its first offer.** The old endpoint of the peer says no goodbye,
    /// so only the new offer tells that the old round is over.
    #[test]
    fn a_peer_that_restarts_in_a_round_is_answered_on_its_first_offer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router =
                    serve_within(&server, &server_hub, &admission, SignalDeadlines::DEFAULT);
                let key = SecretKey::generate();

                let (before, before_hub) = endpoint_with(key.clone()).await;
                let silent = Box::pin(offer_without_an_attach(&before, &before_hub, &server)).await;
                let (after, after_hub) = endpoint_with(key).await;
                let first = dial_signal::dial_signal_with(
                    &after,
                    &lookup::address_book(&after),
                    server.addr(),
                    &after_hub,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                )
                .await;

                drop(silent);
                router.shutdown().await.expect("shutdown");
                before.close().await;
                after.close().await;
                server.close().await;
                first.expect("the first offer after the restart is answered");
            },
        );
    }

    #[test]
    fn router_shutdown_cancels_rounds_in_flight() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);

                let (client, _client_hub) = endpoint().await;
                let connection = client
                    .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                    .await
                    .expect("dial the signal ALPN");
                assert!(
                    until(|| admission.in_flight() == 1).await,
                    "the offer should have been admitted"
                );

                // Well inside the round deadline, so a pass here is the abort working
                // and not the timeout firing.
                time::timeout(Duration::from_millis(500), router.shutdown())
                    .await
                    .expect("shutdown must not wait out the round deadline")
                    .expect("shutdown");
                assert!(
                    until(|| admission.in_flight() == 0).await,
                    "an aborted round must give its slot back"
                );

                connection.close(0u32.into(), b"done");
                client.close().await;
            },
        );
    }

    /// The dialer's half: a peer that accepts the connection and reads the
    /// offer but never answers must not hold the round open forever.
    ///
    /// This is the shape that pinned a pair to the relay permanently. Nothing
    /// in `dial_signal` was bounded — `JSEP_DEADLINE` wrapped only `complete()`,
    /// which runs after the answer arrives — so the in-flight marker was never
    /// cleared and every later retry skipped that peer.
    #[test]
    fn a_dial_gives_up_when_the_answer_never_comes() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                /// Reads the offer and then says nothing, keeping the connection alive.
                #[derive(Debug, Clone)]
                struct BlackHole;

                impl ProtocolHandler for BlackHole {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        let (_send, mut recv) = connection.accept_bi().await?;
                        let _ = recv.read_to_end(MAX_ENVELOPE_BYTES).await;
                        // Hold the connection open, answering nothing.
                        connection.closed().await;
                        Ok(())
                    }
                }

                let (server, _server_hub) = endpoint().await;
                let router: Router = Router::builder(server.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, BlackHole)
                    .spawn();

                let (client, client_hub) = endpoint().await;
                let started = std_Instant::now();
                let outcome = dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    server.addr(),
                    &client_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await;

                assert!(outcome.is_err(), "a silent peer must not succeed");
                assert!(
                    started.elapsed() < Duration::from_secs(5),
                    "the dial must give up on its own deadline, not hang: took {:?}",
                    started.elapsed()
                );
                assert_eq!(
                    client_hub.session_count(),
                    0,
                    "the client hub holds no session after close"
                );

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The first caller goes away while its offer runs: the next one offers in its place, and each caller that is left
    /// gets the session.
    #[test]
    fn a_caller_that_goes_away_leaves_the_round_to_the_others() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let router = serve(&server, &server_hub, &SignalAdmission::new(4));
                let (client, client_hub) = endpoint().await;
                let book = lookup::address_book(&client);
                let rounds = SignalAdmission::new(4);
                let open = || {
                    open_session(
                        &client,
                        &book,
                        server.addr(),
                        &client_hub,
                        &rounds,
                        IceProfile { host_only: true },
                    )
                };

                let mut first = Box::pin(open());
                let first_ended = time::timeout(Duration::from_millis(1), &mut first).await;
                assert!(first_ended.is_err(), "the first round needs more time");
                assert!(rounds.negotiating(server.id()), "the first caller offers");
                let others = async { tokio::join!(open(), open()) };
                let goes_away = async {
                    time::sleep(Duration::from_millis(1)).await;
                    drop(first);
                };
                let ((second, third), ()) = tokio::join!(others, goes_away);

                second.expect("the second caller has the session");
                third.expect("the third caller has the session");
                assert_eq!(client_hub.session_count(), 1, "the pair has one session");
                assert_eq!(rounds.rounds_begun(), 2, "one round for each offer");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// Takes the connection of a round and fails it: with a close of `code` after half a second, or by saying nothing.
    #[derive(Debug, Clone)]
    struct Fails {
        code: Option<u32>,
    }

    impl ProtocolHandler for Fails {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            if let Some(code) = self.code {
                time::sleep(Duration::from_millis(500)).await;
                connection.close(code.into(), b"no session");
            }
            connection.closed().await;
            Ok(())
        }
    }

    /// **A round that fails, fails for each caller that waits for it.** The peer refuses, is at its cap, or says nothing
    /// to the deadline of the round: nobody offers again, and each caller gets the error of that one round. It is the
    /// end of these calls only, so a later one offers.
    #[test]
    fn a_round_that_fails_ends_each_call_that_waits_for_it() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                for code in [Some(SIGNAL_FAILED), Some(CAP_REFUSED), None] {
                    let (server, _server_hub) = endpoint().await;
                    let router: Router = Router::builder(server.clone())
                        .accept(MESH_WEBRTC_SIGNAL_ALPN, Fails { code })
                        .spawn();
                    let (client, client_hub) = endpoint().await;
                    let book = lookup::address_book(&client);
                    let rounds = SignalAdmission::new(4);
                    let deadlines = SignalDeadlines {
                        exchange: Duration::from_secs(2),
                        round: Duration::from_secs(1),
                    };
                    let open = || {
                        open_session::open_session_with(
                            &client,
                            &book,
                            server.addr(),
                            &client_hub,
                            &rounds,
                            deadlines,
                            IceProfile { host_only: true },
                        )
                    };
                    let joins_late = async {
                        time::sleep(Duration::from_millis(200)).await;
                        open().await
                    };

                    let (first, second, late) = tokio::join!(open(), open(), joins_late);
                    let of_the_others = rounds.rounds_begun();
                    let after = open().await;

                    for outcome in [first, second, late, after] {
                        let error = outcome.expect_err("this peer gives no session");
                        assert_eq!(
                            matches!(error, EndpointError::CapRefused { .. }),
                            code == Some(CAP_REFUSED),
                            "each caller gets the error of the round that ends with {code:?}: {error:#}"
                        );
                    }
                    assert_eq!(
                        (of_the_others, rounds.rounds_begun()),
                        (1, 2),
                        "the rounds of 3 calls at one time, and with a later call, for {code:?}"
                    );
                    router.shutdown().await.expect("shutdown");
                    client.close().await;
                }
            },
        );
    }

    /// **Only the deadline of its round ends the call that offers first.** A second timer around it ends first when the
    /// start of the round is slow, here because another thread holds the table. The round then does not fail, it goes
    /// away, and the caller that waits offers again.
    #[test]
    fn a_round_with_a_slow_start_still_fails_at_its_own_deadline() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, _server_hub) = endpoint().await;
                let router: Router = Router::builder(server.clone())
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, Fails { code: None })
                    .spawn();
                let (client, client_hub) = endpoint().await;
                let book = lookup::address_book(&client);
                let rounds = SignalAdmission::new(4);
                let deadlines = SignalDeadlines {
                    exchange: Duration::from_secs(2),
                    round: Duration::from_secs(1),
                };
                let open = || {
                    open_session::open_session_with(
                        &client,
                        &book,
                        server.addr(),
                        &client_hub,
                        &rounds,
                        deadlines,
                        IceProfile { host_only: true },
                    )
                };

                let table = rounds.clone();
                let (holds, held) = std_mpsc::channel();
                let holder = thread::spawn(move || {
                    let table = table.lock();
                    holds.send(()).expect("the test waits for it");
                    thread::sleep(Duration::from_millis(300));
                    drop(table);
                });
                held.recv().expect("the other thread holds the table");
                let (first, second) = tokio::join!(open(), open());

                for outcome in [first, second] {
                    assert!(outcome.is_err(), "a silent peer gives no session");
                }
                assert_eq!(rounds.rounds_begun(), 1, "the caller that waits offers");
                holder.join().expect("the other thread ends");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A session can be gone before a caller that waited for its round looks: the peer closed it at once. The caller then
    /// offers, and it does not say that it has a session.
    #[test]
    fn a_caller_that_waited_for_a_session_that_is_gone_offers() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let router = serve(&server, &server_hub, &SignalAdmission::new(4));
                let (client, client_hub) = endpoint().await;
                let book = lookup::address_book(&client);
                let ice = IceProfile { host_only: true };
                let rounds = SignalAdmission::new(4);
                let guard = rounds
                    .try_admit_offer(server.id(), &client_hub)
                    .expect("a free slot");
                let first = async {
                    let deadlines = SignalDeadlines::DEFAULT;
                    let address = server.addr();
                    let dialed = dial_signal::dial_signal(
                        &client,
                        &book,
                        address,
                        &client_hub,
                        deadlines,
                        ice,
                        &guard,
                    );
                    Box::pin(dialed).await.expect("the first session");
                    assert!(client_hub.detach(&server.id()), "the session goes away");
                    drop(guard);
                };
                let waits = open_session(&client, &book, server.addr(), &client_hub, &rounds, ice);
                let (opened, ()) = tokio::join!(waits, first);

                opened.expect("the caller that waited opens a session");
                assert!(
                    client_hub.has_session(&server.id()),
                    "the call ends with a session that is there"
                );
                assert_eq!(rounds.rounds_begun(), 2, "the caller made its own offer");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// **A call has the time of one round, its wait included, and its end fails no other call.** The first caller goes away
    /// late, so the second one offers with the rest of its time. The third one waits for that round, which nobody ended,
    /// and it offers in its place.
    #[test]
    fn a_call_has_the_time_of_one_round_and_its_end_fails_no_other_call() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, _server_hub) = endpoint().await;
                let router: Router = Router::builder(server.clone())
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, Fails { code: None })
                    .spawn();
                let (client, client_hub) = endpoint().await;
                let book = lookup::address_book(&client);
                let rounds = SignalAdmission::new(4);
                let deadlines = SignalDeadlines {
                    exchange: Duration::from_secs(2),
                    round: Duration::from_secs(1),
                };
                let open = || {
                    open_session::open_session_with(
                        &client,
                        &book,
                        server.addr(),
                        &client_hub,
                        &rounds,
                        deadlines,
                        IceProfile { host_only: true },
                    )
                };

                let mut first = Box::pin(open());
                let first_ended = time::timeout(Duration::from_millis(1), &mut first).await;
                assert!(first_ended.is_err(), "the first round needs more time");
                let second = async {
                    let started = std_Instant::now();
                    (open().await, started.elapsed())
                };
                let others = async {
                    time::sleep(Duration::from_millis(700)).await;
                    drop(first);
                    assert!(
                        until(|| rounds.rounds_begun() == 2).await,
                        "the second caller offers in the place of the first one"
                    );
                    open().await
                };
                let ((second, took), third) = tokio::join!(second, others);

                for outcome in [second, third] {
                    let error = outcome.expect_err("a silent peer gives no session");
                    assert!(
                        format!("{error:#}").contains(&server.id().to_string()),
                        "the error names the peer: {error:#}"
                    );
                }
                assert!(
                    took < Duration::from_millis(1500),
                    "the wait of 700 ms and a round of 1 s add up: {took:?}"
                );
                assert_eq!(rounds.rounds_begun(), 3, "each caller offered 1 time");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// **An offer ends when the peer says that it gave its answer up, and at no other close.** The answering side closes
    /// the connection of a round that is done too, and a lost connection says nothing about the session. In these 2 cases
    /// the offerer waits for its half of the session to its deadline.
    #[test]
    fn an_offer_ends_when_the_peer_gives_its_answer_up_and_at_no_other_close() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (given_up, done, lost) = tokio::join!(
                    offer_to_a_side_that_only_answers(Some(SIGNAL_ABORTED)),
                    offer_to_a_side_that_only_answers(Some(0)),
                    offer_to_a_side_that_only_answers(None),
                );
                assert!(
                    matches!(lost.1, ConnectionError::TimedOut),
                    "the third connection ends with no close of the peer: {:?}",
                    lost.1
                );
                assert_eq!(
                    [given_up.0, done.0, lost.0],
                    [true, false, false],
                    "whether the offer ended at an answer given up, at a round that is done, and at a lost connection"
                );
            },
        );
    }

    /// Offer a session to a node that sends its answer, brings no session up, and ends the signal connection with `code`,
    /// or lets it time out. Returns whether the offer ended within 4 s, and what ended the connection.
    async fn offer_to_a_side_that_only_answers(code: Option<u32>) -> (bool, ConnectionError) {
        #[derive(Debug, Clone)]
        struct OnlyAnswers {
            id: EndpointId,
            code: Option<u32>,
            ended: mpsc::UnboundedSender<ConnectionError>,
        }

        impl ProtocolHandler for OnlyAnswers {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                let (mut send, mut recv) = connection.accept_bi().await?;
                let raw = recv
                    .read_to_end(MAX_ENVELOPE_BYTES)
                    .await
                    .map_err(AcceptError::from_err)?;
                let offer: SignalEnvelope =
                    serde_json::from_slice(&raw).map_err(AcceptError::from_err)?;
                let answer = super::build_answer(self.id, &offer, IceProfile { host_only: true })
                    .await
                    .expect("an answer to a real offer");
                let bytes = serde_json::to_vec(answer.envelope()).expect("an envelope");
                send.write_all(&bytes)
                    .await
                    .map_err(AcceptError::from_err)?;
                send.finish()?;
                let _ = send.stopped().await;
                if let Some(code) = self.code {
                    connection.close(code.into(), b"test");
                }
                let _ = self.ended.send(connection.closed().await);
                Ok(())
            }
        }

        // Shorter than the keep-alive, so that the connection times out while both nodes live.
        let idle: IdleTimeout = Duration::from_secs(1).try_into().expect("an idle time");
        let limits = QuicTransportConfig::builder()
            .max_idle_timeout(Some(idle))
            .build();
        let builder = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .transport_config(limits);
        let on_loopback = builder
            .clear_ip_transports()
            .bind_addr((Ipv4Addr::LOCALHOST, 0));
        let listening = on_loopback.expect("a loopback address");
        let server: Endpoint = listening.bind().await.expect("bind the answering side");
        assert_loopback_only(&server);
        let (ended, mut why) = mpsc::unbounded_channel();
        let answers = OnlyAnswers {
            id: server.id(),
            code,
            ended,
        };
        let router: Router = Router::builder(server.clone())
            .accept(MESH_WEBRTC_SIGNAL_ALPN, answers)
            .spawn();
        let (client, client_hub) = endpoint().await;
        let book = lookup::address_book(&client);

        let dial = Box::pin(dial_signal::dial_signal_with(
            &client,
            &book,
            server.addr(),
            &client_hub,
            SignalDeadlines::DEFAULT,
            IceProfile { host_only: true },
        ));
        let over = time::timeout(Duration::from_secs(4), dial).await.is_ok();

        let cause = why.try_recv().expect("the signal connection ended");
        router.shutdown().await.expect("shutdown");
        client.close().await;
        (over, cause)
    }

    /// The answering side gives its round up: the peer reads the code that says so, and not the end of a round that is
    /// done.
    #[test]
    fn an_answering_side_that_gives_up_says_so() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(4);
                let router =
                    serve_within(&server, &server_hub, &admission, SignalDeadlines::DEFAULT);
                let (client, _client_hub) = endpoint().await;
                let connection = client
                    .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                    .await
                    .expect("connect");
                assert!(
                    until(|| admission.negotiating(client.id())).await,
                    "the server waits for the offer of the client"
                );

                admission.cancel_round(client.id());

                let closed = time::timeout(Duration::from_secs(5), connection.closed())
                    .await
                    .expect("the end of the round closes the connection");
                assert!(
                    matches!(
                        closed,
                        ConnectionError::ApplicationClosed(ref close)
                            if close.error_code.into_inner() == u64::from(SIGNAL_ABORTED)
                    ),
                    "the close says that the round is given up: {closed:?}"
                );
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A dial by the bare id carries no ip address, so the connection waits for the first retransmit
    /// onto the ip path iroh learns meanwhile. The offer to the rendezvous dials with the addresses of
    /// the book: the ip addresses and the relay of the entry, and only those of the beacon that holds
    /// the id now (a claim replaces the entry, a shed removes it).
    #[test]
    fn the_offer_to_the_rendezvous_dials_with_the_addresses_of_the_book() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = AddressBook::default();
        let id = SecretKey::generate().public();
        let at = |port: u16| SocketAddr::from((std_Ipv4Addr::LOCALHOST, port));
        assert_eq!(
            rendezvous::rendezvous_dial_target(&book, id)
                .ip_addrs()
                .count(),
            0,
            "no entry in the book: the bare id"
        );

        // A claim of the first beacon, its shed, a claim of the second beacon: the dial carries
        // the second beacon's address only.
        lookup::replace_peer_addr(&book, EndpointAddr::new(id).with_ip_addr(at(4000)));
        book.forget(id);
        lookup::replace_peer_addr(&book, EndpointAddr::new(id).with_ip_addr(at(5000)));

        let target = rendezvous::rendezvous_dial_target(&book, id);
        assert_eq!(
            target.id, id,
            "the offer to the rendezvous dials with the id from the book"
        );
        let ips: Vec<_> = target.ip_addrs().copied().collect();
        assert_eq!(
            ips,
            vec![at(5000)],
            "the dial carries the ip address of the beacon that holds the id now, and only that one"
        );

        // An entry with a relay (a relay-homed rendezvous, as `register_rendezvous` writes it).
        let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
        lookup::replace_peer_addr(&book, EndpointAddr::new(id).with_relay_url(relay.clone()));
        let relays: Vec<_> = rendezvous::rendezvous_dial_target(&book, id)
            .relay_urls()
            .cloned()
            .collect();
        assert_eq!(
            relays,
            vec![relay],
            "the dial carries the relay of the entry"
        );
    }

    /// An id that nobody serves never answers the connect, and the connect had no bound of its own:
    /// the round held the slot of the peer for the whole round deadline, and every later offer was
    /// refused `InFlight`. The connect now ends at the exchange deadline.
    #[test]
    fn a_dial_to_an_id_that_nobody_serves_ends_at_the_exchange_deadline() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                // Bound, and never read: packets to it vanish, and nothing answers.
                let silent = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a socket");
                let nobody: EndpointAddr = EndpointAddr::new(SecretKey::generate().public())
                    .with_ip_addr(silent.local_addr().expect("its address"));
                let (client, client_hub) = endpoint().await;
                let deadlines = SignalDeadlines {
                    exchange: Duration::from_millis(400),
                    round: Duration::from_secs(8),
                };
                let started = n0future_Instant::now();
                let outcome = dial_signal::dial_signal_with(
                    &client,
                    &lookup::address_book(&client),
                    nobody,
                    &client_hub,
                    deadlines,
                    IceProfile { host_only: true },
                )
                .await;

                assert!(outcome.is_err(), "nobody answers");
                assert!(
                    started.elapsed() < Duration::from_secs(3),
                    "the connect must end at the exchange deadline, not the round deadline: took {:?}",
                    started.elapsed()
                );
                client.close().await;
            },
        );
    }

    /// A node with no UDP that has no home relay yet has an empty address, which says nothing
    /// about a peer and must not say it about the node: its own transport set does. So it offers a
    /// session at once, and does not first probe over UDP for 15 s.
    #[test]
    fn a_node_with_no_udp_and_no_address_yet_offers_a_session_and_does_not_probe() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::protocol::MeshId;
            use crate::protocol::identity::Identity;

            let endpoint: Endpoint = Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::Custom(RelayMap::empty()))
                .clear_ip_transports()
                .bind()
                .await
                .expect("an endpoint with no address");
            assert!(endpoint.addr().is_empty(), "the premise: no address yet");
            let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
            let topic = gossip
                .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                .await
                .expect("subscribe to a peerless topic");
            let (gossip_sender, _receiver) = topic.split();
            let sender = transport::MeshSender::new(gossip_sender);
            let mesh = MeshId::from("test");
            let identity = Identity::generate();
            let author = testing::nick("alice");
            let sink = event::SilentSink;
            let context = handler_ctx::HandlerCtx {
                sender: &sender,
                endpoint: &endpoint,
                mesh: &mesh,
                author: &author,
                identity: &identity,
                our_pubkey: identity.author_key(),
                max_connections: 16,
                rendezvous_id: testing::endpoint_id(9),
                external_msg_tx: None,
                sink: &sink,
            };
            let handle = lookup::build_webrtc_handle(endpoint.id());
            let mut state = testing::fresh_state();
            state.webrtc = Some(handle);
            state.local_udp_transport = UdpTransport::Absent;
            state.relay_transport = PayloadPath::DirectOnly;
            state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
            let peer = testing::endpoint_id(7);
            let bare = EndpointAddr::new(peer);

            assert!(
                probe::is_lane_offer(&state, &bare),
                "the retry pass offers the pair"
            );
            let joins =
                probe::ensure_direct(&mut state, &context, peer, &bare) == probe::Ensured::Graft;

            assert!(!joins, "nothing is proven yet");
            assert!(
                state.lane_session_wanted(peer, clock::Instant::now()),
                "it waits for a session, and probes nothing"
            );
            assert_eq!(
                state.webrtc_admission.in_flight(),
                0,
                "a record with no address starts no round"
            );
            let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
            let _joins = probe::ensure_direct(
                &mut state,
                &context,
                peer,
                &bare.clone().with_relay_url(relay),
            );
            assert_eq!(
                state.webrtc_admission.in_flight(),
                1,
                "the address starts the round at once"
            );
            endpoint.close().await;
        });
    }

    /// Off the heal tick, only a node that already offers offers again: a
    /// lane-needing node on every call, as before, and an IP-capable node only
    /// once the heal tick armed its fallback.
    #[test]
    fn only_a_node_that_already_offers_offers_off_the_heal_tick() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        state.local_udp_transport = UdpTransport::Absent;
        assert!(rendezvous::offers_off_tick(&state), "a lane-needing node");
        state.local_udp_transport = UdpTransport::Present;
        assert!(
            !rendezvous::offers_off_tick(&state),
            "an IP-capable node before its fallback"
        );
        state.rendezvous_flags.insert(RendezvousFlag::OfferFallback);
        assert!(
            rendezvous::offers_off_tick(&state),
            "an IP-capable node after its fallback"
        );
    }

    /// An IP-capable node that fell back to offering the rendezvous a
    /// session — the beacon is a tab, with no UDP to punch to — grafts on the
    /// attach, never on a timer. A timer graft dials before the session
    /// exists, so its connection has only the relay path; the tab's accept
    /// gate holds it and refuses it after `PROBE_DEADLINE`, and the attach
    /// that follows does not replace it. Observed every 30 s for a whole
    /// browser-first cell.
    /// A pair waits for a send before it is offered a session when it is no gossip neighbor
    /// and holds no pooled connection. A pair that needs the lane waits too, unless a frame is
    /// held for it: that frame is the send.
    #[test]
    fn a_cold_non_neighbor_pair_waits_for_a_send_unless_a_frame_is_held_for_a_lane_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(7);
        let ip_pair = EndpointAddr::new(peer).with_ip_addr("127.0.0.1:4000".parse().expect("addr"));
        let lane_pair = EndpointAddr::new(peer)
            .with_relay_url("https://relay.invalid".parse().expect("relay url"));
        let mut state = testing::fresh_state();
        state.local_udp_transport = UdpTransport::Present;

        assert!(
            retry::held_back(&state, &ip_pair),
            "cold, no neighbor, an IP path"
        );
        assert!(
            retry::held_back(&state, &lane_pair),
            "a lane pair with no held frame waits as well"
        );
        state.want_lane_session(peer, clock::Instant::now());
        assert!(
            !retry::held_back(&state, &lane_pair),
            "a frame held for a lane peer opens its session"
        );
        state.clear_lane_wanted(peer);
        assert!(
            retry::held_back(&state, &lane_pair),
            "the want ends with the attach"
        );
        state.linked_endpoints.insert(peer);
        assert!(
            !retry::held_back(&state, &ip_pair),
            "a gossip neighbor is never held back"
        );
    }

    /// A pair behind NAT has IP addresses but no direct path. On a mesh whose relay
    /// is lookup only, a directed frame to it is parked, so nothing is ever sent and
    /// no connection opens, and the probe that proves a direct path fails. Waiting
    /// for a send would wait for ever. Once the probe has failed and the pair is
    /// `RelayOnly`, a session is the way out, so the pair is no longer held back.
    #[test]
    fn a_pair_whose_probe_failed_on_a_lookup_only_relay_is_offered_a_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(7);
        let ip_pair = EndpointAddr::new(peer).with_ip_addr("127.0.0.1:4000".parse().expect("addr"));
        let mut state = testing::fresh_state();
        state.local_udp_transport = UdpTransport::Present;
        state.relay_transport = PayloadPath::DirectOnly;

        for (known, held) in [
            (None, true),
            (Some(DirectState::Pending(ProbeId::default())), true),
            (Some(DirectState::Direct), true),
            (Some(DirectState::RelayOnly), false),
        ] {
            match known {
                Some(known) => {
                    state.direct.insert(peer, known);
                }
                None => {
                    state.direct.remove(&peer);
                }
            }
            assert_eq!(
                retry::held_back(&state, &ip_pair),
                held,
                "lookup-only relay, direct state {known:?}"
            );
        }

        // With the relay carrying payload the pair can talk without a session, so
        // a failed probe is no reason to open one before a send.
        state.relay_transport = PayloadPath::RelayAllowed;
        state.direct.insert(peer, DirectState::RelayOnly);
        assert!(
            retry::held_back(&state, &ip_pair),
            "the relay carries payload: wait for a send"
        );
    }

    /// A peer that evicted our connection is not offered a session by the retry pass for a while:
    /// the offer is a proactive dial, and it would take the place that the peer just freed. A frame
    /// that is held for the peer still passes, because a send dials at once.
    #[test]
    fn a_peer_that_evicted_us_is_not_offered_a_session_unless_a_frame_is_held() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(7);
        let pair = EndpointAddr::new(peer).with_ip_addr("127.0.0.1:4000".parse().expect("addr"));
        let mut state = testing::fresh_state();
        state.local_udp_transport = UdpTransport::Present;
        state.relay_transport = PayloadPath::DirectOnly;
        state.direct.insert(peer, DirectState::RelayOnly);
        assert!(
            !retry::held_back(&state, &pair),
            "a failed probe offers a session"
        );

        state.webrtc_admission.note_evicted(peer);
        assert!(
            retry::held_back(&state, &pair),
            "the peer evicted us lately"
        );

        state.want_lane_session(peer, clock::Instant::now());
        assert!(!retry::held_back(&state, &pair), "a held frame is a send");
    }

    /// A session nothing uses is detached once the idle window has passed, and
    /// the pair then waits for a send.
    #[test]
    fn a_session_nothing_uses_is_detached_and_its_pair_waits_for_a_send() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                Box::pin(idle_session_detaches(Some(|id| {
                    EndpointAddr::new(id).with_ip_addr("127.0.0.1:4000".parse().expect("addr"))
                })))
                .await;
            },
        );
    }

    /// The same for a lane peer: its session is not kept for ever. It goes at the backstop
    /// like any other, and the pair waits for a held frame to be offered one again.
    #[test]
    fn a_lane_session_nothing_uses_is_detached_at_the_backstop() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                Box::pin(idle_session_detaches(Some(|id| {
                    EndpointAddr::new(id)
                        .with_relay_url("https://relay.invalid".parse().expect("relay url"))
                })))
                .await;
            },
        );
    }

    /// A browser-shaped joiner holds a session that attached and no link yet. Its tries are 1 and
    /// 2 s apart, so none of them may read the session as stale.
    #[test]
    fn the_tries_of_a_joiner_keep_an_attached_session() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (server, server_hub) = endpoint_with_lookup().await;
            let router = serve(&server, &server_hub, &SignalAdmission::new(MAX_CONNECTIONS));
            let (client, client_hub) = endpoint_with_lookup().await;
            dial_signal::dial_signal_with(
                &client,
                &lookup::address_book(&client),
                server.addr(),
                &client_hub,
                quick(),
                IceProfile { host_only: true },
            )
            .await
            .expect("the signal round must attach a session");

            let mut state = testing::fresh_state();
            state.webrtc = Some(client_hub.clone());
            state.relay_transport = PayloadPath::DirectOnly;
            state.local_udp_transport = UdpTransport::Absent;
            retries(&mut state, server.id()).await;

            assert!(client_hub.has_session(&server.id()), "a try detached it");
            router.shutdown().await.expect("shutdown");
            client.close().await;
            server.close().await;
        });
    }

    /// An IP-capable joiner gives its punch a heal interval before it falls back to offering,
    /// which holds its timer grafts. No try ends that grace.
    #[test]
    fn the_tries_of_an_ip_joiner_arm_no_offer_fallback() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (client, client_hub) = endpoint_with_lookup().await;
            let mut state = testing::fresh_state();
            state.webrtc = Some(client_hub);
            state.relay_transport = PayloadPath::DirectOnly;
            state.local_udp_transport = UdpTransport::Present;
            state.rendezvous_flags.insert(RendezvousFlag::AnswersJsep);
            retries(&mut state, testing::endpoint_id(7)).await;

            assert!(
                !state
                    .rendezvous_flags
                    .contains(&RendezvousFlag::OfferFallback),
                "a try armed the offer fallback"
            );
            client.close().await;
        });
    }

    /// The offers of the 4 tries of a joiner that has no link to `rendezvous_id`.
    async fn retries(state: &mut state::EventLoopState, rendezvous_id: EndpointId) {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

        let (endpoint, _handle) = endpoint().await;
        let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
        let topic = gossip
            .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
            .await
            .expect("subscribe to a peerless topic");
        let (gossip_sender, _receiver) = topic.split();
        let sender = transport::MeshSender::new(gossip_sender);
        let mesh = MeshId::from("test");
        let identity = Identity::generate();
        let author = testing::nick("alice");
        let sink = event::SilentSink;
        let context = handler_ctx::HandlerCtx {
            sender: &sender,
            endpoint: &endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey: identity.author_key(),
            max_connections: 16,
            rendezvous_id,
            external_msg_tx: None,
            sink: &sink,
        };
        for _ in 0..4 {
            rendezvous::offer_rendezvous_on_retry(state, &context);
        }
        endpoint.close().await;
    }

    /// **A node that uses nothing holds nothing.** The rule for an idle session asks for no address: no send goes to a
    /// peer that has none.
    #[test]
    fn an_idle_session_of_a_peer_with_no_known_address_goes_too() {
        ::habilis_network_test_tracing::run(
            ::habilis_network_test_tracing::init(),
            idle_session_detaches(None),
        );
    }

    /// Gives each frame back to its sender.
    #[derive(Debug, Clone, Copy)]
    struct EchoUnicast;

    impl ProtocolHandler for EchoUnicast {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let (mut send, mut recv) = connection.accept_bi().await?;
            let frame = recv.read_to_end(64).await.map_err(AcceptError::from_err)?;
            send.write_all(&frame)
                .await
                .map_err(AcceptError::from_err)?;
            send.finish()?;
            connection.closed().await;
            Ok(())
        }
    }

    /// The node cannot dial a peer with no known address, but the peer can dial the node. After the idle session of
    /// the pair ended, the peer offers the next one for its next frame, and the frame arrives.
    #[test]
    fn a_peer_with_no_known_address_opens_the_next_session_for_its_next_frame() {
        async fn offer(peer: &Endpoint, hub: &WebRtcHandle, node: &Endpoint) {
            let book = lookup::address_book(peer);
            let profile = IceProfile { host_only: true };
            dial_signal::dial_signal_with(peer, &book, node.addr(), hub, quick(), profile)
                .await
                .expect("the signal round attaches a session");
            web_rtc_signal_acceptor::register_session_addr(&book, node.id());
        }
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (node, node_hub) = endpoint_with_lookup().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router: Router = Router::builder(node.clone())
                    .accept(
                        MESH_WEBRTC_SIGNAL_ALPN,
                        acceptor(&node, &node_hub, &admission, quick()),
                    )
                    .accept(transport::UNICAST_ALPN, EchoUnicast)
                    .spawn();
                let mut state = testing::fresh_state();
                state.webrtc = Some(node_hub.clone());
                state.webrtc_admission = admission;

                let (peer, peer_hub) = endpoint_that_selects_no_ip().await;
                offer(&peer, &peer_hub, &node).await;
                assert!(
                    until(|| {
                        node_hub.has_session(&peer.id())
                            && !state.webrtc_admission.negotiating(peer.id())
                    })
                    .await,
                    "the pair has a session, and its round ended"
                );
                let past_the_window = clock::Instant::now() + tuning::DIRECT_IDLE_BACKSTOP;
                assert_eq!(
                    retry::detach_idle_sessions_at(&mut state, past_the_window),
                    [peer.id()],
                    "the session of a peer that the roster does not name"
                );
                assert!(
                    until(|| !peer_hub.has_session(&node.id())).await,
                    "the peer hears the end"
                );

                offer(&peer, &peer_hub, &node).await;
                let connection: Connection = peer
                    .connect(EndpointAddr::new(node.id()), transport::UNICAST_ALPN)
                    .await
                    .expect("a dial by the bare id");
                let selected = session_or_other_path(&connection).await;
                let (mut send, mut recv) = connection.open_bi().await.expect("a stream");
                send.write_all(b"frame").await.expect("the frame is sent");
                send.finish().expect("the end of the frame");
                let echo = recv.read_to_end(64).await.expect("the frame comes back");
                connection.close(0u32.into(), b"done");
                router.shutdown().await.expect("shutdown");
                peer.close().await;

                assert_eq!(
                    selected,
                    PathKind::WebRtc,
                    "the frame rides the new session"
                );
                assert_eq!(echo, b"frame", "the frame arrived");
            },
        );
    }

    /// The rendezvous has no address in the roster. Its session idles out as any other, and a node that wants the
    /// rendezvous offers it the next one.
    #[test]
    fn an_idle_session_with_the_rendezvous_comes_back_while_the_node_wants_it() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let rendezvous = testing::endpoint_id(99);
                let (offers, _) = Box::pin(rounds_of_a_pass(50, &[99], TickPass::TopUp, |node| {
                    node.rendezvous_flags.insert(RendezvousFlag::OfferFallback);
                    session_lived_and_ended(node, rendezvous);
                }))
                .await;
                assert_eq!(offers, [rendezvous], "the node wants the rendezvous");
            },
        );
    }

    /// The session of `bob`, whose address the node knows if `bob_addr` gives one, goes when its window closes.
    async fn idle_session_detaches(bob_addr: Option<fn(EndpointId) -> EndpointAddr>) {
        use crate::util::clock::Instant;

        let (server, server_hub) = endpoint_with_lookup().await;
        let admission = SignalAdmission::new(MAX_CONNECTIONS);
        let router = serve(&server, &server_hub, &admission);

        let (client, client_hub) = endpoint_with_lookup().await;
        let client_admission = SignalAdmission::new(MAX_CONNECTIONS);
        // The round holds the slot as in production, and teaches the table its hub.
        let round = client_admission
            .try_admit(server.id(), &client_hub)
            .expect("room");
        dial_signal::dial_signal_with(
            &client,
            &lookup::address_book(&client),
            server.addr(),
            &client_hub,
            quick(),
            IceProfile { host_only: true },
        )
        .await
        .expect("the signal round must attach a session");
        drop(round);
        // Both roles tell the table of the attach, as `spawn_offer_round` does.
        client_admission.note_success(server.id());
        assert!(
            client_hub.has_session(&server.id()),
            "the client has a session with the server"
        );

        let mut state = testing::fresh_state();
        state.webrtc = Some(client_hub.clone());
        state.webrtc_admission = client_admission.clone();
        state.local_udp_transport = UdpTransport::Present;
        if let Some(bob_addr) = bob_addr {
            state
                .peer_endpoints
                .insert(testing::nick("bob"), bob_addr(server.id()));
        }
        let window = tuning::DIRECT_IDLE_BACKSTOP;
        let start = Instant::now();

        assert!(
            retry::detach_idle_sessions_at(&mut state, start).is_empty(),
            "no idle session is detached before its window passes"
        );
        assert!(
            retry::detach_idle_sessions_at(
                &mut state,
                start + window.saturating_sub(Duration::from_secs(1))
            )
            .is_empty(),
            "no idle session is detached one second before its window closes"
        );
        assert!(client_hub.has_session(&server.id()), "not yet");
        assert_eq!(
            retry::detach_idle_sessions_at(&mut state, start + window),
            vec![server.id()],
            "the idle session is detached when its window closes"
        );
        assert!(!client_hub.has_session(&server.id()), "the session is gone");
        if let Some(address) = state.peer_endpoints.values().next().cloned() {
            assert!(
                retry::held_back(&state, &address),
                "the pair waits for a send again"
            );
        }

        router.shutdown().await.expect("shutdown");
        client.close().await;
    }

    /// The retry pass offers a session to a cold pair with an IP path only after
    /// a send: while no pooled connection exists, the pair is left alone.
    #[test]
    fn the_retry_pass_offers_a_session_only_to_a_pair_that_sent() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use iroh::endpoint::Connection;
                use iroh::protocol::{AcceptError, ProtocolHandler};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }

                let (endpoint, handle) = endpoint().await;
                // Only the lower id offers, so the peer's key must be above ours.
                // The id of our endpoint is random: with 255 seeds, one run in 256 found no key above it.
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() > endpoint.id())
                    .expect("a key above ours");
                let builder = Endpoint::builder(presets::Minimal)
                    .secret_key(key)
                    .relay_mode(RelayMode::Disabled)
                    .clear_address_lookup();
                let server: Endpoint = builder.bind().await.expect("bind a loopback server");
                let router: Router = Router::builder(server.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(transport::UNICAST_ALPN, Hold)
                    .spawn();
                lookup::add_peer_addr(&lookup::address_book(&endpoint), server.addr());

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                state
                    .peer_endpoints
                    .insert(testing::nick("bob"), server.addr());

                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    0,
                    "a cold pair is not offered a session"
                );

                state
                    .unicast_pool
                    .warm_or_dial(server.id())
                    .await
                    .expect("a send dials the peer");
                take_units(&state, 0);
                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    1,
                    "after a send, the pair is offered a session, at a full ceiling too"
                );

                // The dial to a closed signal port would hold its slot for a long deadline.
                state.webrtc_admission.close();
                assert!(
                    until(|| state.webrtc_admission.in_flight() == 0).await,
                    "closing the table cancels the round"
                );
                router.shutdown().await.expect("shutdown");
                endpoint.close().await;
            },
        );
    }

    /// Only the lower id has a path watcher, so a pair that loses IP while the higher id sends
    /// is seen by nobody but the higher id, and by its admission table alone: the proof of a
    /// direct path is stale where the selected path reads as the relay. The higher id then
    /// offers by itself and takes the proof back, so that a frame is parked for the session
    /// instead of being refused on the relay. A pair that reads as UDP keeps its proof and gets
    /// no offer.
    #[test]
    fn the_higher_id_offers_and_demotes_a_proven_pair_that_reads_as_relay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use crate::transport::probe::PathKind;
                use iroh::endpoint::Connection;
                use iroh::protocol::{AcceptError, ProtocolHandler};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }

                let (endpoint, handle) = endpoint().await;
                // The peer's key must be below ours, so that we are the higher id and wait to be dialled.
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() < endpoint.id())
                    .expect("a key below ours");
                let builder = Endpoint::builder(presets::Minimal)
                    .secret_key(key)
                    .relay_mode(RelayMode::Disabled)
                    .clear_address_lookup();
                let server: Endpoint = builder.bind().await.expect("bind a loopback server");
                let router: Router = Router::builder(server.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(transport::UNICAST_ALPN, Hold)
                    .spawn();
                lookup::add_peer_addr(&lookup::address_book(&endpoint), server.addr());

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                state
                    .peer_endpoints
                    .insert(testing::nick("bob"), server.addr());
                let bob = server.id();
                state
                    .unicast_pool
                    .warm_or_dial(bob)
                    .await
                    .expect("a send dials the peer");
                state.direct.insert(bob, DirectState::Direct);

                state.path_watches.assume_kind(bob, PathKind::Ip);
                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    0,
                    "UDP is selected: no offer"
                );
                assert_eq!(
                    state.direct.get(&bob),
                    Some(&DirectState::Direct),
                    "bob is direct in the state after the verdict"
                );

                state.path_watches.assume_kind(bob, PathKind::Relay);
                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    1,
                    "the proof is stale: the higher id offers"
                );
                assert_eq!(
                    state.direct.get(&bob),
                    Some(&DirectState::RelayOnly),
                    "and takes the proof back, so that a frame is parked"
                );

                state.webrtc_admission.close();
                assert!(
                    until(|| state.webrtc_admission.in_flight() == 0).await,
                    "closing the table cancels the round"
                );
                router.shutdown().await.expect("shutdown");
                endpoint.close().await;
            },
        );
    }

    /// The retry pass offers a session to an idle lane peer only when a frame is held for it
    /// (decision D11): without one, the pair is left alone.
    #[test]
    fn the_retry_pass_offers_a_session_to_an_idle_lane_peer_only_for_a_held_frame() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use iroh::endpoint::Connection;
                use iroh::protocol::{AcceptError, ProtocolHandler};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }

                let (endpoint, handle) = endpoint().await;
                // Only the lower id offers, so the peer's key must be above ours.
                // The id of our endpoint is random: with 255 seeds, one run in 256 found no key above it.
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() > endpoint.id())
                    .expect("a key above ours");
                let builder = Endpoint::builder(presets::Minimal)
                    .secret_key(key)
                    .relay_mode(RelayMode::Disabled)
                    .clear_address_lookup();
                let server: Endpoint = builder.bind().await.expect("bind a loopback server");
                let router: Router = Router::builder(server.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(transport::UNICAST_ALPN, Hold)
                    .spawn();
                lookup::add_peer_addr(&lookup::address_book(&endpoint), server.addr());

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                let relay_url: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
                state.peer_endpoints.insert(
                    testing::nick("bob"),
                    EndpointAddr::new(server.id()).with_relay_url(relay_url),
                );

                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    0,
                    "an idle lane peer is not offered a session"
                );

                state.want_lane_session(server.id(), clock::Instant::now());
                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    1,
                    "a frame is held for the peer: it is offered a session"
                );

                // The dial to a closed signal port would hold its slot for a long deadline.
                state.webrtc_admission.close();
                assert!(
                    until(|| state.webrtc_admission.in_flight() == 0).await,
                    "closing the table cancels the round"
                );
                router.shutdown().await.expect("shutdown");
                endpoint.close().await;
            },
        );
    }

    /// **A graft that this node asks for opens the session of a lane peer.** In a mesh where every
    /// pair needs the lane and nothing is sent, no frame is held. The graft of a member is the
    /// reason for its session: without it the pair waits for ever and no member links
    /// to another member.
    #[test]
    fn a_graft_of_a_cold_lane_peer_opens_its_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;

                let (endpoint, handle) = endpoint().await;
                // Only the lower id offers, so the peer's key must be above ours.
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() > endpoint.id())
                    .expect("a key above ours");
                let (server, _server_hub) = endpoint_with(key).await;
                let peer = server.id();

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                let address = EndpointAddr::new(peer)
                    .with_relay_url("https://relay.invalid".parse().expect("relay url"));
                state
                    .peer_endpoints
                    .insert(testing::nick("bob"), address.clone());
                assert!(
                    retry::held_back(&state, &address),
                    "cold: nothing asks for the session yet"
                );

                let grafted = probe::ensure_direct(&mut state, &context, peer, &address)
                    == probe::Ensured::Graft;
                assert!(!grafted, "the graft waits for the session");
                assert!(
                    !retry::held_back(&state, &address),
                    "the graft asks for the session of the lane peer"
                );
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    1,
                    "the session is offered at once"
                );

                // The dial to a closed signal port would hold its slot for a long deadline.
                state.webrtc_admission.close();
                server.close().await;
                endpoint.close().await;
            },
        );
    }

    /// **A pinned peer opens no session.** The pair rides multihop, and a session would take a unit
    /// or evict at the cap, so no round is offered for it though a frame is held.
    #[test]
    fn a_pinned_peer_is_offered_no_session_though_a_frame_is_held() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use crate::transport::ceiling::DialPlan;

                let (endpoint, handle) = endpoint().await;
                // Only the lower id offers unless a frame is held, and here the peer is the lower id.
                // The id of our endpoint is random, so many seeds are tried.
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() < endpoint.id())
                    .expect("a key below ours");
                let (server, server_hub) = endpoint_with(key).await;
                let server_admission = SignalAdmission::new(8);
                let router = serve(&server, &server_hub, &server_admission);

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle.clone());
                state.local_udp_transport = UdpTransport::Absent;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                state
                    .peer_endpoints
                    .insert(testing::nick("bob"), server.addr());

                // The ceiling is full and the peer is pinned to a multihop route.
                state.webrtc_admission = SignalAdmission::new(1);
                state.webrtc_admission.note_success(testing::endpoint_id(7));
                assert_eq!(
                    state
                        .webrtc_admission
                        .plan_dial(server.id(), true, DialReason::Demand,),
                    DialPlan::Multihop,
                    "the peer is pinned"
                );
                state.want_lane_session(server.id(), clock::Instant::now());
                retry::retry_sessions(&mut state, &context);
                assert!(
                    !until(|| handle.has_session(&server.id())).await,
                    "a pinned peer opens no session, though a frame is held for it"
                );
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    0,
                    "no round is offered for a pinned peer"
                );

                router.shutdown().await.expect("shutdown");
                server.close().await;
                endpoint.close().await;
            },
        );
    }

    #[derive(Debug, Clone, Copy)]
    struct HoldUnicast;

    impl ProtocolHandler for HoldUnicast {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            connection.closed().await;
            Ok(())
        }
    }

    #[derive(Debug)]
    struct GatedSignal {
        reached: std_Mutex<Option<oneshot::Sender<()>>>,
        release: std_Mutex<Option<oneshot::Receiver<()>>>,
        inner: WebRtcSignalAcceptor,
    }

    impl ProtocolHandler for GatedSignal {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            if let Some(sender) = self.reached.lock().expect("reached").take() {
                let _ = sender.send(());
            }
            let receiver: Option<oneshot::Receiver<()>> =
                self.release.lock().expect("release").take();
            if let Some(receiver) = receiver {
                let _ = receiver.await;
            }
            self.inner.accept(connection).await
        }
    }

    /// **An unprompted session offer whose unit was taken while JSEP ran evicts nobody.**
    /// One unit is free when `probe::ensure_direct` starts an unprompted offer for a lane peer.
    /// A neighbor fills the ceiling before JSEP completes. When the session registers, the existing
    /// non-neighbor connection must stay open and the unprompted session must be an extra.
    #[test]
    fn an_unprompted_session_offer_whose_unit_was_taken_evicts_nobody() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use std::collections::HashSet;
                use std::sync::Mutex;

                let (server, server_hub) = endpoint().await;
                let (client, handle) = endpoint().await;
                let server_admission = SignalAdmission::new(8);
                let (reached_sender, reached) = oneshot::channel();
                let (release_sender, release) = oneshot::channel();
                let gated = GatedSignal {
                    reached: Mutex::new(Some(reached_sender)),
                    release: Mutex::new(Some(release)),
                    inner: acceptor(&server, &server_hub, &server_admission, quick()),
                };
                let router: Router = Router::builder(server.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, gated)
                    .spawn();

                let victim_server: Endpoint = Endpoint::builder(presets::Minimal)
                    .relay_mode(RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("victim server");
                let victim_router = Router::builder(victim_server.clone())
                    .accept(transport::UNICAST_ALPN, HoldUnicast)
                    .spawn();

                let gossip = irohgossip_Gossip::builder().spawn(client.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &client,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 2,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                let book = lookup::address_book(&client);
                state.address_book = book.clone();
                state.webrtc = Some(handle.clone());
                state.local_udp_transport = UdpTransport::Absent;
                state.unicast_pool = transport::UnicastPool::new(client.clone(), false);
                state.webrtc_admission = SignalAdmission::new(2);
                lookup::add_peer_addr(&book, victim_server.addr());
                lookup::add_peer_addr(&book, server.addr());

                let victim_connection: Connection = client
                    .connect(victim_server.addr(), transport::UNICAST_ALPN)
                    .await
                    .expect("victim connection");
                state.webrtc_admission.note_connection(&victim_connection);
                let units_start = state.webrtc_admission.direct_units();

                let ensured: probe::Ensured =
                    probe::ensure_direct(&mut state, &context, server.id(), &server.addr());
                let grafted = ensured == probe::Ensured::Graft;
                reached.await.expect("server accepted the signal offer");

                state
                    .webrtc_admission
                    .set_neighbors(&HashSet::from([testing::endpoint_id(1)]));
                let units_full = state.webrtc_admission.direct_units();

                let _ = release_sender.send(());
                let attached: bool = until(|| {
                    handle.has_session(&server.id()) && state.webrtc_admission.in_flight() == 0
                })
                .await;

                let victim_closed = victim_connection.close_reason();
                let server_is_extra = state.webrtc_admission.is_extra(server.id());
                let units_after = state.webrtc_admission.direct_units();

                state.webrtc_admission.close();
                router.shutdown().await.expect("shutdown");
                victim_router.shutdown().await.expect("shutdown victim");
                server.close().await;
                victim_server.close().await;
                client.close().await;

                assert_eq!(units_start, 1, "victim holds unit 1");
                assert!(!grafted, "graft waits for the unprompted session offer");
                assert_eq!(units_full, 2, "a neighbor fills unit 2 while JSEP runs");
                assert!(attached, "the offered session attaches");
                assert!(
                    victim_closed.is_none(),
                    "unprompted session offer evicted victim: {victim_closed:?}"
                );
                assert!(
                    server_is_extra,
                    "unprompted session at a full ceiling must be an extra"
                );
                assert_eq!(units_after, 2, "units stay at the ceiling");
            },
        );
    }

    /// What a node does at its pool when a multihop route carries a pair (see [`scene`]).
    #[derive(Clone, Copy)]
    enum Script {
        /// One sweep of the node.
        Sweep,
        /// A sweep, then the other peer's session ends, then another sweep.
        SweepFreeSweep,
        /// The lane opens for a send that asks for it.
        DemandSend,
    }

    /// What a [`scene`] left in the pool of the node.
    struct Outcome {
        /// The rounds in flight after the first step.
        first_rounds: usize,
        /// The rounds in flight after the last step.
        rounds: usize,
        /// Whether a frame is held for the first peer, which asks for its session.
        lane_wanted: bool,
        /// Whether the other peer still holds its unit after the rounds ended.
        other_kept: bool,
    }

    /// A node whose pool holds the session of another peer, with `cap` units, and `candidates` peers
    /// that a multihop route carries and has proved. The `script` runs, and the outcome is read.
    /// A multihop route has no lane of its own, so the lane opens for the pair on purpose.
    async fn scene(cap: usize, candidates: usize, script: Script) -> Outcome {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

        let mut servers = Vec::new();
        for _ in 0..candidates {
            let (server, server_hub) = endpoint().await;
            let server_admission = SignalAdmission::new(8);
            let router = serve(&server, &server_hub, &server_admission);
            servers.push((server, router));
        }
        let (endpoint, handle) = endpoint().await;

        let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
        let topic = gossip
            .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
            .await
            .expect("subscribe to a peerless topic");
        let (gossip_sender, _receiver) = topic.split();
        let sender = transport::MeshSender::new(gossip_sender);
        let mesh = MeshId::from("test");
        let identity = Identity::generate();
        let our_pubkey = identity.author_key();
        let author = testing::nick("alice");
        let sink = event::SilentSink;
        let context = handler_ctx::HandlerCtx {
            sender: &sender,
            endpoint: &endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey,
            max_connections: 16,
            rendezvous_id: testing::endpoint_id(9),
            external_msg_tx: None,
            sink: &sink,
        };
        let mut state = testing::fresh_state();
        state.webrtc = Some(handle.clone());
        state.local_udp_transport = UdpTransport::Absent;
        state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
        state.webrtc_admission = SignalAdmission::new(cap);
        let other = testing::endpoint_id(5);
        state.webrtc_admission.note_success(other);
        let mut peers = Vec::new();
        for (server, _) in &servers {
            let name = format!("peer{}", server.id().fmt_short());
            state
                .peer_endpoints
                .insert(testing::nick(&name), server.addr());
            // A multihop route carries the pair. The sweep proves it, and the demand send finds it
            // proved.
            state
                .path_watches
                .assume_kind(server.id(), PathKind::Multihop);
            if matches!(script, Script::DemandSend) {
                state.direct.insert(server.id(), DirectState::Direct);
            }
            peers.push(server.id());
        }
        let first = peers.first().copied().expect("a candidate");

        let step = |node: &mut state::EventLoopState| match script {
            Script::Sweep | Script::SweepFreeSweep => {
                probe::prove_routed_pairs(node, &context);
            }
            Script::DemandSend => probe::open_lane_after_proof(node, &context, first),
        };
        step(&mut state);
        let first_rounds = state.webrtc_admission.in_flight();
        let lane_wanted = state.lane_session_wanted(first, clock::Instant::now());
        if matches!(script, Script::SweepFreeSweep) {
            // The sampler of the table frees the unit of a session that is gone: the hub of the
            // table knows no session of the other peer. The first offer to a peer gives the table
            // its hub.
            drop(
                state
                    .webrtc_admission
                    .try_admit(other, &handle)
                    .expect("a round for the other peer"),
            );
            state.webrtc_admission.lock().sample();
            step(&mut state);
        }
        let rounds = state.webrtc_admission.in_flight();
        // A round that was admitted ends with the session of its peer, which takes a unit.
        assert!(
            until(|| state.webrtc_admission.in_flight() == 0).await,
            "the rounds end"
        );
        let holders: String = state.webrtc_admission.holders();
        let other_name: String = other.fmt_short().to_string();
        let other_kept: bool = holders.contains(&other_name);

        for (server, router) in servers {
            router.shutdown().await.expect("shutdown");
            server.close().await;
        }
        endpoint.close().await;
        Outcome {
            first_rounds,
            rounds,
            lane_wanted,
            other_kept,
        }
    }

    /// **A sweep opens no lane session that would evict.** A multihop route carries the pair, and
    /// an eviction leaves the pair on that route, so a sweep that opens the lane at a full pool
    /// evicts a third session for each pair, and the rotation goes on (measured: 22 offers inside
    /// the hold of an eviction in 12 runs, 18 of the 19 outside the teardown paid with an eviction).
    #[test]
    fn a_sweep_opens_no_lane_session_for_a_pair_on_a_multihop_route_at_a_full_pool() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let after = Box::pin(scene(1, 1, Script::Sweep)).await;
                assert_eq!(
                    after.rounds, 0,
                    "a full pool opens no lane session for a pair that a route carries"
                );
                assert!(
                    !after.lane_wanted,
                    "no frame is held for a session that the pool has no unit for"
                );
                assert!(
                    after.other_kept,
                    "nobody is evicted for the lane of a pair that a route carries"
                );
            },
        );
    }

    /// The control of the test above: the pool has a free unit, and the sweep opens the lane.
    #[test]
    fn a_sweep_opens_a_lane_session_for_a_pair_on_a_multihop_route_when_the_pool_has_a_free_unit() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let after = Box::pin(scene(2, 1, Script::Sweep)).await;
                assert_eq!(
                    after.rounds, 1,
                    "the lane opens for a pair that a route proves"
                );
                assert!(
                    after.other_kept,
                    "a free unit takes the session of the pair, and the other peer keeps its own"
                );
            },
        );
    }

    /// A pair that waited for a unit is asked again: the sweep does not spend the proof.
    #[test]
    fn a_sweep_opens_the_lane_of_a_pair_that_waited_when_a_unit_is_free() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let after = Box::pin(scene(1, 1, Script::SweepFreeSweep)).await;
                assert_eq!(
                    after.first_rounds, 0,
                    "the pair waits while the pool is full"
                );
                assert_eq!(
                    after.rounds, 1,
                    "the next sweep opens the lane when the other session has ended"
                );
            },
        );
    }

    /// A pass that offers to many pairs stops at the free units: a round holds no unit until its
    /// session registers, so the free units are counted with the rounds in flight.
    #[test]
    fn a_sweep_opens_no_more_lane_sessions_than_the_pool_has_free_units() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let after = Box::pin(scene(2, 2, Script::Sweep)).await;
                assert_eq!(
                    after.rounds, 1,
                    "one free unit, so one lane session for two pairs"
                );
                assert!(
                    after.other_kept,
                    "nobody is evicted for the second pair of a sweep"
                );
            },
        );
    }

    /// A send asks for the lane, and the pool is a cache that follows the traffic: the demand path
    /// opens it at a full pool, as before.
    #[test]
    fn a_send_opens_the_lane_of_a_pair_on_a_multihop_route_at_a_full_pool() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let after = Box::pin(scene(1, 1, Script::DemandSend)).await;
                assert_eq!(
                    after.rounds, 1,
                    "a send that asks for the lane is not held back by a full pool"
                );
            },
        );
    }

    /// **A frame held on the higher-id node opens the session.** The lower id has no reason to
    /// offer, so the higher id offers when a frame is held for the peer, and the session attaches
    /// on both nodes.
    #[test]
    fn a_frame_held_on_the_higher_id_node_opens_the_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;

                let (endpoint, handle) = endpoint().await;
                // Only the lower id offers unless a frame is held, and here the peer is the lower id.
                // The id of our endpoint is random, so many seeds are tried.
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() < endpoint.id())
                    .expect("a key below ours");
                let (server, server_hub) = endpoint_with(key).await;
                let server_admission = SignalAdmission::new(8);
                let router = serve(&server, &server_hub, &server_admission);

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle.clone());
                state.local_udp_transport = UdpTransport::Absent;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                state
                    .peer_endpoints
                    .insert(testing::nick("bob"), server.addr());

                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    0,
                    "an idle lane peer is not offered a session"
                );

                state.want_lane_session(server.id(), clock::Instant::now());
                retry::retry_sessions(&mut state, &context);
                assert!(
                    until(|| handle.has_session(&server.id())
                        && server_hub.has_session(&endpoint.id()))
                    .await,
                    "a frame is held for the lower id: the higher id offers, and the session attaches"
                );

                router.shutdown().await.expect("shutdown");
                server.close().await;
                endpoint.close().await;
            },
        );
    }

    /// The offers of one node to one peer that never offers, as the event loop makes them for `window`:
    /// a pass now, and one more each time the table wakes the loop. The node reads `verdict` of the peer
    /// before the first pass. `refuse` prepares the table of the peer, and what it returns is held to
    /// the end. The peer has the lower id, so it keeps an offer of its own that `refuse` opens.
    /// Returns how often the loop was woken, which is at
    /// least the count of the rounds that ended, and whether a session attached.
    async fn offers_within<Held>(
        window: Duration,
        verdict: Option<DirectState>,
        peer_admission: SignalAdmission,
        refuse: impl FnOnce(&SignalAdmission, &WebRtcHandle, EndpointId) -> Held,
    ) -> (usize, bool) {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

        let mut pair = [endpoint().await, endpoint().await];
        pair.sort_by_key(|(endpoint, _)| endpoint.id());
        let [(server, server_hub), (endpoint, handle)] = pair;
        let router = serve(&server, &server_hub, &peer_admission);
        let held = refuse(&peer_admission, &server_hub, endpoint.id());

        let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
        let topic = gossip
            .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
            .await
            .expect("subscribe to a peerless topic");
        let (gossip_sender, _receiver) = topic.split();
        let sender = transport::MeshSender::new(gossip_sender);
        let mesh = MeshId::from("test");
        let identity = Identity::generate();
        let our_pubkey = identity.author_key();
        let author = testing::nick("alice");
        let sink = event::SilentSink;
        let context = handler_ctx::HandlerCtx {
            sender: &sender,
            endpoint: &endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey,
            max_connections: 16,
            rendezvous_id: testing::endpoint_id(9),
            external_msg_tx: None,
            sink: &sink,
        };
        let mut state = testing::fresh_state();
        state.webrtc = Some(handle.clone());
        state.local_udp_transport = UdpTransport::Present;
        state.relay_transport = PayloadPath::DirectOnly;
        state.address_book = lookup::address_book(&endpoint);
        state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
        // The peer advertises no ip address, as a browser does; the book knows where it is.
        lookup::add_peer_addr(&state.address_book, server.addr());
        let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
        let advertised = EndpointAddr::new(server.id()).with_relay_url(relay);
        state
            .peer_endpoints
            .insert(testing::nick("bob"), advertised);

        state
            .direct
            .extend(verdict.map(|verdict| (server.id(), verdict)));

        let round_ended = state.webrtc_admission.slot_freed();
        let mut wakes = 0;
        probe::retry_direct(&mut state, &context, false).await;
        let _ = time::timeout(window, async {
            while !handle.has_session(&server.id()) {
                round_ended.notified().await;
                wakes += 1;
                probe::top_up_lane_offers(&mut state, &context).await;
            }
        })
        .await;
        let attached = handle.has_session(&server.id());

        drop(held);
        state.webrtc_admission.close();
        router.shutdown().await.expect("shutdown");
        server.close().await;
        endpoint.close().await;
        (wakes, attached)
    }

    /// **A peer that refused us at its cap can still offer to us.** The wait after the refusal is for our
    /// own offers. When it also refused the offer of the peer, the peer noted no wait, the end of its
    /// round woke the loop, and the loop offered again at once: hundreds of rounds each second, until
    /// our wait ended after 30 s to 5 min.
    #[test]
    fn a_peer_that_refused_us_is_answered_on_its_first_offer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (rounds, attached) = Box::pin(offers_within(
                    Duration::from_secs(1),
                    // The pair lost its direct path: the state in which the offers looped.
                    Some(DirectState::RelayOnly),
                    SignalAdmission::new(8),
                    |admission, _hub, offerer| {
                        admission.note_refused(offerer);
                    },
                ))
                .await;
                assert!(attached, "the offer is answered; rounds in 1 s: {rounds}");
                assert!(rounds <= 1, "one offer is enough; rounds in 1 s: {rounds}");
            },
        );
    }

    /// **A node answers a peer that rests after failed rounds.** The rest is for our own offers. An offer that arrives
    /// says that the peer sees a way, so it needs no end of the rest to be fast.
    #[test]
    fn a_peer_whose_rounds_failed_is_answered_on_its_first_offer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (rounds, attached) = Box::pin(offers_within(
                    Duration::from_secs(1),
                    Some(DirectState::RelayOnly),
                    SignalAdmission::new(8),
                    |admission, _hub, offerer| {
                        admission.note_round_failed(offerer);
                        assert!(admission.is_resting(&offerer), "the answerer rests");
                    },
                ))
                .await;
                assert!(attached, "the offer is answered; rounds in 1 s: {rounds}");
            },
        );
    }

    /// A peer that refuses for a reason that lasts is not offered a session in a tight loop: at its cap
    /// the wait after a refusal holds, and while an offer of the peer itself is open there, the next offer
    /// waits for `FAILED_ROUND_RETRY`.
    #[test]
    fn a_peer_that_goes_on_refusing_is_offered_few_rounds() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (at_cap, attached_at_cap) = Box::pin(offers_within(
                    Duration::from_secs(1),
                    // The pair lost its direct path: the state in which the offers looped.
                    Some(DirectState::RelayOnly),
                    SignalAdmission::new_route_table(1),
                    |admission, hub, _offerer| {
                        admission
                            .try_admit(testing::endpoint_id(5), hub)
                            .expect("the one place")
                    },
                ))
                .await;
                assert!(!attached_at_cap, "the peer is at its cap");
                let (in_flight, attached_in_flight) = Box::pin(offers_within(
                    Duration::from_secs(1),
                    // The pair lost its direct path: the state in which the offers looped.
                    Some(DirectState::RelayOnly),
                    SignalAdmission::new(8),
                    |admission, hub, offerer| {
                        admission
                            .try_admit_offer(offerer, hub)
                            .expect("an offer of the peer")
                    },
                ))
                .await;
                assert!(
                    !attached_in_flight,
                    "an offer of the peer is open at the peer"
                );
                assert!(
                    at_cap <= 2 && in_flight <= 2,
                    "rounds in 1 s: {at_cap} at the cap, {in_flight} with a round open"
                );
            },
        );
    }

    /// A peer that never offers, as a browser does not to a native, gets a session soon after it stops
    /// refusing: the next offer does not wait for the alive tick, whatever the node read of the pair before.
    #[test]
    fn a_round_that_failed_is_offered_again_before_the_alive_tick() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                for verdict in [Some(DirectState::RelayOnly), None] {
                    let (wakes, attached) = Box::pin(offers_within(
                        Duration::from_secs(5),
                        verdict,
                        SignalAdmission::new(8),
                        |admission, hub, offerer| {
                            let open_round = admission
                                .try_admit_offer(offerer, hub)
                                .expect("an offer of the peer");
                            tokio::spawn(async move {
                                time::sleep(Duration::from_millis(300)).await;
                                drop(open_round);
                            })
                        },
                    ))
                    .await;
                    assert!(
                        attached,
                        "{verdict:?}: the peer refused for 300 ms only; wakes in 5 s: {wakes}"
                    );
                    assert!(
                        wakes <= 6,
                        "{verdict:?}: at most one offer each second; wakes: {wakes}"
                    );
                }
            },
        );
    }

    /// A session carries the pair whatever one connection reads: a connection opened before the
    /// attach reads `Relay` until a path event moves it. With a session attached the proof stands:
    /// no demotion, no offer.
    #[test]
    fn a_pair_with_a_session_keeps_its_proof_when_a_connection_reads_as_relay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use crate::transport::probe::PathKind;

                let (endpoint, handle) = endpoint().await;
                // The answerer of the session nudges this endpoint, the offerer, on the nudge ALPN.
                let nudge_router = Router::builder(endpoint.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .spawn();
                // The peer's key must be below ours: we are the higher id, so a session is offered here
                // only for a held frame, which the test uses to attach one.
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() < endpoint.id())
                    .expect("a key below ours");
                let (server, server_hub) = endpoint_with(key).await;
                let server_admission = SignalAdmission::new(8);
                let router = serve(&server, &server_hub, &server_admission);

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle.clone());
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                state
                    .peer_endpoints
                    .insert(testing::nick("bob"), server.addr());
                let bob = server.id();

                // Attach a session: a frame is held for the peer, and the higher id offers for it.
                state.want_lane_session(bob, clock::Instant::now());
                state.direct.insert(bob, DirectState::RelayOnly);
                state.path_watches.assume_kind(bob, PathKind::Relay);
                // The server serves no unicast ALPN: a cooldown stands for the failed dial that keeps UDP
                // from winning the race, without the WARN of a refused ALPN.
                state.unicast_pool.note_dial_failure(bob).await;
                retry::retry_sessions(&mut state, &context);
                assert!(
                    until(|| handle.has_session(&bob) && server_hub.has_session(&endpoint.id()))
                        .await,
                    "the session attaches"
                );

                // The session is up and the proof is back, but a connection still reads as the relay. The
                // frame is still held, so that the pair is not left alone for want of a send.
                state.direct.insert(bob, DirectState::Direct);
                state.path_watches.assume_kind(bob, PathKind::Relay);
                let address = server.addr();
                negotiate_session::negotiate_session(&mut state, &context, bob, address);
                assert_eq!(
                    state.direct.get(&bob),
                    Some(&DirectState::Direct),
                    "a session carries the pair: the reading of one connection does not take the proof back"
                );

                router.shutdown().await.expect("shutdown");
                server.close().await;
                nudge_router
                    .shutdown()
                    .await
                    .expect("shutdown the nudge router");
                endpoint.close().await;
            },
        );
    }

    /// **UDP returns on a pair that only gossips.** Such a pair has no path watcher, so the session
    /// that the race attached would stay until the backstop. The reading of the admission table
    /// detaches it, on the fast ticker: a relay reading keeps it, an IP reading drops it.
    #[test]
    fn a_session_is_detached_once_udp_is_selected_again() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use crate::transport::probe::PathKind;

                let (endpoint, handle) = endpoint().await;
                // The answerer of the session nudges this endpoint, the offerer, on the nudge ALPN.
                let nudge_router = Router::builder(endpoint.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .spawn();
                let key = (1u16..=u16::MAX)
                    .map(|seed| {
                        let mut bytes = [0u8; 32];
                        bytes[..2].copy_from_slice(&seed.to_le_bytes());
                        SecretKey::from_bytes(&bytes)
                    })
                    .find(|key| key.public() < endpoint.id())
                    .expect("a key below ours");
                let (server, server_hub) = endpoint_with(key).await;
                let server_admission = SignalAdmission::new(8);
                let router = serve(&server, &server_hub, &server_admission);

                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle.clone());
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                state
                    .peer_endpoints
                    .insert(testing::nick("bob"), server.addr());
                let bob = server.id();

                state.want_lane_session(bob, clock::Instant::now());
                state.direct.insert(bob, DirectState::RelayOnly);
                state.path_watches.assume_kind(bob, PathKind::Relay);
                // The server serves no unicast ALPN: a cooldown stands for the failed dial that keeps UDP
                // from winning the race, without the WARN of a refused ALPN.
                state.unicast_pool.note_dial_failure(bob).await;
                retry::retry_sessions(&mut state, &context);
                assert!(
                    until(|| handle.has_session(&bob) && server_hub.has_session(&endpoint.id()))
                        .await,
                    "the session attaches"
                );

                state.path_watches.assume_kind(bob, PathKind::Relay);
                session_policy::detach_sessions_under_udp(&mut state, &context);
                assert!(
                    handle.has_session(&bob),
                    "the pair still reads as the relay"
                );

                state.path_watches.assume_kind(bob, PathKind::Ip);
                session_policy::detach_sessions_under_udp(&mut state, &context);
                assert!(!handle.has_session(&bob), "UDP is selected again");
                assert_eq!(
                    state.direct.get(&bob),
                    Some(&DirectState::Direct),
                    "the pair is proven direct again"
                );

                router.shutdown().await.expect("shutdown");
                server.close().await;
                nudge_router
                    .shutdown()
                    .await
                    .expect("shutdown the nudge router");
                endpoint.close().await;
            },
        );
    }

    /// **A pass takes back each stale proof, also of a pair that it offers nothing.** A directed send trusts the proof,
    /// and the relay path refuses its frame. With the proof gone, the frame waits for a session.
    #[test]
    fn a_retry_pass_takes_back_the_stale_proof_of_each_pair_that_it_leaves_out() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let node = testing::LaneNode::with_udp().await;
                let mut state = node.state();
                state.relay_transport = PayloadPath::DirectOnly;
                let members: Vec<EndpointId> = (1..=6).map(testing::endpoint_id).collect();
                for (index, id) in (0..).zip(&members) {
                    let nickname = testing::nick(&format!("member{index}"));
                    state.peer_endpoints.insert(nickname, browser_shaped(*id));
                    state.linked_endpoints.insert(*id);
                    state.direct.insert(*id, DirectState::Direct);
                    state.path_watches.assume_kind(*id, PathKind::Relay);
                }

                retry::retry_sessions(&mut state, &node.context());

                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    tuning::LANE_OFFERS_IN_FLIGHT,
                    "the pass leaves 2 of the 6 pairs out"
                );
                let trusted =
                    |id: &&EndpointId| state.direct.get(*id) == Some(&DirectState::Direct);
                assert_eq!(members.iter().filter(trusted).count(), 0, "stale proofs");

                // The dials to a closed signal port would hold their slots for a long deadline.
                state.webrtc_admission.close();
                node.stop_gossip().await;
                node.endpoint.close().await;
            },
        );
    }

    /// **A pass paces the lane offers.** Six lane members, none linked: the pass offers a session
    /// to `LANE_OFFERS_IN_FLIGHT` of them. The others are not touched: the
    /// next pass picks them.
    #[test]
    fn a_retry_pass_offers_to_the_budget_of_lane_members_and_leaves_the_others_alone() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use crate::util::tuning::LANE_OFFERS_IN_FLIGHT;

                let (endpoint, handle) = endpoint().await;
                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(99),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                let members: Vec<EndpointId> = (1..=6).map(testing::endpoint_id).collect();
                let indexed_members: Vec<(usize, &EndpointId)> =
                    members.iter().enumerate().collect();
                for (index, id) in indexed_members {
                    let address = EndpointAddr::new(*id)
                        .with_relay_url("https://relay.invalid".parse().expect("relay url"));
                    state
                        .peer_endpoints
                        .insert(testing::nick(&format!("member{index}")), address);
                }

                probe::retry_direct(&mut state, &context, false).await;

                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    LANE_OFFERS_IN_FLIGHT,
                    "the budget of rounds, not one per member"
                );
                assert!(
                    state.direct.is_empty(),
                    "a round writes no mark that would hide its member from a later pass"
                );

                // The dials to a closed signal port would hold their slots for a long deadline.
                state.webrtc_admission.close();
                endpoint.close().await;
            },
        );
    }

    /// **A freed slot is filled.** With the budget spent, the top-up offers nothing. When one
    /// round ends, it offers to exactly one more of the members that were left out.
    #[test]
    fn the_top_up_fills_the_slot_that_a_round_freed() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use crate::util::tuning::LANE_OFFERS_IN_FLIGHT;

                let (endpoint, handle) = endpoint().await;
                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(99),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                let members: Vec<EndpointId> = (1..=6).map(testing::endpoint_id).collect();
                let indexed_members: Vec<(usize, &EndpointId)> =
                    members.iter().enumerate().collect();
                for (index, id) in indexed_members {
                    let address = EndpointAddr::new(*id)
                        .with_relay_url("https://relay.invalid".parse().expect("relay url"));
                    state
                        .peer_endpoints
                        .insert(testing::nick(&format!("member{index}")), address);
                }

                probe::retry_direct(&mut state, &context, false).await;
                let offered_to = |node: &state::EventLoopState| -> Vec<EndpointId> {
                    let ids = members.iter().copied();
                    ids.filter(|id| node.webrtc_admission.negotiating(*id))
                        .collect()
                };
                let first_pass = offered_to(&state);
                assert_eq!(first_pass.len(), LANE_OFFERS_IN_FLIGHT, "the first pass");

                probe::top_up_lane_offers(&mut state, &context).await;
                assert_eq!(
                    offered_to(&state),
                    first_pass,
                    "the budget is spent: the top-up offers nothing"
                );

                // One round fails: its slot is free, and its member rests.
                let failed = *first_pass.first().expect("an offered member");
                assert!(
                    state.webrtc_admission.cancel_round(failed),
                    "a round to end"
                );
                state.webrtc_admission.note_round_failed(failed);
                probe::top_up_lane_offers(&mut state, &context).await;
                let second_pass = offered_to(&state);
                let added = second_pass.iter().filter(|id| !first_pass.contains(id));
                assert_eq!(added.count(), 1, "one more member is offered");
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    LANE_OFFERS_IN_FLIGHT,
                    "the budget is spent again"
                );

                state.webrtc_admission.close();
                endpoint.close().await;
            },
        );
    }

    /// **A member that refused us at its cap takes no place of the top-up.** Our next offer to it waits, so a
    /// place that it takes starts no round. With no round there is no end of a round, and the members that were
    /// left out wait for the alive tick.
    #[test]
    fn the_top_up_gives_no_place_to_a_member_whose_wait_runs() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;
                use crate::util::tuning::LANE_OFFERS_IN_FLIGHT;

                let (endpoint, handle) = endpoint().await;
                let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
                let topic = gossip
                    .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                    .await
                    .expect("subscribe to a peerless topic");
                let (gossip_sender, _receiver) = topic.split();
                let sender = transport::MeshSender::new(gossip_sender);
                let mesh = MeshId::from("test");
                let identity = Identity::generate();
                let our_pubkey = identity.author_key();
                let author = testing::nick("alice");
                let sink = event::SilentSink;
                let context = handler_ctx::HandlerCtx {
                    sender: &sender,
                    endpoint: &endpoint,
                    mesh: &mesh,
                    author: &author,
                    identity: &identity,
                    our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(99),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                let members: Vec<EndpointId> = (1..=6).map(testing::endpoint_id).collect();
                let indexed_members: Vec<(usize, &EndpointId)> =
                    members.iter().enumerate().collect();
                for (index, id) in indexed_members {
                    let address = EndpointAddr::new(*id)
                        .with_relay_url("https://relay.invalid".parse().expect("relay url"));
                    state
                        .peer_endpoints
                        .insert(testing::nick(&format!("member{index}")), address);
                }

                let (free, full) = members.split_last().expect("six members");
                for id in full {
                    state.webrtc_admission.note_refused(*id);
                }
                assert!(
                    full.len() > LANE_OFFERS_IN_FLIGHT,
                    "the members that wait can take every place"
                );

                probe::top_up_lane_offers(&mut state, &context).await;

                let touched: Vec<&EndpointId> = members
                    .iter()
                    .filter(|id| state.webrtc_admission.negotiating(**id))
                    .collect();
                assert_eq!(
                    touched,
                    vec![free],
                    "the one member that does not wait is offered, and no other"
                );

                state.webrtc_admission.close();
                endpoint.close().await;
            },
        );
    }

    /// A pass that offers sessions to the lane members.
    #[derive(Debug, Clone, Copy)]
    enum TickPass {
        /// [`retry::retry_sessions`] of the alive tick.
        Sessions,
        /// [`probe::retry_direct`] of the alive tick.
        Direct,
        /// [`probe::top_up_lane_offers`] at the end of a round.
        TopUp,
        /// [`probe::on_relay_refused`] so many times: the peer with the seed `by` closed its gossip links with us.
        Refused { by: u8, times: u8 },
        /// [`probe::top_up_lane_offers`] now and at each wake of the table, until it offers to the first member.
        TopUpAtEachWake,
    }

    /// A session of `node` with `peer` was up for a long time and ended, so `peer` does not rest.
    fn session_lived_and_ended(node: &mut state::EventLoopState, peer: EndpointId) {
        let hub = node.webrtc.as_ref().expect("the node has a hub");
        let round = node.webrtc_admission.try_admit_offer(peer, hub);
        let round = round.expect("the round starts");
        assert!(round.note_session_for(DialReason::Demand), "it is ours");
        node.webrtc_admission
            .note_ended_sessions(clock::Instant::now() + tuning::DIRECT_IDLE_BACKSTOP);
        assert!(
            !node.webrtc_admission.is_resting(&peer),
            "the session lived"
        );
    }

    /// The members that `pass` starts a round with, and what the node knows after it, on a node with the key of `own`
    /// and the members `seeds`, all relay only and none linked. `prepare` sets what the node knows of them before the
    /// pass.
    async fn rounds_of_a_pass(
        own: u8,
        seeds: &[u8],
        pass: TickPass,
        prepare: impl Fn(&mut state::EventLoopState),
    ) -> (Vec<EndpointId>, state::EventLoopState) {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

        let (endpoint, handle) = endpoint_with(SecretKey::from_bytes(&[own; 32])).await;
        let gossip = irohgossip_Gossip::builder().spawn(endpoint.clone());
        let topic = gossip
            .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
            .await
            .expect("subscribe to a peerless topic");
        let (gossip_sender, _receiver) = topic.split();
        let sender = transport::MeshSender::new(gossip_sender);
        let mesh = MeshId::from("test");
        let identity = Identity::generate();
        let our_pubkey = identity.author_key();
        let author = testing::nick("alice");
        let sink = event::SilentSink;
        let context = handler_ctx::HandlerCtx {
            sender: &sender,
            endpoint: &endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey,
            max_connections: 64,
            rendezvous_id: testing::endpoint_id(99),
            external_msg_tx: None,
            sink: &sink,
        };
        let mut state = testing::fresh_state();
        state.webrtc = Some(handle);
        state.local_udp_transport = UdpTransport::Present;
        state.relay_transport = PayloadPath::DirectOnly;
        state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
        state.webrtc_admission = SignalAdmission::new(64);
        for seed in seeds {
            let id = testing::endpoint_id(*seed);
            let address = EndpointAddr::new(id)
                .with_relay_url("https://relay.invalid".parse().expect("relay url"));
            state
                .peer_endpoints
                .insert(testing::nick(&format!("member{seed}")), address);
            state.direct.insert(id, DirectState::RelayOnly);
        }
        prepare(&mut state);

        match pass {
            TickPass::Sessions => retry::retry_sessions(&mut state, &context),
            TickPass::Direct => probe::retry_direct(&mut state, &context, false).await,
            TickPass::TopUp => probe::top_up_lane_offers(&mut state, &context).await,
            TickPass::Refused { by, times } => {
                let peer = testing::endpoint_id(by);
                for _ in 0..times {
                    let refused = probe::RelayRefused { peer };
                    probe::on_relay_refused(refused, &mut state, &context).await;
                }
            }
            TickPass::TopUpAtEachWake => {
                let wake = state.webrtc_admission.slot_freed();
                loop {
                    probe::top_up_lane_offers(&mut state, &context).await;
                    let offered = state
                        .webrtc_admission
                        .negotiating(testing::endpoint_id(seeds[0]));
                    let woken = time::timeout(Duration::from_secs(10), wake.notified());
                    if offered || woken.await.is_err() {
                        break;
                    }
                }
            }
        }
        let rounds = seeds.iter().map(|seed| testing::endpoint_id(*seed));
        let rounds = rounds
            .filter(|id| state.webrtc_admission.negotiating(*id))
            .collect();

        // The dials to a closed signal port would hold their slots for a long deadline.
        state.webrtc_admission.close();
        endpoint.close().await;
        (rounds, state)
    }

    /// Take all units of the ceiling but `free`, each with the session of another peer.
    fn take_units(node: &state::EventLoopState, free: u8) {
        for unit in 101..=164 - free {
            node.webrtc_admission
                .note_success(testing::endpoint_id(unit));
        }
    }

    /// Pin `peer` to multihop: each unit of the ceiling is taken, so the dial of a member with a route pins it.
    fn pin(node: &state::EventLoopState, peer: EndpointId) {
        take_units(node, 0);
        node.webrtc_admission
            .plan_dial(peer, true, DialReason::Demand);
        assert!(node.webrtc_admission.is_pinned(peer), "the pair is pinned");
    }

    /// **A node at its cap offers no session that no send asks for.** Each pass offers at most as many sessions as units
    /// are free, with the rounds in flight counted. A frame that waits for a member is a send, so that member is offered
    /// a session at a full ceiling too.
    #[test]
    fn a_node_at_its_cap_offers_no_session_that_no_send_asks_for() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                // The lowest id of the 4 offers, so each pass offers to the 3 others.
                let mut ranked = [1, 2, 3, 4];
                ranked.sort_unstable_by_key(|seed| testing::endpoint_id(*seed));
                let [own, seeds @ ..] = ranked;
                for pass in [TickPass::Sessions, TickPass::Direct, TickPass::TopUp] {
                    for free in [0, 1, 2] {
                        let (rounds, _) = Box::pin(rounds_of_a_pass(own, &seeds, pass, |node| {
                            take_units(node, free);
                        }))
                        .await;
                        assert_eq!(
                            rounds.len(),
                            usize::from(free),
                            "{pass:?}, {free} free units"
                        );
                    }
                }
                let waits = testing::endpoint_id(seeds[0]);
                for pass in [TickPass::Sessions, TickPass::Direct, TickPass::TopUp] {
                    let (rounds, _) = Box::pin(rounds_of_a_pass(own, &seeds, pass, |node| {
                        take_units(node, 0);
                        node.want_lane_session(waits, clock::Instant::now());
                    }))
                    .await;
                    assert_eq!(
                        rounds,
                        [waits],
                        "{pass:?}, the member that a frame waits for"
                    );
                }
            },
        );
    }

    /// **A member that closed a gossip link with us as relay-only gets the offer of a session at once.** The gossip
    /// forgets the member after such a close, so the pair has no link until the session comes.
    #[test]
    fn a_member_that_refuses_the_relay_is_offered_a_session_at_once() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let refuser = testing::endpoint_id(1);
                let pass = TickPass::Refused { by: 1, times: 1 };
                for known in [DirectState::Direct, DirectState::RelayOnly] {
                    let (rounds, _) = Box::pin(rounds_of_a_pass(50, &[1], pass, |node| {
                        node.direct.insert(refuser, known);
                    }))
                    .await;
                    assert_eq!(rounds, [refuser], "the member reads as {known:?} before");
                }
            },
        );
    }

    /// **A close of a gossip link starts no round beside the limits.** The rows: a member whose round runs, a member
    /// that rests after a failed round, and a peer that the roster does not name.
    #[test]
    fn a_peer_that_refuses_the_relay_again_and_again_gets_no_more_rounds() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let rows: [(&str, u8, &[u8], bool, usize); 3] = [
                    ("a member with no session", 1, &[1], false, 1),
                    ("a member that rests after a failed round", 1, &[1], true, 0),
                    ("a peer that is no member", 77, &[], false, 0),
                ];
                for (row, by, roster, rests, rounds) in rows {
                    let pass = TickPass::Refused { by, times: 5 };
                    let (_, state) = Box::pin(rounds_of_a_pass(50, roster, pass, |node| {
                        if rests {
                            node.webrtc_admission
                                .note_round_failed(testing::endpoint_id(by));
                        }
                    }))
                    .await;
                    assert_eq!(
                        state.webrtc_admission.rounds_begun(),
                        rounds,
                        "the rounds after 5 closes: {row}"
                    );
                }
            },
        );
    }

    /// A round of `node` with `peer` ends in a session, and the session ends at once.
    fn end_a_short_session(node: &state::EventLoopState, peer: EndpointId) {
        let hub = node.webrtc.as_ref().expect("the node has a hub");
        let round = node.webrtc_admission.try_admit_offer(peer, hub);
        let round = round.expect("the round starts");
        assert!(round.note_session_for(DialReason::Demand), "it is ours");
        node.webrtc_admission
            .note_ended_sessions(clock::Instant::now());
    }

    /// **The end of a round or of a session starts the offers that a pair or a place waited for.** The rows: a member
    /// that needs a session, the rendezvous with no link, and members that had no place, as many as places came free.
    /// One pass serves all sessions that ended before it.
    #[test]
    fn a_pass_offers_to_each_peer_that_the_end_of_a_session_left_without_one() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let pass = TickPass::TopUp;
                let member = testing::endpoint_id(1);
                let (rounds, _) = Box::pin(rounds_of_a_pass(50, &[1], pass, |_| {})).await;
                assert_eq!(rounds, [member], "a member that needs a session");

                let rendezvous = testing::endpoint_id(99);
                let (offers, _) = Box::pin(rounds_of_a_pass(50, &[99], pass, |node| {
                    node.rendezvous_flags.insert(RendezvousFlag::OfferFallback);
                }))
                .await;
                assert_eq!(offers, [rendezvous], "the rendezvous with no link");

                let waiting = [1, 2, 3];
                let (served, _) = Box::pin(rounds_of_a_pass(50, &waiting, pass, |node| {
                    end_a_short_session(node, testing::endpoint_id(100));
                    take_units(node, 0);
                }))
                .await;
                assert_eq!(served.len(), waiting.len(), "each place is free again");
            },
        );
    }

    /// **The rendezvous rests as a member does, and the end of its rest offers to it again.** 2 sessions with it ended
    /// at once, one after the other.
    #[test]
    fn the_rendezvous_is_offered_a_session_again_when_its_rest_ends() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let rendezvous = testing::endpoint_id(99);
                let prepare = |node: &mut state::EventLoopState| {
                    node.rendezvous_flags.insert(RendezvousFlag::OfferFallback);
                    end_a_short_session(node, rendezvous);
                    end_a_short_session(node, rendezvous);
                };
                let (rounds, _) =
                    Box::pin(rounds_of_a_pass(50, &[99], TickPass::TopUp, prepare)).await;
                assert_eq!(rounds, [], "the rendezvous rests");

                let pass = TickPass::TopUpAtEachWake;
                let (offers, _) = Box::pin(rounds_of_a_pass(50, &[99], pass, prepare)).await;
                assert_eq!(offers, [rendezvous], "its rest ended");
            },
        );
    }

    /// **The end of a session is no need for a session.** The pass reads again what the node needs: a link. So an idle
    /// session that ended is not offered again by a node that has all its links, nor to a member that refused the link.
    /// `lived` says how long the session was up: after a long one the member does not rest.
    #[test]
    fn an_idle_session_that_ended_is_not_offered_again_while_nothing_is_sent() {
        let ended = |node: &mut state::EventLoopState| {
            session_lived_and_ended(node, testing::endpoint_id(1));
        };
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let member = testing::endpoint_id(1);
                let pass = TickPass::TopUp;
                let (with_links, _) = Box::pin(rounds_of_a_pass(50, &[1], pass, |node| {
                    ended(node);
                    let links = (100..164).map(testing::endpoint_id);
                    node.linked_endpoints.extend(links);
                }))
                .await;
                assert_eq!(with_links, [], "the node has all its links");

                let (refused, _) = Box::pin(rounds_of_a_pass(50, &[1], pass, |node| {
                    ended(node);
                    let now = clock::Instant::now();
                    node.linked_endpoints.insert(testing::endpoint_id(100));
                    let asked = now.checked_sub(tuning::GRAFT_REFUSED_AFTER);
                    node.graft_backoff.asked(member, asked.expect("a clock"));
                    node.settle_graft_backoff(now);
                    assert!(node.graft_blocked(member, now), "the refusal is known");
                }))
                .await;
                assert_eq!(refused, [], "the member refused the link");

                let (alone, _) = Box::pin(rounds_of_a_pass(50, &[1], pass, ended)).await;
                assert_eq!(alone, [member], "the node needs a link");
            },
        );
    }

    /// Each pass on a node that wants a session with `blocked` members that `block` holds back and with 1
    /// member that nothing holds back: that one gets a round. When the others took every place, no round started, so no
    /// end of a round offered to it, and it waited for the next tick. The start of a pass is random, so each pass
    /// runs a few times.
    fn the_free_member_gets_a_round(
        blocked: u8,
        block: impl Fn(&state::EventLoopState, EndpointId),
    ) {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let seeds: Vec<u8> = (1..=blocked + 1).collect();
                let free = testing::endpoint_id(blocked + 1);
                for pass in [TickPass::Sessions, TickPass::Direct, TickPass::TopUp] {
                    for run in 0..5 {
                        let (rounds, _) = Box::pin(rounds_of_a_pass(50, &seeds, pass, |node| {
                            let now = clock::Instant::now();
                            for seed in &seeds {
                                let id = testing::endpoint_id(*seed);
                                node.want_lane_session(id, now);
                                if id != free {
                                    block(node, id);
                                }
                            }
                        }))
                        .await;
                        assert!(
                            rounds.contains(&free),
                            "{pass:?}, run {run}: the free member got no round: {rounds:?}"
                        );
                    }
                }
            },
        );
    }

    /// **A member whose refusal makes our next offer wait takes no place of the alive tick.**
    #[test]
    fn a_tick_gives_no_place_to_a_member_whose_wait_runs() {
        the_free_member_gets_a_round(23, |node, id| node.webrtc_admission.note_refused(id));
    }

    /// **A pair that is pinned to multihop takes no place of the alive tick.**
    #[test]
    fn a_tick_gives_no_place_to_a_pinned_pair() {
        the_free_member_gets_a_round(23, pin);
    }

    /// **A member whose round runs takes no second place of the alive tick.** The round holds a place already.
    #[test]
    fn a_tick_gives_no_second_place_to_a_member_whose_round_runs() {
        use crate::util::tuning::LANE_OFFERS_IN_FLIGHT;
        use std::cell::RefCell;

        let one_place_left = u8::try_from(LANE_OFFERS_IN_FLIGHT - 1).expect("a small number");
        let running = RefCell::new(Vec::new());
        the_free_member_gets_a_round(one_place_left, |node, id| {
            let handle = node.webrtc.as_ref().expect("a handle");
            let round = node.webrtc_admission.try_admit_offer(id, handle);
            running.borrow_mut().push(round.expect("the round starts"));
        });
    }

    /// **A tick takes a stale proof back from a member whose wait runs.** The proof says direct, the connection reads as
    /// the relay, and only the lower id has a path watcher. With the stale proof a directed send asks for no session.
    /// The member gets no round and no place, and the pass still reads it.
    #[test]
    fn a_tick_takes_a_stale_proof_back_from_a_member_whose_wait_runs() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let waits = testing::endpoint_id(1);
                let (rounds, state) =
                    Box::pin(rounds_of_a_pass(50, &[1], TickPass::Sessions, |node| {
                        node.want_lane_session(waits, clock::Instant::now());
                        node.direct.insert(waits, DirectState::Direct);
                        node.path_watches.assume_kind(waits, PathKind::Relay);
                        node.webrtc_admission.note_refused(waits);
                    }))
                    .await;
                assert_eq!(rounds, vec![], "our next offer waits");
                assert_eq!(
                    state.direct.get(&waits),
                    Some(&DirectState::RelayOnly),
                    "the pass takes the stale proof back"
                );
            },
        );
    }

    /// **A place goes to a pair only when its pass starts a round with it, whichever side offers.** The lower id offers,
    /// so the retry of the sessions of the higher id does nothing for such a pair, and it took the place of a pair that
    /// this node offers to. The 2 passes of the probe want a session with each member that they ask, and a node that
    /// wants one offers from either side.
    #[test]
    fn a_pass_gives_each_place_to_a_round_whichever_side_offers() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::util::tuning::LANE_OFFERS_IN_FLIGHT;

                let mut ranked: Vec<u8> = (1..=25).collect();
                ranked.sort_unstable_by_key(|seed| testing::endpoint_id(*seed));
                // As many members above our id as a pass has places, and every other member below it.
                let own = ranked.remove(ranked.len() - 1 - LANE_OFFERS_IN_FLIGHT);
                let below = &ranked[..ranked.len() - LANE_OFFERS_IN_FLIGHT];
                for run in 0..5 {
                    for pass in [TickPass::Sessions, TickPass::Direct, TickPass::TopUp] {
                        let (rounds, _) =
                            Box::pin(rounds_of_a_pass(own, &ranked, pass, |_| {})).await;
                        assert_eq!(
                            rounds.len(),
                            LANE_OFFERS_IN_FLIGHT,
                            "{pass:?}, run {run}: each place starts a round"
                        );
                    }
                }
                for (pass, expected) in [
                    (TickPass::Sessions, 0),
                    (TickPass::Direct, LANE_OFFERS_IN_FLIGHT),
                    (TickPass::TopUp, LANE_OFFERS_IN_FLIGHT),
                ] {
                    let (rounds, _) = Box::pin(rounds_of_a_pass(own, below, pass, |_| {})).await;
                    assert_eq!(
                        rounds.len(),
                        expected,
                        "{pass:?}: rounds with members that offer to us"
                    );
                }
            },
        );
    }

    /// **Glare.** Both nodes of a pair offer at once. The lower id wins: the higher id gives its
    /// offer up when the offer of the lower id arrives, and answers it. The pair ends with exactly
    /// one session, and the offer that was given up is cancelled.
    #[test]
    fn a_crossed_pair_ends_with_one_session_and_the_lower_id_wins() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                let ((lower, lower_hub), (higher, higher_hub)) = if first.id() < second.id() {
                    ((first, first_hub), (second, second_hub))
                } else {
                    ((second, second_hub), (first, first_hub))
                };
                let lower_admission = SignalAdmission::new(8);
                let higher_admission = SignalAdmission::new(8);
                let lower_router = serve(&lower, &lower_hub, &lower_admission);
                let higher_router = serve(&higher, &higher_hub, &higher_admission);

                // The higher id has an offer to the lower id in flight that never ends on its own.
                let offer = higher_admission
                    .try_admit_offer(lower.id(), &higher_hub)
                    .expect("the higher id offers");
                let epoch = offer.epoch();
                let offering = tokio::spawn(async move {
                    let _offer = offer;
                    let forever: future::Pending<()> = future::pending();
                    forever.await;
                });
                higher_admission.track(lower.id(), epoch, offering.abort_handle());

                dial_signal::dial_signal_with(
                    &lower,
                    &lookup::address_book(&lower),
                    higher.addr(),
                    &lower_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the offer of the lower id is answered");

                assert!(
                    until(|| higher_hub.has_session(&lower.id())).await,
                    "the higher id answered"
                );
                assert!(
                    lower_hub.has_session(&higher.id()),
                    "the lower hub keeps the session with the higher peer"
                );
                assert_eq!(
                    lower_hub.session_count(),
                    1,
                    "the lower hub holds exactly one session"
                );
                assert_eq!(
                    higher_hub.session_count(),
                    1,
                    "the higher hub holds exactly one session"
                );
                assert!(
                    offering
                        .await
                        .expect_err("the offer is cancelled")
                        .is_cancelled(),
                    "the higher id gave its offer up"
                );

                higher_router.shutdown().await.expect("shutdown");
                lower_router.shutdown().await.expect("shutdown");
                higher.close().await;
                lower.close().await;
            },
        );
    }

    /// The signal acceptor behind a gate: a connection that comes before the gate opens waits there, as one that the
    /// network delays.
    #[derive(Debug, Clone)]
    struct GatedAcceptor {
        signal: WebRtcSignalAcceptor,
        gate: watch::Receiver<bool>,
        seen: mpsc::UnboundedSender<AtGate>,
    }

    /// What a connection did at the gate of a [`GatedAcceptor`].
    #[derive(Debug, PartialEq, Eq)]
    enum AtGate {
        Waits,
        Passed,
    }

    impl ProtocolHandler for GatedAcceptor {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let _ = self.seen.send(AtGate::Waits);
            let mut gate = self.gate.clone();
            let _ = gate.wait_for(|open| *open).await;
            let accepted = self.signal.accept(connection).await;
            let _ = self.seen.send(AtGate::Passed);
            accepted
        }
    }

    /// Gives `server_hub` a session with `peer` whose far half is in the hub of an earlier process of the peer. So nothing
    /// tells the server that the peer has none. The far half lives as long as the hub that comes back.
    async fn half_dead_session(
        peer: EndpointId,
        server: EndpointId,
        server_hub: &WebRtcHandle,
    ) -> WebRtcHandle {
        let ice = IceProfile { host_only: true };
        let earlier_hub = WebRtcHandle::new(WebRtcTransport::new(peer));
        let offer = backend_native::build_offer(peer, &earlier_hub, ice)
            .await
            .expect("an offer");
        let answer = backend_native::build_answer(server, offer.envelope(), ice)
            .await
            .expect("an answer");
        let offer = offer.answer(answer.envelope().clone());
        let (offered, answered) = tokio::join!(
            offer.complete(server, &earlier_hub),
            answer.complete(peer, server_hub),
        );
        offered.expect("the far half attaches");
        answered.expect("the half of the server attaches");
        earlier_hub
    }

    /// An offer whose peer goes silent once the server has it. The peer runs on a thread of its own, which stops before
    /// the server answers. So the peer takes no answer in, and its connection does not close either.
    struct SilentOffer {
        /// The thread goes on when this drops.
        stopped: std_mpsc::Sender<()>,
        thread: thread::JoinHandle<()>,
    }

    impl SilentOffer {
        /// Gives the offer when each byte of it is at `server`, and the thread of the peer stops.
        async fn new(key: SecretKey, server: EndpointAddr) -> Self {
            let (stopped, goes_on): (std_mpsc::Sender<()>, _) = std_mpsc::channel();
            let (tells, told) = oneshot::channel();
            let thread = thread::spawn(move || {
                let runtime = runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("a runtime");
                runtime.block_on(async move {
                    let (peer, hub) = endpoint_with(key).await;
                    let connection = peer
                        .connect(server, MESH_WEBRTC_SIGNAL_ALPN)
                        .await
                        .expect("the server accepts the connection");
                    let (mut send, _recv) = connection.open_bi().await.expect("a stream");
                    let ice = IceProfile { host_only: true };
                    let offer = backend_native::build_offer(peer.id(), &hub, ice)
                        .await
                        .expect("an offer");
                    let bytes =
                        serde_json::to_vec(offer.envelope()).expect("the bytes of the offer");
                    send.write_all(&bytes).await.expect("the offer is sent");
                    send.finish().expect("the stream ends");
                    send.stopped().await.expect("the server has the offer");
                    tells.send(()).expect("the test waits for it");
                    let _ = goes_on.recv();
                    peer.close().await;
                });
            });
            told.await.expect("the peer offers");
            Self { stopped, thread }
        }

        fn goes_on(self) {
            drop(self.stopped);
            self.thread.join().expect("the peer ends");
        }
    }

    /// A server behind a gate that holds a half-dead session with `peer`, and the silent offer of `peer` in front of it.
    struct SilentPair {
        server: Endpoint,
        hub: WebRtcHandle,
        admission: SignalAdmission,
        router: Router,
        earlier_hub: WebRtcHandle,
        offer: SilentOffer,
    }

    /// The server took the connection of the silent offer in, and its answer waits for the peer.
    async fn silent_pair(key: SecretKey, deadlines: SignalDeadlines) -> SilentPair {
        let (server, hub) = endpoint().await;
        let admission = SignalAdmission::new(8);
        let (open, gate) = watch::channel(false);
        let (seen, _at_gate) = mpsc::unbounded_channel();
        let gated = GatedAcceptor {
            signal: acceptor(&server, &hub, &admission, deadlines),
            gate,
            seen,
        };
        let router: Router = Router::builder(server.clone())
            .accept(NUDGE_ALPN, NudgeAcceptor)
            .accept(MESH_WEBRTC_SIGNAL_ALPN, gated)
            .spawn();
        let earlier_hub = Box::pin(half_dead_session(key.public(), server.id(), &hub)).await;
        let offer = SilentOffer::new(key, server.addr()).await;
        open.send(true).expect("the acceptor waits at the gate");
        assert!(
            until(|| admission.in_flight() == 1).await,
            "the server answers the silent offer"
        );
        SilentPair {
            server,
            hub,
            admission,
            router,
            earlier_hub,
            offer,
        }
    }

    /// A peer that acknowledges no answer does not prove that it runs the round. The wait for it ends at the exchange
    /// deadline, and the session stays.
    #[test]
    fn a_peer_that_acknowledges_no_answer_ends_no_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let key = SecretKey::generate();
                let peer = key.public();
                let deadlines = SignalDeadlines {
                    exchange: Duration::from_millis(400),
                    round: Duration::from_secs(60),
                };
                let pair = silent_pair(key, deadlines).await;

                assert_eq!(
                    pair.admission.try_admit_offer(peer, &pair.hub).err(),
                    Some(Refusal::HaveSession),
                    "our own offer needs no round while the pair has a session"
                );
                assert!(
                    until(|| pair.admission.in_flight() == 0).await,
                    "the wait for the peer ends at the exchange deadline"
                );
                assert!(
                    pair.hub.has_session(&peer) && pair.earlier_hub.has_session(&pair.server.id()),
                    "both halves of the session stay"
                );

                pair.offer.goes_on();
                pair.router.shutdown().await.expect("shutdown");
                pair.server.close().await;
            },
        );
    }

    /// The peer comes back with a new offer while the answer to its last one still waits. The new round takes the place of
    /// that answer and of the session, and the end of the last offer changes nothing.
    #[test]
    fn a_new_offer_takes_the_place_of_an_answer_that_waits() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let key = SecretKey::generate();
                let long = SignalDeadlines {
                    exchange: Duration::from_secs(20),
                    round: Duration::from_secs(40),
                };
                let pair = silent_pair(key.clone(), long).await;
                time::sleep(Duration::from_millis(300)).await;
                let (peer, peer_hub) = endpoint_with(key).await;
                assert!(
                    pair.admission.in_flight() == 1 && pair.hub.has_session(&peer.id()),
                    "the first answer still waits beside the session"
                );

                let ice = IceProfile { host_only: true };
                let book = lookup::address_book(&peer);
                dial_signal::dial_signal_with(
                    &peer,
                    &book,
                    pair.server.addr(),
                    &peer_hub,
                    long,
                    ice,
                )
                .await
                .expect("the new offer is answered");
                assert!(
                    until(|| pair.admission.in_flight() == 0).await,
                    "no round of the pair is left"
                );
                assert!(
                    until(|| !pair.earlier_hub.has_session(&pair.server.id())).await,
                    "the new round ended the old session"
                );
                pair.offer.goes_on();
                time::sleep(Duration::from_millis(300)).await;
                assert!(
                    pair.hub.has_session(&peer.id()) && peer_hub.has_session(&pair.server.id()),
                    "both halves of the new session stay"
                );

                pair.router.shutdown().await.expect("shutdown");
                pair.server.close().await;
                peer.close().await;
            },
        );
    }

    /// A peer that offers again has no session of its own any more, so its new round takes the place of the session that
    /// this node still holds.
    #[test]
    fn a_new_offer_takes_the_place_of_a_session_that_the_peer_lost() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (offerer, offerer_hub) = endpoint().await;
                let (server, server_hub) = endpoint().await;
                let server_router = serve(&server, &server_hub, &SignalAdmission::new(8));
                let earlier_hub =
                    Box::pin(half_dead_session(offerer.id(), server.id(), &server_hub)).await;

                let ice = IceProfile { host_only: true };
                let book = lookup::address_book(&offerer);
                dial_signal::dial_signal_with(
                    &offerer,
                    &book,
                    server.addr(),
                    &offerer_hub,
                    quick(),
                    ice,
                )
                .await
                .expect("the new offer is answered");

                assert!(
                    until(|| !earlier_hub.has_session(&server.id())).await,
                    "the server ended the session that the offerer lost"
                );
                assert!(
                    offerer_hub.has_session(&server.id()),
                    "the offerer holds the new session"
                );
                assert!(
                    until(|| server_hub.has_session(&offerer.id())).await,
                    "the server holds the new session"
                );

                server_router.shutdown().await.expect("shutdown");
                server.close().await;
                offerer.close().await;
            },
        );
    }

    /// An offer that its sender gave up says nothing about the session that the pair has by then, so the session stays
    /// when the connection of that offer comes late.
    #[test]
    fn an_offer_that_was_given_up_ends_no_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                let ((lower, lower_hub), (higher, higher_hub)) = if first.id() < second.id() {
                    ((first, first_hub), (second, second_hub))
                } else {
                    ((second, second_hub), (first, first_hub))
                };
                let ice = IceProfile { host_only: true };
                let long = SignalDeadlines {
                    exchange: Duration::from_secs(10),
                    round: Duration::from_secs(20),
                };
                let higher_admission = SignalAdmission::new(8);
                let higher_router = serve_within(&higher, &higher_hub, &higher_admission, long);
                let (open, gate) = watch::channel(false);
                let (seen, mut at_gate) = mpsc::unbounded_channel();
                let lower_admission = SignalAdmission::new(8);
                let gated = GatedAcceptor {
                    signal: acceptor(&lower, &lower_hub, &lower_admission, long),
                    gate,
                    seen,
                };
                let lower_router: Router = Router::builder(lower.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, gated)
                    .spawn();

                let offer = higher_admission
                    .try_admit_offer(lower.id(), &higher_hub)
                    .expect("the higher id offers");
                let offering = {
                    let (higher, hub, peer) = (higher.clone(), higher_hub.clone(), lower.addr());
                    tokio::spawn(async move {
                        let book = lookup::address_book(&higher);
                        dial_signal::dial_signal(&higher, &book, peer, &hub, long, ice, &offer)
                            .await
                    })
                };
                assert_eq!(
                    at_gate.recv().await,
                    Some(AtGate::Waits),
                    "the connection of the higher id reached the lower id"
                );
                dial_signal::dial_signal_with(
                    &lower,
                    &lookup::address_book(&lower),
                    higher.addr(),
                    &lower_hub,
                    long,
                    ice,
                )
                .await
                .expect("the offer of the lower id is answered");
                let given_up = offering.await.expect("the task of the offer ends");
                assert!(
                    given_up.is_err_and(|error| format!("{error:#}").contains("given up")),
                    "the higher id gave its offer up"
                );
                assert!(
                    until(|| higher_hub.has_session(&lower.id())).await,
                    "the higher id holds the session"
                );
                // the wait below owns its share of the wake
                let wake: Arc<Notify> = lower_hub.session_ended();
                let mut ended = Box::pin(wake.notified_owned());
                assert!(
                    !ended.as_mut().enable(),
                    "no session ended before the late connection"
                );

                open.send(true).expect("the acceptor waits at the gate");
                assert_eq!(
                    at_gate.recv().await,
                    Some(AtGate::Passed),
                    "the late connection passes the gate"
                );
                assert!(
                    time::timeout(Duration::from_secs(1), ended).await.is_err(),
                    "the session of the lower id does not end"
                );
                assert!(
                    lower_hub.has_session(&higher.id()),
                    "the lower id keeps the healthy session"
                );
                assert!(
                    until(|| lower_admission.in_flight() == 0).await,
                    "the round of the late connection ends"
                );
                assert!(
                    !lower_admission.has_failed_round(&higher.id()),
                    "the offer that was given up is no failed round of the pair"
                );

                higher_router.shutdown().await.expect("shutdown");
                lower_router.shutdown().await.expect("shutdown");
                higher.close().await;
                lower.close().await;
            },
        );
    }

    /// **The end of a session wakes the loop for the offers that waited.** The pair has a session on loopback, and the
    /// far side closes it.
    #[test]
    fn the_end_of_a_session_wakes_the_loop_for_its_offers() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (alice, alice_hub) = endpoint().await;
                let (bob, bob_hub) = endpoint().await;
                let bob_router = serve(&bob, &bob_hub, &SignalAdmission::new(8));
                let mut state = testing::fresh_state();
                state.webrtc = Some(alice_hub.clone());
                let wakes = event_loop::Wakes::of(&state);
                dial_signal::dial_signal_with(
                    &alice,
                    &lookup::address_book(&alice),
                    bob.addr(),
                    &alice_hub,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                )
                .await
                .expect("bob answers");
                assert!(
                    until(|| bob_hub.has_session(&alice.id())).await,
                    "bob holds the session"
                );
                let quiet = time::timeout(Duration::from_millis(200), wakes.next()).await;
                assert!(quiet.is_err(), "a wake with no end of a session: {quiet:?}");

                assert!(bob_hub.detach(&alice.id()), "bob ends the session");

                let woken = time::timeout(Duration::from_secs(10), wakes.next()).await;
                assert_eq!(
                    woken.ok(),
                    Some(event_loop::Wake::Offers),
                    "the wake of alice"
                );
                bob_router.shutdown().await.expect("shutdown");
                alice.close().await;
                bob.close().await;
            },
        );
    }

    /// **The answering side reports the attach.** A frame parked on the higher id of a crossed pair
    /// is flushed when the session attaches, although the node answered and did not offer: the
    /// answerer tells the event loop, through the table, which flushes what is held for the peer.
    #[test]
    fn the_answering_side_reports_the_attach_to_the_event_loop() {
        use crate::transport::probe::PathNews;
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                let ((lower, lower_hub), (higher, higher_hub)) = if first.id() < second.id() {
                    ((first, first_hub), (second, second_hub))
                } else {
                    ((second, second_hub), (first, first_hub))
                };
                let higher_admission = SignalAdmission::new(8);
                let (sink, mut attached) = mpsc::unbounded_channel();
                higher_admission.set_proven_sink(sink);
                let higher_router = serve(&higher, &higher_hub, &higher_admission);

                dial_signal::dial_signal_with(
                    &lower,
                    &lookup::address_book(&lower),
                    higher.addr(),
                    &lower_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the offer of the lower id is answered");

                let outcome = time::timeout(Duration::from_secs(5), attached.recv())
                    .await
                    .expect("the answerer reports the attach")
                    .expect("the sink stays open");
                assert_eq!(
                    outcome.peer,
                    lower.id(),
                    "the answering side reports the attach with the lower peer's id"
                );
                assert!(
                    matches!(outcome.news, PathNews::Answered(_)),
                    "the answering side reports an answered attach"
                );

                higher_router.shutdown().await.expect("shutdown");
                higher.close().await;
                lower.close().await;
            },
        );
    }

    /// The loop acts on an answered session only when a frame is held for the peer.
    #[test]
    fn an_answered_session_is_applied_only_when_a_frame_is_held_for_the_peer() {
        use crate::transport::probe::{DirectOutcome, PathNews};

        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(7);
        let now = clock::Instant::now();
        let mut state = testing::fresh_state();
        let answered = DirectOutcome {
            peer,
            news: PathNews::Answered(transport::RoundEpoch::FIRST),
        };
        let offered = DirectOutcome {
            peer,
            news: PathNews::Offered(transport::RoundEpoch::FIRST),
        };

        assert!(
            !answered.applies(&state, now),
            "nothing is held for the peer"
        );
        assert!(
            offered.applies(&state, now),
            "our own verdict always applies"
        );
        state.want_lane_session(peer, now);
        assert!(
            answered.applies(&state, now),
            "a frame is held for the peer"
        );
    }

    /// The offer of the lower id is refused as before when the round that runs is an answer, not
    /// an offer of the higher id.
    #[test]
    fn the_lower_id_still_refuses_a_crossed_offer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                let ((lower, lower_hub), (higher, higher_hub)) = if first.id() < second.id() {
                    ((first, first_hub), (second, second_hub))
                } else {
                    ((second, second_hub), (first, first_hub))
                };
                let lower_admission = SignalAdmission::new(8);
                let lower_router = serve(&lower, &lower_hub, &lower_admission);

                // The lower id has its own offer to the higher id in flight.
                let _offer = lower_admission
                    .try_admit_offer(higher.id(), &lower_hub)
                    .expect("the lower id offers");

                let outcome = dial_signal::dial_signal_with(
                    &higher,
                    &lookup::address_book(&higher),
                    lower.addr(),
                    &higher_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await;

                assert!(outcome.is_err(), "the lower id keeps its own offer");
                assert_eq!(
                    lower_hub.session_count(),
                    0,
                    "the lower id holds no session after refusing a crossed offer"
                );

                lower_router.shutdown().await.expect("shutdown");
                higher.close().await;
                lower.close().await;
            },
        );
    }

    #[test]
    fn an_offer_fallback_holds_the_timer_graft() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        assert!(
            rendezvous::rendezvous_graftable(&state),
            "an IP-capable node grafts on its timer until it falls back"
        );
        state.rendezvous_flags.insert(RendezvousFlag::OfferFallback);
        assert!(
            !rendezvous::rendezvous_graftable(&state),
            "the rendezvous is not graftable while the fallback holds"
        );
    }

    /// A loopback answerer wired to `SignalAdmission::new(cap)` and serving signaling, nudges, and
    /// unicast connections.
    async fn answerer_with_ceiling(
        cap: usize,
    ) -> (Endpoint, WebRtcHandle, SignalAdmission, Router) {
        let key = SecretKey::generate();
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let admission = SignalAdmission::new(cap);
        let transport = handle.transport();
        let hook = admission.connection_hook();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled);
        let builder = builder.add_custom_transport(transport).hooks(hook);
        let endpoint: Endpoint = builder.bind().await.expect("bind answerer endpoint");
        admission.set_local(endpoint.id());
        let router = serve_and_hold(&endpoint, &handle, &admission);
        (endpoint, handle, admission, router)
    }

    /// A loopback unicast peer that holds accepted connections open until closed.
    async fn unicast_holder() -> (Endpoint, Router) {
        let builder = Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled);
        let endpoint: Endpoint = builder.bind().await.expect("bind unicast holder");
        let router: Router = Router::builder(endpoint.clone())
            .accept(transport::UNICAST_ALPN, HoldUnicast)
            .spawn();
        (endpoint, router)
    }

    /// Wait until the answerer finished registering `peer`'s session and released its round slot.
    async fn wait_answered(admission: &SignalAdmission, handle: &WebRtcHandle, peer: EndpointId) {
        assert!(
            until(|| !admission.negotiating(peer) && handle.has_session(&peer)).await,
            "answerer must finish registering the session for {peer}"
        );
    }

    /// **At the ceiling, an offered session becomes an extra, stays usable, and evicts nobody.**
    /// A node at `C = 2` (one gossip neighbor and one direct unicast peer) answers a session offer
    /// from an unheld peer. The held direct peer stays open, the newcomer becomes an extra, and
    /// a bare-id dial from the newcomer selects the `WebRTC` session path.
    #[test]
    fn an_offered_session_at_the_ceiling_becomes_an_extra_and_evicts_nobody() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::pool::UnicastPool;
                use std::collections::HashSet;

                let (victim_server, victim_router) = unicast_holder().await;
                let (server, server_hub, server_admission, server_router) =
                    answerer_with_ceiling(2).await;

                let server_book = lookup::address_book(&server);
                lookup::add_peer_addr(&server_book, victim_server.addr());
                let pool = UnicastPool::new(server.clone(), true);
                pool.set_admission(server_admission.clone());
                let victim_connection: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("victim connection");
                let neighbor = testing::endpoint_id(1);
                server_admission.set_neighbors(&HashSet::from([neighbor]));
                assert_eq!(
                    server_admission.direct_units(),
                    2,
                    "ceiling is full with one neighbor and one direct unicast peer"
                );

                let (offerer, offerer_hub) = endpoint_that_selects_no_ip().await;
                dial_signal::dial_signal_with(
                    &offerer,
                    &lookup::address_book(&offerer),
                    server.addr(),
                    &offerer_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("offerer attaches session to server at the ceiling");
                wait_answered(&server_admission, &server_hub, offerer.id()).await;

                let victim_closed = victim_connection.close_reason();
                let offerer_is_extra = server_admission.is_extra(offerer.id());
                let units_after = server_admission.direct_units();

                // Prove the extra session itself carries traffic: select the WebRTC custom path.
                web_rtc_signal_acceptor::register_session_addr(
                    &lookup::address_book(&offerer),
                    server.id(),
                );
                let target = EndpointAddr::new(server.id());
                let session_connection: Connection = offerer
                    .connect(target, transport::UNICAST_ALPN)
                    .await
                    .expect("bare-id dial over attached extra session");
                let selected_path = session_or_other_path(&session_connection).await;
                session_connection.close(0u32.into(), b"done");

                server_router.shutdown().await.expect("shutdown server");
                victim_router.shutdown().await.expect("shutdown victim");
                offerer.close().await;
                victim_server.close().await;
                server.close().await;

                assert!(
                    victim_closed.is_none(),
                    "an offered session at the ceiling evicted a held peer: {victim_closed:?}"
                );
                assert!(
                    offerer_is_extra,
                    "the offered session at a full ceiling must be an extra"
                );
                assert_eq!(units_after, 2, "direct units stay at the ceiling");
                assert_eq!(
                    selected_path,
                    PathKind::WebRtc,
                    "the bare-id dial must select the WebRTC extra session path"
                );
            },
        );
    }

    /// **An offered session extra that becomes a gossip neighbor takes a unit and evicts only then.**
    /// Answering a joiner at `C = 2` evicts nobody while the joiner holds only the extra session;
    /// once `set_neighbors` adds the joiner, the held non-neighbor peer is evicted and the joiner
    /// keeps its session as a direct unit.
    #[test]
    fn an_offered_session_extra_that_becomes_a_neighbor_takes_a_unit_and_evicts_only_then() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::pool::UnicastPool;
                use std::collections::HashSet;

                let (victim_server, victim_router) = unicast_holder().await;
                let (server, server_hub, server_admission, server_router) =
                    answerer_with_ceiling(2).await;

                let server_book = lookup::address_book(&server);
                lookup::add_peer_addr(&server_book, victim_server.addr());
                let pool = UnicastPool::new(server.clone(), true);
                pool.set_admission(server_admission.clone());
                let victim_connection: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("victim connection");
                let neighbor = testing::endpoint_id(1);
                server_admission.set_neighbors(&HashSet::from([neighbor]));

                let (joiner, joiner_hub) = endpoint_with_lookup().await;
                dial_signal::dial_signal_with(
                    &joiner,
                    &lookup::address_book(&joiner),
                    server.addr(),
                    &joiner_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("joiner attaches session to server at the ceiling");
                wait_answered(&server_admission, &server_hub, joiner.id()).await;

                let victim_closed_before_link = victim_connection.close_reason();
                let joiner_extra_before_link = server_admission.is_extra(joiner.id());

                server_admission.set_neighbors(&HashSet::from([neighbor, joiner.id()]));

                let victim_closed_after_link = victim_connection.close_reason();
                let joiner_has_session = server_hub.has_session(&joiner.id());
                let units_after_link = server_admission.direct_units();

                server_router.shutdown().await.expect("shutdown server");
                victim_router.shutdown().await.expect("shutdown victim");
                joiner.close().await;
                server.close().await;

                assert!(
                    victim_closed_before_link.is_none(),
                    "opening the offered session must not evict before the link comes up"
                );
                assert!(
                    joiner_extra_before_link,
                    "the joiner starts as an extra before its link comes up"
                );
                assert!(
                    victim_closed_after_link.is_some(),
                    "making the joiner a neighbor must evict the non-neighbor peer"
                );
                assert!(
                    joiner_has_session,
                    "the joiner keeps its session after becoming a neighbor"
                );
                assert_eq!(units_after_link, 2, "direct units stay at the ceiling");
            },
        );
    }

    /// **An offered extra session idles out after `EXTRA_IDLE`, and a later offer starts a new round.**
    /// A peer whose session took an extra at `C` is not idle before `EXTRA_IDLE`, is returned by
    /// `idle_sessions` at `EXTRA_IDLE`, and after detach can attach a fresh session in a new round
    /// while still evicting nobody.
    #[test]
    fn an_offered_session_extra_idles_out_after_extra_idle_and_allows_a_new_round() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::ceiling::EXTRA_IDLE;
                use super::super::pool::UnicastPool;
                use std::collections::HashSet;

                let (victim_server, victim_router) = unicast_holder().await;
                let (server, server_hub, server_admission, server_router) =
                    answerer_with_ceiling(2).await;

                let server_book = lookup::address_book(&server);
                lookup::add_peer_addr(&server_book, victim_server.addr());
                let pool = UnicastPool::new(server.clone(), true);
                pool.set_admission(server_admission.clone());
                let victim_connection: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("victim connection");
                let neighbor = testing::endpoint_id(1);
                server_admission.set_neighbors(&HashSet::from([neighbor]));

                let (offerer, offerer_hub) = endpoint_with_lookup().await;
                let before_offer = clock::Instant::now();
                dial_signal::dial_signal_with(
                    &offerer,
                    &lookup::address_book(&offerer),
                    server.addr(),
                    &offerer_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("first offered session attaches");
                wait_answered(&server_admission, &server_hub, offerer.id()).await;

                let after_attach = clock::Instant::now();
                let before_window =
                    before_offer + EXTRA_IDLE.saturating_sub(Duration::from_millis(1));
                let before_idle: Vec<EndpointId> =
                    server_admission.idle_sessions(before_window, tuning::DIRECT_IDLE_BACKSTOP);
                let at_idle: Vec<EndpointId> = server_admission
                    .idle_sessions(after_attach + EXTRA_IDLE, tuning::DIRECT_IDLE_BACKSTOP);

                assert!(
                    server_hub.detach(&offerer.id()),
                    "detach idle extra session"
                );
                let _ = offerer_hub.detach(&server.id());

                dial_signal::dial_signal_with(
                    &offerer,
                    &lookup::address_book(&offerer),
                    server.addr(),
                    &offerer_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("second round after idle detach must attach");
                wait_answered(&server_admission, &server_hub, offerer.id()).await;

                let victim_closed = victim_connection.close_reason();
                let offerer_is_extra_again = server_admission.is_extra(offerer.id());

                server_router.shutdown().await.expect("shutdown server");
                victim_router.shutdown().await.expect("shutdown victim");
                offerer.close().await;
                server.close().await;

                assert!(
                    before_idle.is_empty(),
                    "extra session must not idle out before EXTRA_IDLE: {before_idle:?}"
                );
                assert_eq!(
                    at_idle,
                    vec![offerer.id()],
                    "extra session must idle out at EXTRA_IDLE"
                );
                assert!(
                    victim_closed.is_none(),
                    "neither round may evict a held peer: {victim_closed:?}"
                );
                assert!(
                    offerer_is_extra_again,
                    "the re-attached session at a full ceiling is an extra again"
                );
            },
        );
    }

    /// **At `2C`, an offered session trims the oldest extra and keeps every direct unit open.**
    /// On a cache with `C = 2` (`2C = 4`), two direct unicast units fill `C` and two offered
    /// sessions fill `2C`. A third offered session is admitted as an extra and `trim_total`
    /// detaches the oldest extra session while both direct units stay open and total connections
    /// stay at `2C`.
    #[test]
    fn at_twice_the_ceiling_an_offered_session_evicts_the_oldest_extra_and_keeps_the_direct_units()
    {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::pool::UnicastPool;

                let (first_unit_server, first_unit_router) = unicast_holder().await;
                let (second_unit_server, second_unit_router) = unicast_holder().await;
                let (server, server_hub, server_admission, server_router) =
                    answerer_with_ceiling(2).await;

                let server_book = lookup::address_book(&server);
                lookup::add_peer_addr(&server_book, first_unit_server.addr());
                lookup::add_peer_addr(&server_book, second_unit_server.addr());
                let pool = UnicastPool::new(server.clone(), true);
                pool.set_admission(server_admission.clone());
                let first_unit_connection: Connection = pool
                    .warm_or_dial(first_unit_server.id())
                    .await
                    .expect("first direct unit");
                let second_unit_connection: Connection = pool
                    .warm_or_dial(second_unit_server.id())
                    .await
                    .expect("second direct unit");
                assert_eq!(server_admission.direct_units(), 2, "ceiling C=2 is full");

                let (first_extra, first_extra_hub) = endpoint_with_lookup().await;
                dial_signal::dial_signal_with(
                    &first_extra,
                    &lookup::address_book(&first_extra),
                    server.addr(),
                    &first_extra_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("first extra session attaches");
                wait_answered(&server_admission, &server_hub, first_extra.id()).await;

                let (second_extra, second_extra_hub) = endpoint_with_lookup().await;
                dial_signal::dial_signal_with(
                    &second_extra,
                    &lookup::address_book(&second_extra),
                    server.addr(),
                    &second_extra_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("second extra session attaches");
                wait_answered(&server_admission, &server_hub, second_extra.id()).await;
                assert_eq!(
                    server_admission.ledger().connections,
                    4,
                    "two units and two extras fill 2C=4"
                );

                let (third_extra, third_extra_hub) = endpoint_with_lookup().await;
                dial_signal::dial_signal_with(
                    &third_extra,
                    &lookup::address_book(&third_extra),
                    server.addr(),
                    &third_extra_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("third extra session attaches");
                wait_answered(&server_admission, &server_hub, third_extra.id()).await;

                let first_unit_closed = first_unit_connection.close_reason();
                let second_unit_closed = second_unit_connection.close_reason();
                let first_extra_alive = server_hub.has_session(&first_extra.id());
                let second_extra_alive = server_hub.has_session(&second_extra.id());
                let third_extra_alive = server_hub.has_session(&third_extra.id());
                let ledger = server_admission.ledger();

                server_router.shutdown().await.expect("shutdown server");
                first_unit_router
                    .shutdown()
                    .await
                    .expect("shutdown first unit");
                second_unit_router
                    .shutdown()
                    .await
                    .expect("shutdown second unit");
                first_extra.close().await;
                second_extra.close().await;
                third_extra.close().await;
                server.close().await;

                assert!(
                    first_unit_closed.is_none(),
                    "first direct unit must stay open at 2C: {first_unit_closed:?}"
                );
                assert!(
                    second_unit_closed.is_none(),
                    "second direct unit must stay open at 2C: {second_unit_closed:?}"
                );
                assert!(
                    !first_extra_alive,
                    "oldest extra session must be trimmed above 2C"
                );
                assert!(
                    second_extra_alive && third_extra_alive,
                    "newer extra sessions must stay attached"
                );
                assert_eq!(ledger.units, 2, "direct units stay at C=2");
                assert_eq!(ledger.connections, 4, "total connections stay at 2C=4");
            },
        );
    }

    /// **Below the ceiling an offered session takes a unit, not an extra.**
    /// At `C = 2` with one unit held (`C - 1`), answering a session offer gives the newcomer the
    /// free unit, leaves the existing peer open, and does not idle the newcomer out at
    /// `EXTRA_IDLE`.
    #[test]
    fn an_offered_session_below_the_ceiling_takes_a_unit() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::ceiling::EXTRA_IDLE;
                use super::super::pool::UnicastPool;

                let (holder_server, holder_router) = unicast_holder().await;
                let (server, server_hub, server_admission, server_router) =
                    answerer_with_ceiling(2).await;

                let server_book = lookup::address_book(&server);
                lookup::add_peer_addr(&server_book, holder_server.addr());
                let pool = UnicastPool::new(server.clone(), true);
                pool.set_admission(server_admission.clone());
                let holder_connection: Connection = pool
                    .warm_or_dial(holder_server.id())
                    .await
                    .expect("holder connection");
                assert_eq!(
                    server_admission.direct_units(),
                    1,
                    "one unit held leaves C - 1 = 1 free unit"
                );

                let (offerer, offerer_hub) = endpoint_with_lookup().await;
                dial_signal::dial_signal_with(
                    &offerer,
                    &lookup::address_book(&offerer),
                    server.addr(),
                    &offerer_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("offerer attaches session below the ceiling");
                wait_answered(&server_admission, &server_hub, offerer.id()).await;

                let start = clock::Instant::now();
                let idle_at_extra: Vec<EndpointId> = server_admission
                    .idle_sessions(start + EXTRA_IDLE, tuning::DIRECT_IDLE_BACKSTOP);
                let holder_closed = holder_connection.close_reason();
                let offerer_is_extra = server_admission.is_extra(offerer.id());
                let units_after = server_admission.direct_units();

                server_router.shutdown().await.expect("shutdown server");
                holder_router.shutdown().await.expect("shutdown holder");
                offerer.close().await;
                holder_server.close().await;
                server.close().await;

                assert!(
                    holder_closed.is_none(),
                    "an offered session below the ceiling must not evict: {holder_closed:?}"
                );
                assert!(
                    !offerer_is_extra,
                    "an offered session below the ceiling must take a unit, not an extra"
                );
                assert_eq!(
                    units_after, 2,
                    "the offered session must take the free unit at C - 1"
                );
                assert!(
                    idle_at_extra.is_empty(),
                    "a unit session must not idle out at EXTRA_IDLE: {idle_at_extra:?}"
                );
            },
        );
    }
}
