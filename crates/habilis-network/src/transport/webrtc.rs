//! The mesh's `WebRTC` signalling plane: how two peers that cannot reach each
//! other over UDP still end up holding a direct data channel.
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
mod answers;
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
pub(crate) mod nudge_gate;
pub(crate) mod offer;
pub(crate) mod open_session;
pub(crate) mod owned_session;
pub(crate) mod rendezvous;
pub(crate) mod retry;
pub(crate) mod session_policy;
pub(crate) mod signal_deadlines;
#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) mod signal_peer;
pub(crate) mod udp_transport;
pub(crate) mod web_rtc_signal_acceptor;

#[cfg(feature = "multihop")]
pub(crate) use answers::Answers;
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
#[cfg(all(test, not(target_arch = "wasm32")))]
use dial_signal::dial_signal;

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
    use crate::daemon::state::RendezvousFlag;
    use crate::transport::ceiling::DialReason;
    use crate::transport::webrtc::session_policy::{Gate, MemberLink, PairFacts, Role, Session};
    use std::time::Duration;
    #[cfg(feature = "iroh-test-utils")]
    use tokio::time::Instant as tokio_Instant;

    use habilis_network_iroh_webrtc_transport::WebRtcTransport;
    use iroh::endpoint::presets;
    use iroh::protocol::Router;
    use iroh::{RelayMap, RelayMode, SecretKey};

    use super::signal_deadlines::SignalDeadlines;
    use super::{
        IceProfile, MESH_WEBRTC_SIGNAL_ALPN, NUDGE_ALPN, NudgeAcceptor, UdpTransport,
        WebRtcSignalAcceptor, build_answer, build_offer, close_code, dial_signal, lane_needs,
        negotiate_session, nudge_acceptor, open_session, rendezvous, retry, session_policy,
        web_rtc_signal_acceptor,
    };
    use crate::daemon::handler_ctx;
    use crate::lookup::EndpointError;
    use crate::transport::admission::{AdmissionGuard, SignalAdmission};
    use crate::transport::probe::PathKind;
    use crate::util::tuning::MAX_CONNECTIONS;
    use habilis_network_iroh_webrtc_transport::{
        MAX_ENVELOPE_BYTES, WEBRTC_TRANSPORT_ID, WebRtcHandle,
    };
    use iroh::address_lookup::memory::MemoryLookup;
    use iroh::endpoint::transports::{Addr, PathSelection, PathSelectionContext, PathSelector};
    use iroh::endpoint::{Accepting, BeforeConnectOutcome, Connection, EndpointHooks};
    use iroh::protocol::{AcceptError, ProtocolHandler};
    use iroh::{Endpoint, EndpointAddr, EndpointId};

    use crate::daemon::state;
    use crate::gossip::event;
    #[cfg(feature = "iroh-test-utils")]
    use crate::lookup::test_relay;
    use crate::transport::{PayloadPath, probe};
    use crate::util::{clock, tuning};
    use crate::{lookup, testing, transport};
    use iroh_gossip as proto;
    use iroh_gossip::{Event, Gossip as irohgossip_Gossip};
    use n0_future::time::Instant as n0future_Instant;
    use std::collections::HashSet;
    use std::future;
    #[cfg(feature = "iroh-test-utils")]
    use std::mem;
    use std::net::{Ipv4Addr, Ipv4Addr as std_Ipv4Addr, SocketAddr, UdpSocket};
    use std::pin::pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant as std_Instant;
    use tokio::sync::{Semaphore, mpsc, oneshot};
    use tokio::time;
    fn relay_addr() -> iroh::TransportAddr {
        iroh::TransportAddr::Relay("https://relay.example".parse().expect("a relay url"))
    }

    /// A browser: relay only, because wasm has no IP stack.
    fn browser_shaped(id: EndpointId) -> EndpointAddr {
        EndpointAddr::from_parts(id, [relay_addr()])
    }

    /// A native peer: always advertises at least one UDP transport.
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
            !session_policy::wants_session(false, Some(PathKind::Udp), false),
            "udp won; no round"
        );
        assert!(
            session_policy::wants_session(true, None, false),
            "a lane pair always negotiates"
        );
        assert!(
            session_policy::wants_session(true, Some(PathKind::Udp), true),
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
        let waiting = PairFacts {
            gate: Gate::Open,
            needs_lane: false,
            kind: None,
            proven: false,
            role: Role::Higher,
            wanted: false,
            member_link: MemberLink::Up,
            session: Session::Absent,
        };
        for (waits, facts, why) in [
            (true, waiting, "nothing to say"),
            (
                true,
                PairFacts {
                    kind: Some(PathKind::Udp),
                    proven: true,
                    ..waiting
                },
                "the proof holds",
            ),
            (
                false,
                PairFacts {
                    wanted: true,
                    ..waiting
                },
                "a frame is held for the peer",
            ),
            (
                false,
                PairFacts {
                    member_link: MemberLink::Absent,
                    ..waiting
                },
                "no link to a member: the peer can be the only one it reaches",
            ),
            (
                false,
                PairFacts {
                    kind: Some(PathKind::Relay),
                    proven: true,
                    ..waiting
                },
                "the pair reads as relay although it was proven",
            ),
            (
                true,
                PairFacts {
                    kind: Some(PathKind::Relay),
                    ..waiting
                },
                "never proven: the lower id offers",
            ),
            (
                false,
                PairFacts {
                    role: Role::Lower,
                    ..waiting
                },
                "the lower id never waits",
            ),
        ] {
            assert_eq!(session_policy::waits_for_the_offer(facts), waits, "{why}");
        }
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
            Some(PathKind::Udp),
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
    fn only_a_peer_without_udp_needs_the_webrtc_lane() {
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
        // its UDP transports cleared keeps its relay transport, which is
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
    /// that evaluates the gate — and it sees the *native* peer's UDP. Testing
    /// only the remote made it skip, while the native peer sat waiting to be
    /// dialled, and the pair silently never got a channel.
    /// **An address we know nothing about is not a browser.**
    ///
    /// The retry pass had no address to hand and built a bare one, which has no
    /// transports at all. That reads as "advertises no UDP", so every native peer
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
    fn a_node_without_udp_needs_the_lane_even_while_its_own_address_is_empty() {
        let _guard = ::habilis_network_test_tracing::init();
        let native = native_shaped(SecretKey::from_bytes(&[7u8; 32]).public());
        // The address is not consulted at all for the local end; a node
        // without UDP transports needs the lane, full stop.
        assert!(
            session_policy::pair_needs_lane(&native, UdpTransport::Absent),
            "a node with no UDP transport must offer whatever its address says"
        );
        assert!(
            lane_needs::local_needs_webrtc_lane(UdpTransport::Absent),
            "a node without udp needs the lane even while its own address is empty"
        );
        assert!(
            !session_policy::pair_needs_lane(&native, UdpTransport::Present),
            "two UDP-capable peers stay on iroh's own transports"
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
        let endpoint: Endpoint = builder.bind().await.expect("bind loopback endpoint");
        (endpoint, handle)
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
        let endpoint: Endpoint = builder.bind().await.expect("bind loopback endpoint");
        (endpoint, handle)
    }

    pub(super) fn serve(
        endpoint: &Endpoint,
        handle: &WebRtcHandle,
        admission: &SignalAdmission,
    ) -> Router {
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
        let signal = signal.deadlines(quick());
        let router = Router::builder(endpoint.clone());
        let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
        let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
        router.spawn()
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

    /// A refusal is about our offers only. A peer that refused us at its cap and offers now has
    /// room, and its offer is answered: a refusal with no cap close code is offered again at once.
    #[test]
    fn the_offer_of_a_peer_that_refused_us_is_answered() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);
                let (client, client_hub) = endpoint().await;
                admission.note_refused(client.id());

                let book = lookup::address_book(&client);
                dial_signal(
                    &client,
                    &book,
                    server.addr(),
                    &client_hub,
                    IceProfile { host_only: true },
                )
                .await
                .expect("the offer is answered");

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The longest wait is as long as the alive tick, so a tick can come just before the end. A
    /// timer at the end of the wait asks again, and no whole tick is lost.
    #[test]
    fn the_end_of_the_wait_wakes_the_offerers() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (client, client_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let peer = SecretKey::generate().public();
                let woken = admission.retry_due();
                drop(admission.try_admit_offer(peer, &client_hub).expect("first"));
                admission.wake_when_due(peer);

                time::timeout(Duration::from_secs(30), woken.notified())
                    .await
                    .expect("a wake at the end of the wait");
                admission
                    .try_admit_offer(peer, &client_hub)
                    .map(drop)
                    .expect("the wait is over at the wake");
                client.close().await;
            },
        );
    }

    /// An answerer of the release before closes an offer that it will not take as a failed round,
    /// with no word of a wait. This side must space its offers on its own.
    #[test]
    fn offers_to_an_answerer_that_names_no_wait_are_spaced() {
        #[derive(Debug)]
        struct NoWaitNamed;
        impl ProtocolHandler for NoWaitNamed {
            fn accept(
                &self,
                connection: Connection,
            ) -> impl Future<Output = Result<(), AcceptError>> + Send {
                use crate::transport::webrtc::close_code::SIGNAL_FAILED;
                connection.close(SIGNAL_FAILED.into(), b"already negotiating");
                future::ready(Ok(()))
            }
        }
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::util::clock::Instant;
                let (server, _server_hub) = endpoint().await;
                let router = Router::builder(server.clone())
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, NoWaitNamed)
                    .spawn();
                let (client, client_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let book = lookup::address_book(&client);

                let started = Instant::now();
                let mut offers = 0;
                while started.elapsed() < Duration::from_millis(2500) {
                    if let Ok(guard) = admission.try_admit_offer(server.id(), &client_hub) {
                        offers += 1;
                        let ice = IceProfile { host_only: true };
                        let _ = dial_signal(&client, &book, server.addr(), &client_hub, ice)
                            .await
                            .expect_err("the answerer takes no offer");
                        drop(guard);
                    }
                    time::sleep(Duration::from_millis(10)).await;
                }
                assert!(offers <= 2, "{offers} offers in 2.5 s");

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

    /// **A node with a ceiling of two holds two sessions, and the third offer is answered.**
    ///
    /// The ceiling is the setting of the node (C). No offer is refused for it. The third session
    /// is an extra, so the two that hold a unit stay.
    #[test]
    fn a_node_with_a_ceiling_of_two_answers_a_third_offer_and_detaches_nobody() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(2);
                let router = serve(&server, &server_hub, &admission);

                let mut clients = Vec::new();
                for _ in 0..3 {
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

                wait_answered(&admission, &server_hub, clients[2].0.id()).await;
                for (client, _) in &clients {
                    assert!(
                        server_hub.has_session(&client.id()),
                        "each session is still attached at a ceiling of two"
                    );
                }
                let ids = clients.iter().map(|(client, _)| client.id());
                let extras: Vec<bool> = ids.map(|id| admission.is_extra(id)).collect();
                assert_eq!(extras, [false, false, true], "only the third is an extra");

                router.shutdown().await.expect("shutdown");
                for (client, _) in clients {
                    client.close().await;
                }
                server.close().await;
            },
        );
    }

    /// **An answered offer takes an extra at the ceiling, like an inbound connection.** The two sessions that hold a
    /// unit stay, whatever number of members offers. Above twice the ceiling the oldest extra goes.
    #[test]
    fn an_answered_offer_at_the_ceiling_is_an_extra_and_no_unit_goes_for_it() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(2);
                let router = serve(&server, &server_hub, &admission);

                let mut clients = Vec::new();
                let mut held = Vec::new();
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
                    wait_answered(&admission, &server_hub, client.id()).await;
                    clients.push((client, client_hub));
                    let limit = clients.len().min(4);
                    let _ = until(|| server_hub.session_count() == limit).await;
                    let ids = clients.iter().map(|(member, _)| member.id());
                    let live: Vec<bool> = ids.map(|id| server_hub.has_session(&id)).collect();
                    held.push(live);
                }

                assert_eq!(
                    held[3],
                    [true, true, true, true],
                    "two units and two extras: each member keeps its session"
                );
                assert_eq!(
                    held[4],
                    [true, true, false, true, true],
                    "above twice the ceiling only the oldest extra goes"
                );

                router.shutdown().await.expect("shutdown");
                for (client, _) in clients {
                    client.close().await;
                }
                server.close().await;
            },
        );
    }

    /// **The evicted peer reads code 11 on its offer.** At a ceiling of one, the second peer and one more become gossip
    /// neighbors, which hold both places, and that evicts the first. The first peer offers again at once, and the dialer
    /// reads the refusal as the `EVICTED` code, so it can wait instead of taking the place back.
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
                for (client, hub) in [(&first, &first_hub), (&second, &second_hub)] {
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
                wait_answered(&admission, &server_hub, second.id()).await;
                admission.set_neighbors(&HashSet::from([second.id(), testing::endpoint_id(7)]));
                assert!(
                    until(|| !server_hub.has_session(&first.id())).await,
                    "the first session was evicted"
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
                    server_hub.has_session(&second.id()),
                    "the newcomer keeps its place"
                );

                router.shutdown().await.expect("shutdown");
                first.close().await;
                second.close().await;
                server.close().await;
            },
        );
    }

    /// **The evicted peer gets a session at once while a place is free.** The node has one unit, so two places, and one
    /// gossip neighbor holds one of them. The offer that comes back can carry the first message of a user.
    #[test]
    fn a_peer_whose_session_was_evicted_gets_a_new_one_at_once_while_a_place_is_free() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(1);
                let router = serve(&server, &server_hub, &admission);

                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                for (client, hub) in [(&first, &first_hub), (&second, &second_hub)] {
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
                wait_answered(&admission, &server_hub, second.id()).await;
                admission.set_neighbors(&HashSet::from([second.id()]));
                assert!(
                    until(|| !server_hub.has_session(&first.id())).await,
                    "the first session was evicted"
                );

                dial_signal::dial_signal_with(
                    &first,
                    &lookup::address_book(&first),
                    server.addr(),
                    &first_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .expect("the evicted peer is answered");
                assert!(
                    until(|| server_hub.has_session(&first.id())).await,
                    "the evicted peer has a session again"
                );
                assert!(
                    server_hub.has_session(&second.id()),
                    "the gossip neighbor keeps its place"
                );

                router.shutdown().await.expect("shutdown");
                first.close().await;
                second.close().await;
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
        endpoint_with_lookup_of(SecretKey::generate()).await
    }

    /// [`endpoint_with_lookup`] with the key given.
    async fn endpoint_with_lookup_of(key: SecretKey) -> (Endpoint, WebRtcHandle) {
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let transport = handle.transport();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled)
            .add_custom_transport(transport);
        let endpoint: Endpoint = builder.bind().await.expect("bind loopback endpoint");
        (endpoint, handle)
    }

    /// **The load-bearing assumption of the whole `WebRTC` lane**: after a
    /// session is attached and [`register_session_addr`] has run, a dial by
    /// *bare id* — which is all iroh-gossip's actor ever dials with — must
    /// resolve to the custom-transport path and connect over the data
    /// channel. No relay and no IP address exist in this test, so a success
    /// here is that resolution working and nothing else.
    #[test]
    fn a_bare_id_dial_resolves_to_the_attached_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (server, server_hub) = endpoint_with_lookup().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);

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
                    client.connect(EndpointAddr::new(server.id()), MESH_WEBRTC_SIGNAL_ALPN),
                )
                .await
                .expect("a bare-id dial must not hang")
                .expect("a bare-id dial must resolve through the registered custom address");
                let direct = super::super::payload_path::selected_is_direct(&connection);
                connection.close(0u32.into(), b"done");
                assert!(direct, "the connection's selected path must be the session");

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
                let (server, server_hub) = endpoint_with_lookup().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);

                let (client, client_hub) = endpoint_with_lookup().await;
                let client_admission = SignalAdmission::new(MAX_CONNECTIONS);
                let client_router = serve(&client, &client_hub, &client_admission);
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
                    server.connect(EndpointAddr::new(client.id()), MESH_WEBRTC_SIGNAL_ALPN),
                )
                .await
                .expect("an answerer's bare-id dial must not hang")
                .expect(
                    "an answerer's bare-id dial must resolve through the registered custom address",
                );
                let direct = super::super::payload_path::selected_is_direct(&connection);
                connection.close(0u32.into(), b"done");
                assert!(direct, "the connection's selected path must be the session");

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
                use iroh_gossip::{ALPN as GOSSIP_ALPN, Gossip};

                let (server, server_hub) = endpoint_with_lookup().await;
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

                let (client, client_hub) = endpoint_with_lookup().await;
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
                    "the graft dial must ride the attached session through the lookup-only gate"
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
                use iroh_gossip::{ALPN as GOSSIP_ALPN, Gossip};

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

    /// The nudge of `dial_signal` runs in the background and holds the endpoint. A close that
    /// comes at once must not wait for it, and the log guard rejects a warning from it.
    #[test]
    fn a_close_right_after_dial_signal_does_not_wait_for_the_nudge() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                for peer_is_lost in [false, true] {
                    let (server, server_hub) = endpoint_with_lookup().await;
                    let admission = SignalAdmission::new(MAX_CONNECTIONS);
                    let router = serve(&server, &server_hub, &admission);
                    let (client, client_hub) = endpoint_with_lookup().await;
                    Box::pin(dial_signal(
                        &client,
                        &lookup::address_book(&client),
                        server.addr(),
                        &client_hub,
                        IceProfile { host_only: true },
                    ))
                    .await
                    .expect("the signal round must attach a session");
                    if peer_is_lost {
                        router.shutdown().await.expect("shutdown");
                        server.close().await;
                    }

                    let start = time::Instant::now();
                    client.close().await;
                    let taken = start.elapsed();
                    eprintln!("close after dial_signal, peer lost: {peer_is_lost}: {taken:?}");
                    assert!(taken < Duration::from_secs(2), "close took {taken:?}");

                    if !peer_is_lost {
                        router.shutdown().await.expect("shutdown");
                        server.close().await;
                    }
                }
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
                // No UDP on either side, as between a tab and a tab-held beacon: the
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
                // The public function: the caller dials no nudge of its own.
                Box::pin(dial_signal(
                    &client,
                    &lookup::address_book(&client),
                    relay_addr,
                    &client_hub,
                    IceProfile { host_only: true },
                ))
                .await
                .expect("the signal round must attach a session");
                assert!(
                    super::super::payload_path::wait_direct(&held, Duration::from_secs(10)).await,
                    "the connection that was open before the session stays on the relay"
                );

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

    /// A hub that holds no session: the stand-in that lets a test open an offer round on a node
    /// whose real hub already holds a session of the peer, the state of a crossed pair.
    #[derive(Clone)]
    struct NoSessions;

    impl transport::admission::Sessions for NoSessions {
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

    /// An offer round of the server to `peer`. The task that answered an offer of the peer holds
    /// the slot for a moment after the session is there, so this waits for it.
    async fn offer_round(admission: &SignalAdmission, peer: EndpointId) -> AdmissionGuard {
        let mut round = None;
        until(|| {
            round = admission.try_admit_offer(peer, &NoSessions).ok();
            round.is_some()
        })
        .await;
        round.expect("an offer round of the server to the client")
    }

    /// What the server shows after the second offer of the client.
    struct SecondOffer {
        /// The first session survived the second offer: no end rang, and the hub of the server holds it.
        kept_while_crossing: bool,
        /// The first session ended, or the hub of the server no longer holds it, after the last offer.
        old_session_ended: bool,
        /// A connection opened after the second offer rides the session path.
        new_session_carries: bool,
    }

    /// The server holds a session of the client, and a second offer arrives from the same peer,
    /// restarted.
    /// `own_round` opens an offer round of the server to the client first. `offer_after_round`
    /// ends that round after the second offer and makes a third one. The wake of the hub that
    /// rings when a live session ends tells whether the first session ended.
    async fn second_offer_with_a_session(own_round: bool, offer_after_round: bool) -> SecondOffer {
        let (server, server_hub) = endpoint_with_lookup().await;
        let admission = SignalAdmission::new(MAX_CONNECTIONS);
        let router = serve(&server, &server_hub, &admission);
        let key = SecretKey::generate();
        let (client, client_hub) = endpoint_with_lookup_of(key.clone()).await;
        // The same peer after a restart. It holds no session, so its signal connection cannot
        // ride the one that the server still holds and is about to detach.
        let (restarted, restarted_hub) = endpoint_with_lookup_of(key).await;
        let client_book = lookup::address_book(&client);
        let book = lookup::address_book(&restarted);
        let first = dial_signal::dial_signal_with(
            &client,
            &client_book,
            server.addr(),
            &client_hub,
            quick(),
            IceProfile { host_only: true },
        )
        .await;
        assert!(first.is_ok(), "the first round must attach a session");
        // The old half dies as a process does: the server keeps its session and hears no close.
        assert_eq!(client_hub.abort_sessions(), 1, "the old half dies");
        client.close().await;
        let dial = || async {
            dial_signal::dial_signal_with(
                &restarted,
                &book,
                server.addr(),
                &restarted_hub,
                quick(),
                IceProfile { host_only: true },
            )
            .await
            .is_ok()
        };
        assert!(
            until(|| server_hub.has_session(&client.id())).await,
            "the first round must leave a session on the server"
        );
        web_rtc_signal_acceptor::register_session_addr(&book, server.id());
        let connect = || async {
            let server_address = EndpointAddr::new(server.id());
            time::timeout(
                Duration::from_secs(10),
                restarted.connect(server_address, NUDGE_ALPN),
            )
            .await
            .expect("a bare-id dial must not hang")
            .expect("a bare-id dial rides the session")
        };
        let session_ended = server_hub.session_ended();
        let mut ended = std::pin::pin!(session_ended.notified());
        ended.as_mut().enable();
        let client_id = client.id();
        let round = if own_round {
            Some(offer_round(&admission, client_id).await)
        } else {
            None
        };
        let mut dial_ok = dial().await;
        // A detached session rings the wake: give that a few seconds to show.
        let rang = time::timeout(Duration::from_secs(5), ended.as_mut())
            .await
            .is_ok();
        let mut old_session_ended = rang || !server_hub.has_session(&client.id());
        let kept_while_crossing = !old_session_ended;
        drop(round);
        if offer_after_round && kept_while_crossing {
            ended.set(session_ended.notified());
            ended.as_mut().enable();
            dial_ok = dial().await;
            let rang_again = time::timeout(Duration::from_secs(5), ended.as_mut())
                .await
                .is_ok();
            old_session_ended = rang_again || !server_hub.has_session(&client.id());
        }
        let mut new_session_carries = false;
        if dial_ok {
            let fresh: Connection = connect().await;
            new_session_carries = super::super::payload_path::selected_is_direct(&fresh);
            fresh.close(0u32.into(), b"done");
        }
        router.shutdown().await.expect("shutdown");
        server.close().await;
        restarted.close().await;
        SecondOffer {
            kept_while_crossing,
            old_session_ended,
            new_session_carries,
        }
    }

    /// A fresh offer of a peer that holds a session is proof that its half is gone, unless our own
    /// offer to it is in flight: then the two offers cross, both halves are alive, and the glare
    /// rule decides. Detaching first would kill the live session of the other side.
    ///
    /// The state of this test, a held session and an open offer round of ours to the same peer,
    /// has one source in production: `offer::spawn_offer_round`. The round holds its admission
    /// guard until its task ends. The task ends after the session is attached, and after the
    /// `nudge_session` dial that it awaits for the offers `UdpRace` and `AfterLoss`. A fresh offer
    /// of the peer in that time finds a session and an open round. The admission of a new offer refuses a peer that holds a session (`HaveSession`), so
    /// no other path makes the pair. The test builds the pair with a hub that holds no session,
    /// because the real admission refuses to open the round on it.
    ///
    /// Evidence for this sequence is the code, not a log line: the browser runs of agent-share
    /// show "detached a half-dead session" with no round of ours open (the second test below).
    ///
    /// Not covered: an offer that reaches `accept` just after the guard of our round dropped
    /// finds a live session and no round, and detaches it. The session comes back with the next
    /// round of the peer, so this costs one round and does not stay.
    #[test]
    fn a_crossing_offer_does_not_detach_the_session_of_its_peer() {
        let guard = habilis_network_test_tracing::init();
        habilis_network_test_tracing::run_multi_thread(guard, 2, async {
            let shown = second_offer_with_a_session(true, false).await;
            assert!(
                !shown.old_session_ended,
                "the first session must stay: a crossing offer is a glare, not a dead half"
            );
        });
    }

    /// A round of ours that has attached its session holds its guard while it awaits its nudge, and
    /// registers the session after that. An offer of the lower id in that time must not give the
    /// round up: the hub would keep a session that the ledger does not know.
    #[test]
    fn a_crossing_offer_of_the_lower_id_leaves_a_round_that_has_attached() {
        let guard = habilis_network_test_tracing::init();
        habilis_network_test_tracing::run_multi_thread(guard, 2, async {
            let (server, server_hub) = endpoint_with_lookup().await;
            let admission = SignalAdmission::new(MAX_CONNECTIONS);
            let router = serve(&server, &server_hub, &admission);
            let (client, client_hub) = loop {
                let (client, client_hub) = endpoint_with_lookup().await;
                if client.id() < server.id() {
                    break (client, client_hub);
                }
                client.close().await;
            };
            let book = lookup::address_book(&client);
            let dial = || async {
                dial_signal::dial_signal_with(
                    &client,
                    &book,
                    server.addr(),
                    &client_hub,
                    quick(),
                    IceProfile { host_only: true },
                )
                .await
                .is_ok()
            };
            assert!(dial().await, "the first round must attach a session");
            assert!(
                until(|| server_hub.has_session(&client.id())).await,
                "the first round must leave a session on the server"
            );
            let round = offer_round(&admission, client.id()).await;

            let answered = dial().await;
            let still_offering = admission.is_offering_to(client.id());
            let registered =
                admission.note_success_of_round(client.id(), round.epoch(), DialReason::Demand);
            let held = server_hub.has_session(&client.id());
            drop(round);
            router.shutdown().await.expect("shutdown");
            server.close().await;
            client.close().await;

            assert!(!answered, "the crossing offer is refused");
            assert!(still_offering, "our round goes on");
            assert!(registered, "our round registers its session");
            assert!(held, "the session stays");
        });
    }

    /// The other branch stays: with no round of ours in flight a fresh offer of a peer that holds a
    /// session means that its half is gone. The old session is detached and the new one attaches.
    #[test]
    fn a_fresh_offer_with_no_round_of_ours_replaces_a_half_dead_session() {
        let guard = habilis_network_test_tracing::init();
        habilis_network_test_tracing::run_multi_thread(guard, 2, async {
            let shown = second_offer_with_a_session(false, false).await;
            assert!(
                shown.old_session_ended,
                "the old session must end: its half is gone"
            );
            assert!(
                shown.new_session_carries,
                "the new session carries a connection"
            );
        });
    }

    /// A restarted peer offers while our round to it is open: the offer is refused and the session
    /// stays. When our round ends, its next offer is proof that its half is gone: the old session
    /// is detached and the new one attaches, so a stale session does not outlive our round.
    #[test]
    fn a_fresh_offer_after_our_round_ended_replaces_a_half_dead_session() {
        let guard = habilis_network_test_tracing::init();
        habilis_network_test_tracing::run_multi_thread(guard, 2, async {
            let shown = second_offer_with_a_session(true, true).await;
            assert!(
                shown.kept_while_crossing,
                "the offer that crosses our round must leave the session"
            );
            assert!(
                shown.old_session_ended,
                "the old session must end: its half is gone"
            );
            assert!(
                shown.new_session_carries,
                "the new session carries a connection"
            );
        });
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
                use iroh_gossip::{ALPN as GOSSIP_ALPN, Gossip};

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

    /// The answerer waits for the ICE of a client that took the answer and does nothing with it.
    #[test]
    fn a_shutdown_in_the_middle_of_an_answer_ends_it_and_no_session_comes() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let router = serve(&server, &server_hub, &admission);
                let (client, client_hub) = endpoint().await;
                let ice = IceProfile { host_only: true };
                let offer = build_offer(client.id(), &client_hub, ice)
                    .await
                    .expect("an offer");
                let connection: Connection = client
                    .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                    .await
                    .expect("dial the acceptor");
                let envelope = serde_json::to_vec(offer.envelope()).expect("encode the offer");
                let raw = web_rtc_signal_acceptor::exchange_envelopes(
                    &connection,
                    &envelope,
                    server.id(),
                    SignalDeadlines::DEFAULT,
                )
                .await
                .expect("the acceptor answers");
                assert_eq!(admission.in_flight(), 1, "the answer is in the middle");

                router.shutdown().await.expect("shutdown");

                assert_eq!(admission.in_flight(), 0, "the answer still runs");
                let answer = serde_json::from_slice(&raw).expect("decode the answer");
                let late = offer.answer(answer).complete(server.id(), &client_hub);
                let _ = time::timeout(Duration::from_secs(2), Box::pin(late)).await;
                assert!(
                    !server_hub.has_session(&client.id()),
                    "a session attached after the shutdown"
                );
                client.close().await;
            },
        );
    }

    /// A signal acceptor that sends its answer, and goes on with the ICE only when the test lets it.
    #[derive(Debug, Clone)]
    struct AnswersInSteps {
        hub: WebRtcHandle,
        local: EndpointId,
        // the test and the handler share each gate
        answered: Arc<Semaphore>,
        // the test and the handler share each gate
        goes_on: Arc<Semaphore>,
    }

    impl ProtocolHandler for AnswersInSteps {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let remote = connection.remote_id();
            let (mut send, mut recv) = connection.accept_bi().await?;
            let raw: Vec<u8> = recv
                .read_to_end(MAX_ENVELOPE_BYTES)
                .await
                .expect("an offer");
            let offer = serde_json::from_slice(&raw).expect("decode the offer");
            let ice = IceProfile { host_only: true };
            let answer = build_answer(self.local, &offer, ice)
                .await
                .expect("an answer");
            let envelope = serde_json::to_vec(answer.envelope()).expect("encode the answer");
            send.write_all(&envelope).await.expect("send the answer");
            send.finish().expect("finish the answer");
            self.answered.add_permits(1);
            let _go = self.goes_on.acquire().await.expect("the gate is open");
            let _ = Box::pin(answer.complete(remote, &self.hub)).await;
            Ok(())
        }
    }

    /// The ICE of an open has its own socket, so the close of the endpoint does not end it.
    #[test]
    fn a_shutdown_in_the_middle_of_an_open_ends_it_and_no_session_comes() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (server, server_hub) = endpoint().await;
                let answerer = AnswersInSteps {
                    hub: server_hub,
                    local: server.id(),
                    // the test and the handler share each gate
                    answered: Arc::new(Semaphore::new(0)),
                    // the test and the handler share each gate
                    goes_on: Arc::new(Semaphore::new(0)),
                };
                let server_router: Router = Router::builder(server.clone())
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, answerer.clone())
                    .spawn();
                let (client, client_hub) = endpoint().await;
                let admission = SignalAdmission::new(MAX_CONNECTIONS);
                let client_router = serve(&client, &client_hub, &admission);
                let (endpoint, hub, peer) = (client.clone(), client_hub.clone(), server.addr());
                let open = tokio::spawn(async move {
                    let book = lookup::address_book(&endpoint);
                    let ice = IceProfile { host_only: true };
                    open_session(&endpoint, &book, peer, &hub, &admission, ice).await
                });
                let _answered = answerer.answered.acquire().await.expect("an answer");
                // The open reads the answer, and its ICE starts.
                time::sleep(Duration::from_millis(200)).await;

                client_router.shutdown().await.expect("shutdown");
                answerer.goes_on.add_permits(1);

                let opened = time::timeout(Duration::from_secs(3), open).await;
                assert_eq!(client_hub.session_count(), 0, "a session came: {opened:?}");
                let outcome = opened.expect("the open ends").expect("the open runs");
                assert!(outcome.is_err(), "the open has no session");
                server_router.shutdown().await.expect("shutdown");
            },
        );
    }

    /// An open runs in the future of its caller, so the shutdown has no task to abort: it gives the round up, and waits
    /// until the open lets go.
    #[test]
    fn a_shutdown_gives_up_an_open_and_waits_until_it_lets_go() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (endpoint, hub) = endpoint().await;
            let admission = SignalAdmission::new(MAX_CONNECTIONS);
            let acceptor = acceptor_of(&endpoint, &hub, &admission);
            let open = admission
                .try_admit_open(testing::endpoint_id(1), &hub)
                .expect("an open");
            let short = Duration::from_millis(100);
            {
                let mut given_up = pin!(open.given_up());
                let waiting = time::timeout(short, given_up.as_mut()).await;
                assert!(waiting.is_err(), "nothing ended the open yet");

                let shutdown = time::timeout(short, acceptor.shutdown()).await;

                assert!(shutdown.is_err(), "the open still holds its round");
                time::timeout(short, given_up)
                    .await
                    .expect("the shutdown gives the open up");
            }
            drop(open);
            time::timeout(short, acceptor.shutdown())
                .await
                .expect("no round is left");
            endpoint.close().await;
        });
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

    /// A dial by the bare id carries no ip address, so the connection waits for the first retransmit
    /// onto the udp path iroh learns meanwhile. The offer to the rendezvous dials with the addresses of
    /// the book: the ip addresses and the relay of the entry, and only those of the beacon that holds
    /// the id now (a claim replaces the entry, a shed removes it).
    #[test]
    fn the_offer_to_the_rendezvous_dials_with_the_addresses_of_the_book() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = MemoryLookup::new();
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
        book.remove_endpoint_info(id);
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
        book.set_endpoint_info(EndpointAddr::new(id).with_relay_url(relay.clone()));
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
            endpoint.close().await;
        });
    }

    /// Off the heal tick, only a node that already offers offers again: a
    /// lane-needing node on every call, as before, and a UDP-capable node only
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
            "a UDP-capable node before its fallback"
        );
        state.rendezvous_flags.insert(RendezvousFlag::OfferFallback);
        assert!(
            rendezvous::offers_off_tick(&state),
            "a UDP-capable node after its fallback"
        );
    }

    /// A UDP-capable node that fell back to offering the rendezvous a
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
            "cold, no neighbor, a UDP path"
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
        use crate::daemon::state::DirectState;

        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(7);
        let ip_pair = EndpointAddr::new(peer).with_ip_addr("127.0.0.1:4000".parse().expect("addr"));
        let mut state = testing::fresh_state();
        state.local_udp_transport = UdpTransport::Present;
        state.relay_transport = PayloadPath::DirectOnly;

        for (known, held) in [
            (None, true),
            (Some(DirectState::Pending), true),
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
        use crate::daemon::state::DirectState;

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

    /// The offer of a pass waits at a full ceiling. The offer that a send or a lost link asks for never waits
    /// for a unit. A peer that evicted us is left alone unless a send asks. The row of a pair whose probe
    /// failed and the row of the want of a pass are the 2 that a full ceiling holds back.
    #[test]
    fn at_a_full_ceiling_only_a_pair_that_a_send_or_a_link_asks_for_is_offered_a_session() {
        use crate::daemon::state::DirectState;
        use crate::daemon::state::LaneAsker::{self, LostLink, Pass, Send};

        #[derive(Debug, Clone, Copy)]
        struct Row {
            want: Option<LaneAsker>,
            probe_failed: bool,
            linked: bool,
            evicted_us: bool,
            /// Whether the offer waits with a free unit, and at a full ceiling.
            waits: (bool, bool),
        }
        let case = |want, probe_failed, linked, evicted_us, waits| Row {
            want,
            probe_failed,
            linked,
            evicted_us,
            waits,
        };

        let _guard = ::habilis_network_test_tracing::init();
        let (peer, holder) = (testing::endpoint_id(7), testing::endpoint_id(8));
        let pair = EndpointAddr::new(peer).with_ip_addr("127.0.0.1:4000".parse().expect("addr"));
        for row in [
            case(None, false, false, false, (true, true)),
            case(None, true, false, false, (false, true)),
            case(Some(Pass), false, false, false, (false, true)),
            case(Some(Pass), true, false, false, (false, true)),
            case(Some(LostLink), false, false, false, (false, false)),
            case(Some(LostLink), true, false, false, (false, false)),
            case(Some(LostLink), false, false, true, (true, true)),
            case(Some(Send), false, false, false, (false, false)),
            case(Some(Send), true, false, false, (false, false)),
            case(None, false, true, false, (false, false)),
            case(None, true, true, false, (false, false)),
            case(None, false, false, true, (true, true)),
            case(None, true, false, true, (true, true)),
            case(Some(Pass), false, false, true, (true, true)),
            case(Some(Send), false, false, true, (false, false)),
            case(None, false, true, true, (false, false)),
        ] {
            for (is_full, waits) in [(false, row.waits.0), (true, row.waits.1)] {
                let mut state = testing::fresh_state();
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.webrtc_admission = SignalAdmission::new(1);
                if is_full {
                    state
                        .webrtc_admission
                        .set_neighbors(&HashSet::from([holder]));
                }
                if let Some(asker) = row.want {
                    state.want_lane_session_for(peer, asker, clock::Instant::now());
                }
                if row.probe_failed {
                    state.direct.insert(peer, DirectState::RelayOnly);
                }
                if row.linked {
                    state.linked_endpoints.insert(peer);
                }
                if row.evicted_us {
                    state.webrtc_admission.note_evicted(peer);
                }
                assert_eq!(
                    retry::held_back(&state, &pair),
                    waits,
                    "full {is_full}, {row:?}"
                );
            }
        }
    }

    /// **A lost link gets its offer at a full ceiling.** A proven pair reads as the relay when its link goes down, and
    /// each unit of this node is taken. The offer goes out at once, and its session evicts nobody.
    #[test]
    fn a_lost_link_at_a_full_ceiling_is_offered_a_session_that_evicts_nobody() {
        use super::session_policy::PassWant;
        use crate::daemon::state::DirectState;
        use crate::util::jitter::Spread;

        let _guard = ::habilis_network_test_tracing::init();
        let (local, peer) = (testing::endpoint_id(1), testing::endpoint_id(7));
        let pair = EndpointAddr::new(peer)
            .with_relay_url("https://relay.invalid".parse().expect("relay url"));
        let mut state = testing::fresh_state();
        state.local_udp_transport = UdpTransport::Present;
        state.webrtc_admission = SignalAdmission::new(1);
        state
            .webrtc_admission
            .set_neighbors(&HashSet::from([testing::endpoint_id(8)]));
        state
            .peer_endpoints
            .insert(testing::nick("bob"), pair.clone());
        state.direct.insert(peer, DirectState::Direct);
        state.path_kinds.insert(peer, PathKind::Relay);

        let lost = state.on_link_loss(peer, clock::Instant::now(), Spread::new(0.0));
        assert_eq!(lost, Some(pair.clone()), "the loss asks for an offer");
        assert!(
            negotiate_session::offers_now(&state, local, &pair, PassWant::Unmarked),
            "the offer of the lost link waits for a free unit"
        );
        assert_eq!(
            negotiate_session::offer_reason(&state, peer),
            DialReason::Unprompted,
            "no send asked, so the session is an extra"
        );
    }

    /// What ends the wait of a pair whose probe failed at a full ceiling.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum WayOut {
        SendAsks,
        UnitIsFree,
    }

    /// **A pair whose probe failed gets its session after the ceiling was full.** The retry pass
    /// offers nothing at the ceiling. The next pass offers after a send asks, and after a unit is
    /// free.
    #[test]
    fn a_pair_that_waits_at_the_ceiling_is_offered_a_session_after_a_send_or_a_free_unit() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::daemon::state::DirectState;
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;

                for way_out in [WayOut::SendAsks, WayOut::UnitIsFree] {
                    let (endpoint, handle) = endpoint().await;
                    // Only the lower id offers, so the id of the peer must be above ours.
                    let peer = (1u16..=u16::MAX)
                        .map(|seed| {
                            let mut bytes = [0u8; 32];
                            bytes[..2].copy_from_slice(&seed.to_le_bytes());
                            SecretKey::from_bytes(&bytes).public()
                        })
                        .find(|id| *id > endpoint.id())
                        .expect("a key above ours");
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
                        max_connections: 1,
                        rendezvous_id: testing::endpoint_id(9),
                        external_msg_tx: None,
                        sink: &sink,
                    };
                    let mut state = testing::fresh_state();
                    state.webrtc = Some(handle);
                    state.local_udp_transport = UdpTransport::Present;
                    state.relay_transport = PayloadPath::DirectOnly;
                    state.webrtc_admission = SignalAdmission::new(1);
                    state
                        .webrtc_admission
                        .set_neighbors(&HashSet::from([testing::endpoint_id(8)]));
                    state.direct.insert(peer, DirectState::RelayOnly);
                    let address =
                        EndpointAddr::new(peer).with_ip_addr("127.0.0.1:9".parse().expect("addr"));
                    state.peer_endpoints.insert(testing::nick("bob"), address);

                    retry::retry_sessions(&mut state, &context);
                    let at_the_ceiling = state.webrtc_admission.in_flight();
                    match way_out {
                        WayOut::SendAsks => state.want_lane_session(peer, clock::Instant::now()),
                        WayOut::UnitIsFree => state.webrtc_admission.set_neighbors(&HashSet::new()),
                    }
                    retry::retry_sessions(&mut state, &context);
                    let after = state.webrtc_admission.in_flight();

                    // The dial to a closed signal port would hold its slot for a long deadline.
                    state.webrtc_admission.close();
                    endpoint.close().await;
                    assert_eq!(at_the_ceiling, 0, "{way_out:?}: an offer at the ceiling");
                    assert_eq!(after, 1, "{way_out:?}: the pair still waits");
                }
            },
        );
    }

    /// **A new member gets its session from a peer that is full.** The new member has the higher id and
    /// no link but the one to the rendezvous. The peer has a neighbor in its only unit, so it offers nothing by itself, and no
    /// relay carries payload. The session must attach for a pair that needs the lane, and for a pair
    /// with UDP on both ends whose probe failed. A refusal of the first offer is not final: the new
    /// member offers again after the wait, in the pass that `wake_when_due` or the alive tick runs. The
    /// test runs that pass by hand.
    #[test]
    fn a_new_member_with_the_higher_id_gets_a_session_from_a_full_peer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                for udp in [UdpTransport::Absent, UdpTransport::Present] {
                    for refused_first in [false, true] {
                        Box::pin(session_from_a_full_peer(udp, refused_first)).await;
                    }
                }
            },
        );
    }

    async fn session_from_a_full_peer(udp: UdpTransport, refused_first: bool) {
        use crate::daemon::state::DirectState;
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;
        use crate::transport::ceiling::EVICTED_BACKOFF;

        let row = format!("{udp:?}, refused first {refused_first}");
        let (endpoint, handle) = endpoint().await;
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
        let full = server.id();
        let server_admission = SignalAdmission::new(1);
        server_admission.set_neighbors(&HashSet::from([testing::endpoint_id(8)]));
        if refused_first {
            // 2 gossip neighbors hold both places of a node with 1 unit, and it evicted us lately.
            server_admission.set_neighbors(&HashSet::from([
                testing::endpoint_id(8),
                testing::endpoint_id(7),
            ]));
            server_admission.note_eviction_of(endpoint.id(), clock::Instant::now());
        }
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
        state.local_udp_transport = udp;
        state.relay_transport = PayloadPath::DirectOnly;
        state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
        // Loopback UDP always works: a cooldown stands for the punch that fails.
        state.unicast_pool.note_dial_failure(full).await;
        let address = server.addr();
        state
            .peer_endpoints
            .insert(testing::nick("bob"), address.clone());
        // A link to the rendezvous is no link to a member.
        state.rendezvous_id = Some(context.rendezvous_id);
        state.linked_endpoints.insert(context.rendezvous_id);
        let mut pass = || {
            if udp == UdpTransport::Absent {
                probe::ensure_direct(&mut state, &context, full, &address);
            } else {
                state.direct.insert(full, DirectState::RelayOnly);
            }
            retry::retry_sessions(&mut state, &context);
            state.webrtc_admission.clone()
        };

        let admission = pass();
        assert_eq!(admission.in_flight(), 1, "{row}: no offer");
        if refused_first {
            assert!(
                until(|| admission.has_failed_round(&full) && admission.in_flight() == 0).await,
                "{row}: the peer refuses the first offer"
            );
            assert!(!handle.has_session(&full), "{row}: a refused offer");
            let now = clock::Instant::now();
            assert!(
                admission.try_admit_offer_at(full, &handle, now).is_err(),
                "{row}: the next offer waits"
            );
            let after = now + tuning::CAP_REFUSAL_COOLDOWN;
            assert!(
                admission.try_admit_offer_at(full, &handle, after).is_ok(),
                "{row}: the wait ends"
            );
            admission.end_waits(full);
            let long_ago = now
                .checked_sub(EVICTED_BACKOFF)
                .expect("a time in the past");
            server_admission.note_eviction_of(endpoint.id(), long_ago);
            pass();
            assert_eq!(admission.in_flight(), 1, "{row}: no second offer");
        }
        assert!(
            until(|| handle.has_session(&full) && server_hub.has_session(&endpoint.id())).await,
            "{row}: the new member waits with no session"
        );

        router.shutdown().await.expect("shutdown");
        server.close().await;
        endpoint.close().await;
    }

    /// What a peer knows of a new member when it is at its ceiling.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum FullPeer {
        /// It was full before the member came, so it never probed it.
        NeverProbed,
        /// It probed the member while it had room, and the punch failed.
        ProbeFailed,
    }

    /// **A new member gets a session from a peer that was full before it came.** Both ends have UDP,
    /// the punch between them fails, and no relay carries payload. The new member has the higher id
    /// and no link to a member.
    #[test]
    fn a_new_member_gets_a_session_from_a_peer_that_was_full_before() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async { Box::pin(meets_a_full_peer(FullPeer::NeverProbed)).await },
        );
    }

    /// **A new member gets a session from a peer that probed it and then filled up.** The pair is
    /// the one of the test above, and the peer has the record of the failed probe.
    #[test]
    fn a_new_member_gets_a_session_from_a_peer_that_filled_up_after_its_probe() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async { Box::pin(meets_a_full_peer(FullPeer::ProbeFailed)).await },
        );
    }

    async fn meets_a_full_peer(full_peer: FullPeer) {
        use crate::daemon::state::DirectState;

        let ((member, member_hub), (peer, peer_hub)) = member_and_lower_peer().await;
        let member_admission = SignalAdmission::new(8);
        let peer_admission = SignalAdmission::new(1);
        peer_admission.set_neighbors(&HashSet::from([testing::endpoint_id(8)]));
        let member_router = serve(&member, &member_hub, &member_admission);
        let peer_router = serve(&peer, &peer_hub, &peer_admission);
        let mut member_state = udp_node(&member, &member_hub, &member_admission, &peer).await;
        let mut peer_state = udp_node(&peer, &peer_hub, &peer_admission, &member).await;

        match full_peer {
            FullPeer::NeverProbed => {
                let ensured = offer_pass(&mut peer_state, &peer, Some(member.addr())).await;
                assert_eq!(ensured, Some(probe::Ensured::Nothing), "a full peer probes");
                assert!(
                    !peer_state.direct.contains_key(&member.id()),
                    "a full peer has a record of the new member"
                );
            }
            FullPeer::ProbeFailed => {
                peer_state
                    .direct
                    .insert(member.id(), DirectState::RelayOnly);
                offer_pass(&mut peer_state, &peer, None).await;
            }
        }
        member_state
            .direct
            .insert(peer.id(), DirectState::RelayOnly);
        offer_pass(&mut member_state, &member, None).await;

        let attached: bool =
            until(|| member_hub.has_session(&peer.id()) && peer_hub.has_session(&member.id()))
                .await;
        member_router.shutdown().await.expect("shutdown");
        peer_router.shutdown().await.expect("shutdown");
        member.close().await;
        peer.close().await;
        assert!(attached, "{full_peer:?}: neither end offers a session");
    }

    /// The ALPN of [`Frames`].
    #[cfg(feature = "iroh-test-utils")]
    const FRAME_ALPN: &[u8] = b"habilis-mesh/test-frame/0";

    /// Reports the sender of each frame that arrives.
    #[cfg(feature = "iroh-test-utils")]
    #[derive(Debug, Clone)]
    struct Frames(mpsc::Sender<EndpointId>);

    #[cfg(feature = "iroh-test-utils")]
    impl ProtocolHandler for Frames {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let mut stream = connection.accept_uni().await?;
            let frame = stream
                .read_to_end(16)
                .await
                .map_err(AcceptError::from_err)?;
            assert_eq!(frame, b"frame", "another frame");
            let _ = self.0.send(connection.remote_id()).await;
            connection.closed().await;
            Ok(())
        }
    }

    /// A node whose only paths are the relay and a session, so a UDP punch to it always fails.
    #[cfg(feature = "iroh-test-utils")]
    async fn node_on_relay(key: SecretKey, relay: iroh::RelayUrl) -> (Endpoint, WebRtcHandle) {
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let transport = handle.transport();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::custom([relay]));
        let builder = builder
            .add_custom_transport(transport)
            .path_selector(handle.path_selector());
        let endpoint: Endpoint = builder
            .clear_ip_transports()
            .bind()
            .await
            .expect("bind endpoint with relay");
        (endpoint, handle)
    }

    /// Send 1 frame to `peer` over the session, as soon as `hub` holds it. Gives the connection, which
    /// stays open, and the sessions of `hub` at the attach.
    #[cfg(feature = "iroh-test-utils")]
    async fn frame_at_the_attach(
        endpoint: &Endpoint,
        hub: &WebRtcHandle,
        peer: EndpointId,
    ) -> (
        Connection,
        habilis_network_iroh_webrtc_transport::HeldSessions,
    ) {
        while !hub.has_session(&peer) {
            time::sleep(Duration::from_millis(5)).await;
        }
        let attached = hub.held_sessions();
        let session = habilis_network_iroh_webrtc_transport::custom_addr(peer);
        let address = EndpointAddr::from_parts(peer, [iroh::TransportAddr::Custom(session)]);
        let connection: Connection = endpoint
            .connect(address, FRAME_ALPN)
            .await
            .expect("a dial over the session");
        assert!(
            super::super::payload_path::wait_direct(&connection, Duration::from_secs(12)).await,
            "the frame would ride the relay"
        );
        let mut stream = connection.open_uni().await.expect("a stream");
        stream.write_all(b"frame").await.expect("a frame");
        stream.finish().expect("the end of the frame");
        (connection, attached)
    }

    /// **A new member and a peer with room both offer, and the pair ends with one session.** The relay
    /// is for lookup only, and no UDP path works. The peer has the lower id and the record of the
    /// failed probe, so it offers. The new member has no link to a member, so it offers too. The order
    /// of the 2 offers is a race. Each end sends 1 frame as soon as it holds a session, and both
    /// frames arrive.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_new_member_and_a_peer_with_room_that_both_offer_end_with_one_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async { Box::pin(both_ends_offer()).await },
        );
    }

    #[cfg(feature = "iroh-test-utils")]
    async fn both_ends_offer() {
        use crate::daemon::state::DirectState;

        let (relay, _relay_server) = test_relay::spawn_plain().await.expect("local relay");
        let (mut low, mut high) = (SecretKey::generate(), SecretKey::generate());
        if low.public() > high.public() {
            mem::swap(&mut low, &mut high);
        }
        let (peer, peer_hub) = node_on_relay(low, relay.clone()).await;
        let (member, member_hub) = node_on_relay(high, relay.clone()).await;
        let (peer_id, member_id) = (peer.id(), member.id());
        let (member_admission, peer_admission) = (SignalAdmission::new(8), SignalAdmission::new(8));
        let (frames, mut arrived) = mpsc::channel(4);
        let router = |endpoint: &Endpoint, hub: &WebRtcHandle, admission: &SignalAdmission| {
            let router = Router::builder(endpoint.clone()).accept(NUDGE_ALPN, NudgeAcceptor);
            let router = router.accept(FRAME_ALPN, Frames(frames.clone()));
            let signal = acceptor_of(endpoint, hub, admission);
            router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal).spawn()
        };
        let member_router: Router = router(&member, &member_hub, &member_admission);
        let peer_router: Router = router(&peer, &peer_hub, &peer_admission);
        // Each end announces a UDP address that nobody answers, so the pair does not need the lane.
        let announced = |id: EndpointId| {
            let address = EndpointAddr::new(id).with_relay_url(relay.clone());
            address.with_ip_addr("192.0.2.1:9".parse().expect("a literal address"))
        };
        let mut member_state = udp_node(&member, &member_hub, &member_admission, &peer).await;
        let mut peer_state = udp_node(&peer, &peer_hub, &peer_admission, &member).await;
        for (state, other) in [(&mut member_state, peer_id), (&mut peer_state, member_id)] {
            let bob = testing::nick("bob");
            state.peer_endpoints.insert(bob, announced(other));
            state.direct.insert(other, DirectState::RelayOnly);
        }

        Box::pin(async {
            tokio::join!(
                offer_pass(&mut member_state, &member, None),
                offer_pass(&mut peer_state, &peer, None)
            )
        })
        .await;
        // Both offers run, and neither end has handled the offer of the other: they cross. Only such a
        // run says something about a crossing, and the order is a race, so the run prints it.
        let crossed =
            member_admission.is_offering_to(peer_id) && peer_admission.is_offering_to(member_id);
        eprintln!("the offers crossed: {crossed}");
        let frames_sent = async {
            tokio::join!(
                frame_at_the_attach(&member, &member_hub, peer_id),
                frame_at_the_attach(&peer, &peer_hub, member_id)
            )
        };
        let (from_member, from_peer) = time::timeout(Duration::from_secs(40), frames_sent)
            .await
            .expect("each end holds a session and sends its frame");
        let idle = async {
            while member_admission.in_flight() + peer_admission.in_flight() > 0 {
                time::sleep(Duration::from_millis(25)).await;
            }
        };
        time::timeout(Duration::from_secs(30), idle)
            .await
            .expect("both rounds end");
        for (admission, other) in [(&member_admission, peer_id), (&peer_admission, member_id)] {
            assert!(
                !admission.has_failed_round(&other),
                "a good join left a failed round"
            );
        }
        // A late end of the slower round must not take the session away.
        time::sleep(Duration::from_secs(1)).await;

        let mut senders = HashSet::new();
        for _ in 0..2 {
            let frame = time::timeout(Duration::from_secs(10), arrived.recv()).await;
            senders.extend(frame.expect("a frame was lost"));
        }
        assert_eq!(senders, HashSet::from([member_id, peer_id]), "the senders");
        for (end, hub, other, (connection, attached)) in [
            ("member", &member_hub, peer_id, &from_member),
            ("peer", &peer_hub, member_id, &from_peer),
        ] {
            assert!(hub.has_session(&other), "the {end} lost the session");
            assert_eq!(hub.session_count(), 1, "the sessions of the {end}");
            let held = hub.held_sessions();
            assert_eq!(&held, attached, "the {end} has another session of the pair");
            assert!(
                super::super::payload_path::selected_is_direct(connection),
                "the connection of the {end} left the session"
            );
            connection.close(0u32.into(), b"done");
        }

        member_router.shutdown().await.expect("shutdown");
        peer_router.shutdown().await.expect("shutdown");
        member.close().await;
        peer.close().await;
    }

    /// **A higher id with a link to a member waits for the offer.** The pair is the one of the test
    /// above, and only the link differs: the member can reach the mesh, so it offers nothing.
    #[test]
    fn a_member_with_a_link_and_the_higher_id_waits_for_the_offer() {
        use crate::daemon::state::DirectState;

        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let ((member, member_hub), (peer, _peer_hub)) = member_and_lower_peer().await;
                let admission = SignalAdmission::new(8);
                let mut state = udp_node(&member, &member_hub, &admission, &peer).await;
                state.direct.insert(peer.id(), DirectState::RelayOnly);
                state.linked_endpoints.insert(testing::endpoint_id(8));

                offer_pass(&mut state, &member, None).await;
                assert_eq!(admission.in_flight(), 0, "a member with a link offers");

                // The control: without the link the same pass offers.
                state.linked_endpoints.clear();
                offer_pass(&mut state, &member, None).await;
                assert_eq!(admission.in_flight(), 1, "a member with no link waits");

                admission.close();
                member.close().await;
                peer.close().await;
            },
        );
    }

    /// A new member, and a peer with a lower id than the member.
    async fn member_and_lower_peer() -> ((Endpoint, WebRtcHandle), (Endpoint, WebRtcHandle)) {
        let (member, member_hub) = endpoint().await;
        // The id of our endpoint is random, so many seeds are tried.
        let key: SecretKey = (1u16..=u16::MAX)
            .map(|seed| {
                let mut bytes = [0u8; 32];
                bytes[..2].copy_from_slice(&seed.to_le_bytes());
                SecretKey::from_bytes(&bytes)
            })
            .find(|key| key.public() < member.id())
            .expect("a key below ours");
        let (peer, peer_hub) = endpoint_with(key).await;
        ((member, member_hub), (peer, peer_hub))
    }

    /// The state of a node with UDP that knows `peer` and cannot punch to it.
    async fn udp_node(
        endpoint: &Endpoint,
        hub: &WebRtcHandle,
        admission: &SignalAdmission,
        peer: &Endpoint,
    ) -> state::EventLoopState {
        let mut state = testing::fresh_state();
        state.webrtc = Some(hub.clone());
        state.webrtc_admission = admission.clone();
        state.local_udp_transport = UdpTransport::Present;
        state.relay_transport = PayloadPath::DirectOnly;
        state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
        state.unicast_pool.set_admission(admission.clone());
        // Loopback UDP always works: a cooldown stands for the punch that fails.
        state.unicast_pool.note_dial_failure(peer.id()).await;
        state
            .peer_endpoints
            .insert(testing::nick("bob"), peer.addr());
        state
    }

    /// 1 retry pass of the node, after a probe of `probed` if one is given.
    async fn offer_pass(
        state: &mut state::EventLoopState,
        endpoint: &Endpoint,
        probed: Option<EndpointAddr>,
    ) -> Option<probe::Ensured> {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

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
            endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey,
            max_connections: 16,
            rendezvous_id: testing::endpoint_id(9),
            external_msg_tx: None,
            sink: &sink,
        };
        let ensured =
            probed.map(|address| probe::ensure_direct(state, &context, address.id, &address));
        retry::retry_sessions(state, &context);
        ensured
    }

    /// A session nothing uses is detached once the idle window has passed, and
    /// the pair then waits for a send.
    #[test]
    fn a_session_nothing_uses_is_detached_and_its_pair_waits_for_a_send() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                Box::pin(idle_session_detaches(|id| {
                    EndpointAddr::new(id).with_ip_addr("127.0.0.1:4000".parse().expect("addr"))
                }))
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
                Box::pin(idle_session_detaches(|id| {
                    EndpointAddr::new(id)
                        .with_relay_url("https://relay.invalid".parse().expect("relay url"))
                }))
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

    /// A UDP-capable joiner gives its punch a heal interval before it falls back to offering,
    /// which holds its timer grafts. No try ends that grace.
    #[test]
    fn the_tries_of_an_udp_joiner_arm_no_offer_fallback() {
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

    async fn idle_session_detaches(bob_addr: fn(EndpointId) -> EndpointAddr) {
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
        state
            .peer_endpoints
            .insert(testing::nick("bob"), bob_addr(server.id()));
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
        assert!(
            retry::held_back(
                &state,
                &state.peer_endpoints.values().next().expect("bob").clone()
            ),
            "the pair waits for a send again"
        );

        router.shutdown().await.expect("shutdown");
        client.close().await;
    }

    /// The retry pass offers a session to a cold pair with a UDP path only after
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
                retry::retry_sessions(&mut state, &context);
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    1,
                    "after a send, the pair is offered a session"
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

    /// Only the lower id has a path watcher, so a pair that loses UDP while the higher id sends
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
                use crate::daemon::state::DirectState;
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

                state.path_kinds.insert(bob, PathKind::Udp);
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

                state.path_kinds.insert(bob, PathKind::Relay);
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

    /// The side that offers dials the peer when the session attaches: iroh opens the path of
    /// the session on a connection only from its client side, when a dial names the address.
    #[test]
    fn the_side_that_offers_dials_the_peer_at_the_attach() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                Box::pin(dials_at_the_attach(super::offer::Offer::Rendezvous)).await;
                Box::pin(dials_at_the_attach(super::offer::Offer::Lane)).await;
            },
        );
    }

    /// The offer pass runs for each `PeerInfo` of a peer, and a pair whose path does not open
    /// reads as the relay each time. 1 dial runs for it, not 1 for each pass. A session that
    /// attaches meanwhile still gets its own dial.
    #[test]
    fn the_offer_pass_runs_1_nudge_dial_to_a_peer_at_a_time() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async { Box::pin(one_nudge_dial_at_a_time()).await },
        );
    }

    /// Counts the nudge dials of its endpoint, and holds them while `held` is set.
    #[derive(Debug, Clone)]
    struct HoldNudges {
        // The test reads the count that the endpoint hook writes.
        dials: Arc<AtomicUsize>,
        // The test sets the flag that the endpoint hook reads.
        held: Arc<AtomicBool>,
        // The test frees the dials that the endpoint hook holds.
        release: Arc<Semaphore>,
    }

    impl EndpointHooks for HoldNudges {
        async fn before_connect(
            &self,
            _remote_addr: &EndpointAddr,
            alpn: &[u8],
        ) -> BeforeConnectOutcome {
            if alpn == NUDGE_ALPN {
                self.dials.fetch_add(1, Ordering::SeqCst);
                if self.held.load(Ordering::SeqCst) {
                    drop(self.release.acquire().await.expect("never closed"));
                }
            }
            BeforeConnectOutcome::Accept
        }
    }

    async fn one_nudge_dial_at_a_time() {
        use crate::daemon::state::DirectState;
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

        let (server, server_hub) = endpoint_with_lookup().await;
        let signal = WebRtcSignalAcceptor::new(
            server_hub.clone(),
            server.clone(),
            lookup::address_book(&server),
            server.id(),
            SignalAdmission::new(MAX_CONNECTIONS),
            IceProfile { host_only: true },
        );
        let nudge_builder = Router::builder(server.clone()).accept(NUDGE_ALPN, NudgeAcceptor);
        let router = nudge_builder
            .accept(MESH_WEBRTC_SIGNAL_ALPN, signal)
            .spawn();

        let hook = HoldNudges {
            // The test reads the count that the endpoint hook writes.
            dials: Arc::new(AtomicUsize::new(0)),
            // The test sets the flag that the endpoint hook reads.
            held: Arc::new(AtomicBool::new(false)),
            // The test frees the dials that the endpoint hook holds.
            release: Arc::new(Semaphore::new(0)),
        };
        let key = SecretKey::generate();
        let handle = WebRtcHandle::new(WebRtcTransport::new(key.public()));
        let transport = handle.transport();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled)
            .add_custom_transport(transport);
        let endpoint: Endpoint = builder
            .hooks(hook.clone())
            .bind()
            .await
            .expect("bind loopback endpoint");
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
        state.path_kinds.insert(bob, PathKind::Relay);
        state.unicast_pool.note_dial_failure(bob).await;
        retry::retry_sessions(&mut state, &context);
        assert!(
            until(|| handle.has_session(&bob) && hook.dials.load(Ordering::SeqCst) == 1).await,
            "the session attaches and the side that offered dials"
        );

        // The session is up, and a connection still reads as the relay.
        state.direct.insert(bob, DirectState::Direct);
        state.path_kinds.insert(bob, PathKind::Relay);
        hook.held.store(true, Ordering::SeqCst);
        for _ in 0..5 {
            negotiate_session::negotiate_session(&mut state, &context, bob, server.addr());
        }
        // A fixed wait can only be too short for a 2nd dial to show: it never fails wrongly.
        time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            hook.dials.load(Ordering::SeqCst),
            2,
            "5 passes start 1 dial"
        );

        // A new session while that dial still runs.
        assert!(handle.detach(&bob), "the offerer lets go");
        assert!(server_hub.detach(&endpoint.id()), "the answerer lets go");
        state.webrtc_admission.forget_pace(bob);
        state.direct.insert(bob, DirectState::RelayOnly);
        assert!(
            until(|| {
                negotiate_session::negotiate_session(&mut state, &context, bob, server.addr());
                hook.dials.load(Ordering::SeqCst) == 3
            })
            .await,
            "the attach of the new session dials, whatever still runs"
        );

        // The held dial ends, and the next pass dials again.
        hook.held.store(false, Ordering::SeqCst);
        hook.release.add_permits(16);
        assert!(
            until(|| {
                state.direct.insert(bob, DirectState::Direct);
                negotiate_session::negotiate_session(&mut state, &context, bob, server.addr());
                hook.dials.load(Ordering::SeqCst) > 3
            })
            .await,
            "the peer is free after its dial"
        );

        router.shutdown().await.expect("shutdown");
        server.close().await;
        endpoint.close().await;
    }

    async fn dials_at_the_attach(offer: super::offer::Offer) {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;
        use iroh::endpoint::Connection;
        use iroh::protocol::{AcceptError, ProtocolHandler};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug, Clone)]
        // The test reads the count that the router handler writes.
        struct CountNudges(Arc<AtomicUsize>);
        impl ProtocolHandler for CountNudges {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                connection.closed().await;
                Ok(())
            }
        }

        let (server, server_hub) = endpoint_with_lookup().await;
        // The test reads the count that the router handler writes.
        let nudges = Arc::new(AtomicUsize::new(0));
        let signal = WebRtcSignalAcceptor::new(
            server_hub.clone(),
            server.clone(),
            lookup::address_book(&server),
            server.id(),
            SignalAdmission::new(MAX_CONNECTIONS),
            IceProfile { host_only: true },
        );
        let nudge_builder =
            Router::builder(server.clone()).accept(NUDGE_ALPN, CountNudges(Arc::clone(&nudges)));
        let router = nudge_builder
            .accept(MESH_WEBRTC_SIGNAL_ALPN, signal)
            .spawn();

        let (endpoint, handle) = endpoint_with_lookup().await;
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
            rendezvous_id: server.id(),
            external_msg_tx: None,
            sink: &sink,
        };
        let mut state = testing::fresh_state();
        state.webrtc = Some(handle.clone());
        state.webrtc_ice = IceProfile { host_only: true };
        state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
        let guard = state
            .webrtc_admission
            .try_admit(server.id(), &handle)
            .expect("room");
        super::offer::spawn_offer_round(
            &mut state,
            &context,
            server.addr(),
            handle.clone(),
            super::offer::Admitted {
                guard,
                offer,
                place: super::offer::Place::Member(DialReason::Demand),
            },
        );

        assert!(
            until(|| nudges.load(Ordering::SeqCst) > 0).await,
            "{offer:?}: the side that offered dials the peer"
        );
        router.shutdown().await.expect("shutdown");
        endpoint.close().await;
    }

    /// **A round that is given up after its attach leaves no session behind.** The offer of the peer can take the slot
    /// while our session attaches. The task of our round then ends at its next await, and here that is the wait for the
    /// verdict on UDP, before the session has its unit in the ledger.
    #[test]
    fn a_round_given_up_between_its_attach_and_its_unit_leaves_no_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async { Box::pin(given_up_after_its_attach()).await },
        );
    }

    async fn given_up_after_its_attach() {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

        let (server, server_hub) = endpoint_with_lookup().await;
        let router = serve(&server, &server_hub, &SignalAdmission::new(MAX_CONNECTIONS));
        let (endpoint, handle) = endpoint_with_lookup().await;
        let peer = server.id();
        // The verdict on UDP waits for a dial that nobody answers, so the round stays between its attach and its unit.
        let (prober, _prober_hub) = endpoint_with_lookup().await;
        let nobody: SocketAddr = "192.0.2.1:9".parse().expect("a literal address");
        let unreachable = EndpointAddr::new(peer).with_ip_addr(nobody);
        lookup::add_peer_addr(&lookup::address_book(&prober), unreachable);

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
        let mut state = testing::fresh_state();
        state.webrtc = Some(handle.clone());
        state.webrtc_ice = IceProfile { host_only: true };
        state.unicast_pool = transport::UnicastPool::new(prober.clone(), false);
        let admission = state.webrtc_admission.clone();
        let guard = admission.try_admit_offer(peer, &handle).expect("room");
        let round = super::offer::Admitted {
            guard,
            offer: super::offer::Offer::UdpRace,
            place: super::offer::Place::Member(DialReason::Demand),
        };
        super::offer::spawn_offer_round(&mut state, &context, server.addr(), handle.clone(), round);
        assert!(until(|| handle.has_session(&peer)).await, "no session");
        assert_eq!(admission.ledger().units, 0, "the round has its unit");

        assert!(admission.preempt_offer(peer), "the round holds its slot");

        assert!(
            until(|| !handle.has_session(&peer)).await,
            "a session with no unit stays"
        );
        assert_eq!(admission.ledger().units, 0, "a unit with no session");
        let next = admission.try_admit_open(peer, &handle);
        assert!(next.is_ok(), "the next round of the peer waits: {next:?}");

        router.shutdown().await.expect("shutdown");
        endpoint.close().await;
        prober.close().await;
    }

    /// **A graft that this node asks for opens the session of a lane peer.** In a mesh where every
    /// pair needs the lane and nothing is sent, no frame is held. The graft of a member is the
    /// reason for its session: without it the pair stays `Pending` for ever and no member links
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
        reached: Mutex<Option<oneshot::Sender<()>>>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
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

                let (server, server_hub) = endpoint().await;
                let (client, handle) = endpoint().await;
                let server_admission = SignalAdmission::new(8);
                let (reached_sender, reached) = oneshot::channel();
                let (release_sender, release) = oneshot::channel();
                let gated: GatedSignal = GatedSignal {
                    reached: Mutex::new(Some(reached_sender)),
                    release: Mutex::new(Some(release)),
                    inner: WebRtcSignalAcceptor::new(
                        server_hub.clone(),
                        server.clone(),
                        lookup::address_book(&server),
                        server.id(),
                        server_admission.clone(),
                        IceProfile { host_only: true },
                    )
                    .deadlines(quick()),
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

                let grafted: bool =
                    probe::ensure_direct(&mut state, &context, server.id(), &server.addr())
                        == probe::Ensured::Graft;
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
        use crate::daemon::state::DirectState;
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
            state.path_kinds.insert(server.id(), PathKind::Multihop);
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

    /// A session carries the pair whatever one connection reads: a connection opened before the
    /// attach reads `Relay` until a path event moves it. With a session attached the proof stands:
    /// no demotion, no offer.
    #[test]
    fn a_pair_with_a_session_keeps_its_proof_when_a_connection_reads_as_relay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::daemon::state::DirectState;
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
                state.path_kinds.insert(bob, PathKind::Relay);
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
                state.path_kinds.insert(bob, PathKind::Relay);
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
    /// detaches it, on the fast ticker: a relay reading keeps it, a UDP reading drops it.
    #[test]
    fn a_session_is_detached_once_udp_is_selected_again() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::daemon::state::DirectState;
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
                state.path_kinds.insert(bob, PathKind::Relay);
                // The server serves no unicast ALPN: a cooldown stands for the failed dial that keeps UDP
                // from winning the race, without the WARN of a refused ALPN.
                state.unicast_pool.note_dial_failure(bob).await;
                retry::retry_sessions(&mut state, &context);
                assert!(
                    until(|| handle.has_session(&bob) && server_hub.has_session(&endpoint.id()))
                        .await,
                    "the session attaches"
                );

                state.path_kinds.insert(bob, PathKind::Relay);
                session_policy::detach_sessions_under_udp(&mut state, &context);
                assert!(
                    handle.has_session(&bob),
                    "the pair still reads as the relay"
                );

                state.path_kinds.insert(bob, PathKind::Udp);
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

    /// **A pass paces the lane offers.** Six lane members, none linked: the pass offers a session
    /// to `LANE_OFFERS_IN_FLIGHT` of them. The others are not touched: no `Pending` mark, so the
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
                let touched: usize = members
                    .iter()
                    .filter(|id| state.direct.contains_key(*id))
                    .count();
                assert_eq!(
                    touched, LANE_OFFERS_IN_FLIGHT,
                    "the members left out have no mark"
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
                let touched = |node: &state::EventLoopState| {
                    let direct = &node.direct;
                    members.iter().filter(|id| direct.contains_key(*id)).count()
                };
                assert_eq!(touched(&state), LANE_OFFERS_IN_FLIGHT, "the first pass");

                probe::top_up_lane_offers(&mut state, &context).await;
                assert_eq!(
                    touched(&state),
                    LANE_OFFERS_IN_FLIGHT,
                    "the budget is spent: the top-up offers nothing"
                );

                // One round ends: its slot is free.
                let offered: EndpointId = *members
                    .iter()
                    .find(|id| state.direct.contains_key(*id))
                    .expect("an offered member");
                assert!(
                    state.webrtc_admission.preempt_offer(offered),
                    "a round to end"
                );
                // Its wait is longer than a stall of the machine.
                let admission = &state.webrtc_admission;
                admission.wait_longest_since(offered, clock::Instant::now());
                probe::top_up_lane_offers(&mut state, &context).await;
                assert_eq!(
                    touched(&state),
                    LANE_OFFERS_IN_FLIGHT + 1,
                    "one more member is offered"
                );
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

    /// **A free place goes to a member whose offer can go out.** The offer to a member that waits is refused, so a pass
    /// that picks it gives the place to nobody. 200 members wait here, and 1 does not.
    #[test]
    fn no_place_goes_to_a_member_that_waits_while_another_is_ready() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;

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
                    rendezvous_id: testing::endpoint_id(250),
                    external_msg_tx: None,
                    sink: &sink,
                };
                let mut state = testing::fresh_state();
                state.webrtc = Some(handle);
                state.local_udp_transport = UdpTransport::Present;
                state.relay_transport = PayloadPath::DirectOnly;
                state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
                let ready = testing::endpoint_id(201);
                let waiting: Vec<EndpointId> = (1..=200).map(testing::endpoint_id).collect();
                for id in &waiting {
                    let admission = &state.webrtc_admission;
                    admission.wait_longest_since(*id, clock::Instant::now());
                }
                let members: Vec<&EndpointId> = waiting.iter().chain([&ready]).collect();
                for id in members {
                    let address = EndpointAddr::new(*id)
                        .with_relay_url("https://relay.invalid".parse().expect("relay url"));
                    let name = testing::nick(&format!("m{}", id.fmt_short()));
                    state.peer_endpoints.insert(name, address);
                }

                probe::top_up_lane_offers(&mut state, &context).await;

                assert!(
                    state.webrtc_admission.holds_round(ready),
                    "the member that is ready got no offer"
                );
                assert_eq!(
                    state.webrtc_admission.in_flight(),
                    1,
                    "the offers that went out"
                );

                state.webrtc_admission.close();
                endpoint.close().await;
            },
        );
    }

    /// Why the other members of a pass get no offer now.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum NotNow {
        /// The member evicted this node lately.
        EvictedUs,
        /// The node is full, and nothing was sent to the member.
        Full,
        /// The member is served by a multihop route.
        Pinned,
    }

    /// The passes that hand out the places of the offers.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum OfferPass {
        TopUp,
        RetryDirect,
        RetrySessions,
    }

    /// **A free place goes to a member that gets an offer now.** 200 members get none, each for the same reason, and 1
    /// is ready. A pass that picks 1 of the 200 makes no offer at all.
    #[test]
    fn each_pass_gives_a_place_to_the_member_that_gets_an_offer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut given_away = Vec::new();
                for reason in [NotNow::EvictedUs, NotNow::Full, NotNow::Pinned] {
                    for pass in [
                        OfferPass::TopUp,
                        OfferPass::RetryDirect,
                        OfferPass::RetrySessions,
                    ] {
                        if !Box::pin(ready_member_gets_the_offer(reason, pass)).await {
                            given_away.push((pass, reason));
                        }
                    }
                }
                assert_eq!(given_away, vec![], "the ready member got no offer");
            },
        );
    }

    /// 1 thing that can stop the offer to a member that is ready but for it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Stop {
        Nothing,
        EvictedUs,
        RefusedUs,
        RoundsPaced,
        RoundHeld,
        Pinned,
        NodeFull,
    }

    /// **Each reason alone stops the offer.** The first row is the same member with none of them.
    #[test]
    fn each_reason_alone_makes_a_member_not_ready() {
        use super::session_policy::PassWant;

        let _guard = ::habilis_network_test_tracing::init();
        let (local, peer) = (testing::endpoint_id(1), testing::endpoint_id(7));
        let pair = EndpointAddr::new(peer)
            .with_relay_url("https://relay.invalid".parse().expect("relay url"));
        for (stop, ready) in [
            (Stop::Nothing, true),
            (Stop::EvictedUs, false),
            (Stop::RefusedUs, false),
            (Stop::RoundsPaced, false),
            (Stop::RoundHeld, false),
            (Stop::Pinned, false),
            (Stop::NodeFull, false),
        ] {
            let mut state = testing::fresh_state();
            state.local_udp_transport = UdpTransport::Present;
            state.relay_transport = PayloadPath::DirectOnly;
            state.webrtc_admission = SignalAdmission::new(2);
            let handle = WebRtcHandle::new(WebRtcTransport::new(local));
            let holders = HashSet::from([testing::endpoint_id(8), testing::endpoint_id(9)]);
            let admission = &state.webrtc_admission;
            let mut round = None;
            match stop {
                Stop::Nothing => {}
                Stop::EvictedUs => admission.note_evicted(peer),
                Stop::RefusedUs => admission.note_refused(peer),
                Stop::RoundsPaced => admission.wait_longest_since(peer, clock::Instant::now()),
                Stop::RoundHeld => {
                    let admitted = admission.try_admit_open(peer, &handle);
                    round = Some(admitted.expect("a round"));
                }
                Stop::Pinned => {
                    admission.set_neighbors(&holders);
                    admission.plan_dial(peer, true, DialReason::Demand);
                    admission.set_neighbors(&HashSet::new());
                }
                Stop::NodeFull => admission.set_neighbors(&holders),
            }
            assert_eq!(
                negotiate_session::offers_now(&state, local, &pair, PassWant::Marked),
                ready,
                "{stop:?}"
            );
            drop(round);
        }
    }

    /// Whether `pass` offers to the 1 member that is ready, with 200 others that get no offer for `reason`.
    async fn ready_member_gets_the_offer(reason: NotNow, pass: OfferPass) -> bool {
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;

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
            rendezvous_id: testing::endpoint_id(250),
            external_msg_tx: None,
            sink: &sink,
        };
        let mut state = testing::fresh_state();
        state.webrtc = Some(handle);
        state.local_udp_transport = UdpTransport::Present;
        state.relay_transport = PayloadPath::DirectOnly;
        state.unicast_pool = transport::UnicastPool::new(endpoint.clone(), false);
        if reason != NotNow::EvictedUs {
            state.webrtc_admission = SignalAdmission::new(1);
            let holder = HashSet::from([testing::endpoint_id(249)]);
            state.webrtc_admission.set_neighbors(&holder);
        }
        let ready = testing::endpoint_id(201);
        for number in 1..=201 {
            let id = testing::endpoint_id(number);
            let address = EndpointAddr::new(id)
                .with_relay_url("https://relay.invalid".parse().expect("relay url"));
            let name = testing::nick(&format!("m{}", id.fmt_short()));
            state.peer_endpoints.insert(name, address);
            // The probe passes mark the want of a member themselves, so the ready one needs no send where a unit is free.
            let marked = reason == NotNow::EvictedUs && pass != OfferPass::RetrySessions;
            if reason == NotNow::Pinned || (id == ready && !marked) {
                state.want_lane_session(id, clock::Instant::now());
            }
            match reason {
                _ if id == ready => {}
                NotNow::EvictedUs => state.webrtc_admission.note_evicted(id),
                NotNow::Pinned => {
                    let admission = &state.webrtc_admission;
                    admission.plan_dial(id, true, DialReason::Demand);
                }
                NotNow::Full => {}
            }
        }

        match pass {
            OfferPass::TopUp => probe::top_up_lane_offers(&mut state, &context).await,
            OfferPass::RetryDirect => probe::retry_direct(&mut state, &context, false).await,
            OfferPass::RetrySessions => retry::retry_sessions(&mut state, &context),
        }

        let offered = state.webrtc_admission.holds_round(ready);
        state.webrtc_admission.close();
        endpoint.close().await;
        offered
    }

    /// A round that failed frees its slot, and the top-up must not spend it on the same peer: an
    /// offer that fails at once is then made again at once, without end. The alive tick retries.
    #[test]
    fn the_top_up_does_not_offer_again_to_the_peer_whose_round_failed() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::daemon::state::DirectState;
                use crate::protocol::MeshId;
                use crate::protocol::identity::Identity;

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
                let bob = testing::endpoint_id(1);
                let address = EndpointAddr::new(bob)
                    .with_relay_url("https://relay.invalid".parse().expect("relay url"));
                state.peer_endpoints.insert(testing::nick("bob"), address);
                state.direct.insert(bob, DirectState::RelayOnly);

                probe::retry_direct(&mut state, &context, false).await;
                assert_eq!(state.webrtc_admission.in_flight(), 1, "the first offer");

                state.webrtc_admission.note_round_failed(bob);
                assert!(state.webrtc_admission.preempt_offer(bob), "a round to end");
                probe::top_up_lane_offers(&mut state, &context).await;
                assert_eq!(state.webrtc_admission.in_flight(), 0, "no offer at once");

                time::sleep(Duration::from_millis(1100)).await;
                probe::retry_direct(&mut state, &context, false).await;
                assert_eq!(state.webrtc_admission.in_flight(), 1, "the wait ends");

                state.webrtc_admission.close();
                endpoint.close().await;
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

    /// **The answering side reports the attach.** A frame parked on the higher id of a crossed pair
    /// is flushed when the session attaches, although the node answered and did not offer: the
    /// answerer tells the event loop, through the table, which flushes what is held for the peer.
    #[test]
    fn the_answering_side_reports_the_attach_to_the_event_loop() {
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
                    outcome.direct && outcome.answered,
                    "the answering side reports a direct, answered attach"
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
        use crate::transport::probe::DirectOutcome;

        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(7);
        let now = clock::Instant::now();
        let mut state = testing::fresh_state();
        let answered = DirectOutcome {
            peer,
            direct: true,
            answered: true,
            running: None,
            round: None,
        };
        let offered = DirectOutcome {
            answered: false,
            running: None,
            ..answered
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
                let offer = lower_admission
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

                // No task holds this round, so the shutdown cannot abort it.
                drop(offer);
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
            "a UDP-capable node grafts on its timer until it falls back"
        );
        state.rendezvous_flags.insert(RendezvousFlag::OfferFallback);
        assert!(
            !rendezvous::rendezvous_graftable(&state),
            "the rendezvous is not graftable while the fallback holds"
        );
    }

    /// The signal acceptor of `endpoint`, with the deadlines of the product and host candidates only.
    fn acceptor_of(
        endpoint: &Endpoint,
        hub: &WebRtcHandle,
        admission: &SignalAdmission,
    ) -> WebRtcSignalAcceptor {
        let book = lookup::address_book(endpoint);
        let local = endpoint.id();
        let ice = IceProfile { host_only: true };
        let (hub, admission) = (hub.clone(), admission.clone());
        WebRtcSignalAcceptor::new(hub, endpoint.clone(), book, local, admission, ice)
    }

    /// **An offer ends no session that is newer than the offer.** The offer of the higher id arrives, the lower id is slow
    /// to handle it, and in the meantime the offer of the lower id makes the session of both. The higher id gives its
    /// offer up; the news of that can be lost.
    #[test]
    fn an_offer_that_was_given_up_and_is_handled_late_ends_no_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                for closes in [true, false] {
                    let (first, second) = (endpoint().await, endpoint().await);
                    let ((lower, lower_hub), (higher, higher_hub)) = if first.0.id() < second.0.id()
                    {
                        (first, second)
                    } else {
                        (second, first)
                    };
                    let lower_table = SignalAdmission::new(MAX_CONNECTIONS);
                    let higher_table = SignalAdmission::new(MAX_CONNECTIONS);
                    let slow = acceptor_of(&lower, &lower_hub, &lower_table)
                        .handling_delay(Duration::from_secs(3));
                    let lower_router: Router = Router::builder(lower.clone())
                        .accept(NUDGE_ALPN, NudgeAcceptor)
                        .accept(MESH_WEBRTC_SIGNAL_ALPN, slow)
                        .spawn();
                    let higher_router = serve(&higher, &higher_hub, &higher_table);
                    let offer = higher
                        .connect(lower.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                        .await
                        .expect("the offer of the higher id arrives");

                    Box::pin(open_session(
                        &lower,
                        &lookup::address_book(&lower),
                        higher.addr(),
                        &lower_hub,
                        &lower_table,
                        IceProfile { host_only: true },
                    ))
                    .await
                    .expect("the open of the lower id");
                    if closes {
                        offer.close(0u32.into(), b"");
                    }

                    time::sleep(Duration::from_secs(4)).await;
                    let at_lower = lower_hub.has_session(&higher.id());
                    let at_higher = higher_hub.has_session(&lower.id());
                    assert!(
                        at_lower && at_higher,
                        "the late offer ended the session (closes: {closes}): lower {at_lower}, higher {at_higher}"
                    );
                    lower_router.shutdown().await.expect("shutdown");
                    higher_router.shutdown().await.expect("shutdown");
                }
            },
        );
    }

    /// An acceptor that says when an offer arrives.
    #[derive(Debug, Clone)]
    struct CountsArrivals {
        // Arc: the router and the test read one count.
        arrived: Arc<AtomicUsize>,
        acceptor: WebRtcSignalAcceptor,
    }

    impl ProtocolHandler for CountsArrivals {
        async fn on_accepting(&self, accepting: Accepting) -> Result<Connection, AcceptError> {
            self.arrived.fetch_add(1, Ordering::Relaxed);
            self.acceptor.on_accepting(accepting).await
        }

        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            self.acceptor.accept(connection).await
        }
    }

    /// Two real offers cross, and the lower id handles the offer of the higher id after its own
    /// offer made the session of both. The late offer ends no session. It takes 7 s or more of real
    /// time.
    #[test]
    fn a_crossed_offer_that_the_lower_id_handles_late_ends_no_session() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (first, second) = (endpoint().await, endpoint().await);
                let ((lower, lower_hub), (higher, higher_hub)) = if first.0.id() < second.0.id() {
                    (first, second)
                } else {
                    (second, first)
                };
                let lower_table = SignalAdmission::new(MAX_CONNECTIONS);
                let higher_table = SignalAdmission::new(MAX_CONNECTIONS);
                let lower_book = lookup::address_book(&lower);
                let higher_book = lookup::address_book(&higher);
                let ice = IceProfile { host_only: true };
                // Arc: the router and the test read one count.
                let arrived = Arc::new(AtomicUsize::new(0));
                let slow = CountsArrivals {
                    arrived: Arc::clone(&arrived),
                    acceptor: acceptor_of(&lower, &lower_hub, &lower_table)
                        .handling_delay(Duration::from_secs(3)),
                };
                let lower_router: Router = Router::builder(lower.clone())
                    .accept(NUDGE_ALPN, NudgeAcceptor)
                    .accept(MESH_WEBRTC_SIGNAL_ALPN, slow)
                    .spawn();
                let higher_router = serve(&higher, &higher_hub, &higher_table);
                let lower_opens = async {
                    let has_arrived = until(|| arrived.load(Ordering::Relaxed) > 0).await;
                    assert!(has_arrived, "the offer of the higher id did not arrive");
                    let peer = higher.addr();
                    open_session(&lower, &lower_book, peer, &lower_hub, &lower_table, ice).await
                };
                let peer = lower.addr();
                let (one, two) = tokio::join!(
                    Box::pin(lower_opens),
                    Box::pin(open_session(
                        &higher,
                        &higher_book,
                        peer,
                        &higher_hub,
                        &higher_table,
                        ice
                    )),
                );
                one.expect("the open of the lower id");
                two.expect("the open of the higher id");
                assert!(lower_hub.has_session(&higher.id()), "no session was made");

                time::sleep(Duration::from_secs(4)).await;
                let at_lower = lower_hub.has_session(&higher.id());
                let at_higher = higher_hub.has_session(&lower.id());
                assert!(
                    at_lower && at_higher,
                    "the late offer ended the session: lower {at_lower}, higher {at_higher}"
                );
                lower_router.shutdown().await.expect("shutdown");
                higher_router.shutdown().await.expect("shutdown");
            },
        );
    }

    /// An answerer that closes the first `refusals` offers with `code`, and gives each later one to `acceptor`.
    #[derive(Debug, Clone)]
    struct RefusesFirst {
        refusals: usize,
        code: u32,
        // Arc: the router and the test read one count.
        offers: Arc<AtomicUsize>,
        acceptor: WebRtcSignalAcceptor,
    }

    impl ProtocolHandler for RefusesFirst {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            if self.offers.fetch_add(1, Ordering::Relaxed) < self.refusals {
                connection.close(self.code.into(), b"refused by the test");
                return Ok(());
            }
            self.acceptor.accept(connection).await
        }
    }

    /// Open a session with a node that closes the first `refusals` offers with `code`. The result, and how many offers
    /// the node got.
    async fn open_after_refusals(
        refusals: usize,
        code: u32,
        round: Duration,
    ) -> (Result<(), EndpointError>, usize) {
        let (server, server_hub) = endpoint().await;
        let (client, client_hub) = endpoint().await;
        let ice = IceProfile { host_only: true };
        let handler = RefusesFirst {
            refusals,
            code,
            // Arc: the router and the test read one count.
            offers: Arc::new(AtomicUsize::new(0)),
            acceptor: acceptor_of(&server, &server_hub, &SignalAdmission::new(MAX_CONNECTIONS)),
        };
        let offers = Arc::clone(&handler.offers);
        let router: Router = Router::builder(server.clone())
            .accept(NUDGE_ALPN, NudgeAcceptor)
            .accept(MESH_WEBRTC_SIGNAL_ALPN, handler)
            .spawn();
        let deadlines = SignalDeadlines {
            exchange: Duration::from_millis(400),
            round,
        };
        let opened = Box::pin(open_session::open_session_within(
            &client,
            &lookup::address_book(&client),
            server.addr(),
            &client_hub,
            &SignalAdmission::new(MAX_CONNECTIONS),
            ice,
            deadlines,
        ))
        .await;
        router.shutdown().await.expect("shutdown");
        client.close().await;
        (opened, offers.load(Ordering::Relaxed))
    }

    /// **A node that gave way does not wait for ever for the offer that won.** The peer says that its own offer runs, and
    /// that offer never comes: after the wait of one exchange this node offers again, and has the session.
    #[test]
    fn a_node_that_gave_way_offers_again_when_the_winning_offer_dies() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (opened, offers) =
                    open_after_refusals(1, close_code::SIGNAL_CROSSED, Duration::from_secs(20))
                        .await;
                opened.expect("the second offer is answered");
                assert_eq!(offers, 2, "1 offer that gave way, and 1 new one");
            },
        );
    }

    /// A peer that says each time that its own offer runs, and never sends one, costs one offer for each wait, and the
    /// call ends with an error at the deadline of the round.
    #[test]
    fn a_node_that_gives_way_each_time_stops_at_the_deadline() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (opened, offers) = open_after_refusals(
                    usize::MAX,
                    close_code::SIGNAL_CROSSED,
                    Duration::from_secs(1),
                )
                .await;
                let error = format!("{:?}", opened.expect_err("no session was made"));
                assert!(
                    error.contains("no webrtc session with"),
                    "the call ended before its deadline: {error}"
                );
                assert!((1..=3).contains(&offers), "{offers} offers in 1 s");
            },
        );
    }

    /// A close code that this node does not know, and the one that a node of 0.12 closes a crossed offer with, end the
    /// call as a failed offer: 1 offer and an error at once, and no wait for an offer of the peer.
    #[test]
    fn a_refusal_that_does_not_say_crossed_ends_the_call() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                for code in [close_code::SIGNAL_FAILED, 9_999] {
                    let (opened, offers) =
                        open_after_refusals(1, code, Duration::from_secs(20)).await;
                    let error = opened.expect_err("the offer was refused");
                    assert!(
                        matches!(error, EndpointError::Internal(_)),
                        "code {code}: {error:?}"
                    );
                    assert_eq!(offers, 1, "code {code}");
                }
            },
        );
    }

    /// **2 nodes that open a session with each other at one time both have one.** The offer of the lower id wins, and the
    /// node that gives its offer up takes the session of the other one.
    #[test]
    fn two_nodes_that_open_a_session_with_each_other_at_one_time_have_one() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (first, first_hub) = endpoint().await;
                let (second, second_hub) = endpoint().await;
                let first_table = SignalAdmission::new(MAX_CONNECTIONS);
                let second_table = SignalAdmission::new(MAX_CONNECTIONS);
                let first_router = serve(&first, &first_hub, &first_table);
                let second_router = serve(&second, &second_hub, &second_table);
                let first_book = lookup::address_book(&first);
                let second_book = lookup::address_book(&second);
                let ice = IceProfile { host_only: true };

                for round in 0..10 {
                    let (one, two) = tokio::join!(
                        Box::pin(open_session(
                            &first,
                            &first_book,
                            second.addr(),
                            &first_hub,
                            &first_table,
                            ice,
                        )),
                        Box::pin(open_session(
                            &second,
                            &second_book,
                            first.addr(),
                            &second_hub,
                            &second_table,
                            ice,
                        )),
                    );
                    one.expect("the first dial");
                    two.expect("the second dial");
                    time::sleep(Duration::from_secs(1)).await;
                    let at_first = first_hub.has_session(&second.id());
                    let at_second = second_hub.has_session(&first.id());
                    assert!(
                        at_first && at_second,
                        "round {round}: first {at_first}, second {at_second}"
                    );
                    let _ = first_hub.detach(&second.id());
                    let _ = second_hub.detach(&first.id());
                    time::sleep(Duration::from_millis(200)).await;
                }

                first_router.shutdown().await.expect("shutdown");
                second_router.shutdown().await.expect("shutdown");
                first.close().await;
                second.close().await;
            },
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
        let signal: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
            handle.clone(),
            endpoint.clone(),
            lookup::address_book(&endpoint),
            endpoint.id(),
            admission.clone(),
            // Host candidates only: these tests must not touch STUN.
            IceProfile { host_only: true },
        );
        let signal = signal.deadlines(quick());
        let router = Router::builder(endpoint.clone());
        let router = router.accept(NUDGE_ALPN, NudgeAcceptor);
        let router = router.accept(MESH_WEBRTC_SIGNAL_ALPN, signal);
        let router: Router = router.accept(transport::UNICAST_ALPN, HoldUnicast).spawn();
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
            until(|| admission.in_flight() == 0 && handle.has_session(&peer)).await,
            "answerer must finish registering the session for {peer}"
        );
    }

    /// Path selector for tests that verify a bare-id dial actually rides the attached `WebRTC`
    /// session rather than falling back to the cached loopback UDP path from signaling.
    #[derive(Debug)]
    struct PreferWebRtc;

    impl PathSelector for PreferWebRtc {
        fn select(&self, context: &PathSelectionContext<'_>) -> PathSelection {
            let mut selection = PathSelection::none();
            let mut fallback = None;
            for path in context.paths() {
                if matches!(
                    path.network_path().remote(),
                    Addr::Custom(address) if address.id() == WEBRTC_TRANSPORT_ID
                ) {
                    selection.set(&path);
                    return selection;
                }
                if fallback.is_none() {
                    fallback = Some(path);
                }
            }
            if let Some(path) = fallback {
                selection.set(&path);
            }
            selection
        }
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
                use std::sync::Arc;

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

                let offerer_key = SecretKey::generate();
                let offerer_hub = WebRtcHandle::new(WebRtcTransport::new(offerer_key.public()));
                let offerer_transport = offerer_hub.transport();
                // Shared across every connection path selection callback inside iroh's endpoint.
                let selector = Arc::new(PreferWebRtc);
                let offerer_builder = Endpoint::builder(presets::Minimal)
                    .secret_key(offerer_key)
                    .relay_mode(RelayMode::Disabled);
                let offerer_builder = offerer_builder
                    .add_custom_transport(offerer_transport)
                    .path_selector(selector);
                let offerer: Endpoint = offerer_builder.bind().await.expect("bind offerer");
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
                // The product does the same after each session: iroh does not read the address book for a dial by
                // id while the signal connection still counts as open.
                nudge_acceptor::nudge_session(&offerer, server.id()).await;
                let target = EndpointAddr::new(server.id());
                let session_connection: Connection = offerer
                    .connect(target, transport::UNICAST_ALPN)
                    .await
                    .expect("bare-id dial over attached extra session");
                let deadline = time::Instant::now() + Duration::from_secs(2);
                while probe::selected_kind(&session_connection) != Some(PathKind::WebRtc)
                    && time::Instant::now() < deadline
                {
                    time::sleep(Duration::from_millis(20)).await;
                }
                let selected_path = probe::selected_kind(&session_connection);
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
                    Some(PathKind::WebRtc),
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
