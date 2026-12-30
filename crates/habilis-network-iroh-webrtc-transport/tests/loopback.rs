//! Two endpoints that carry a `WebRTC` session over loopback.

use std::time::{Duration, Instant};

use habilis_network_iroh_webrtc_transport::{
    AttachError, IceConfig, WEBRTC_TRANSPORT_ID, WebRtcTransport, answer_with, custom_addr,
    offer_with,
};
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointAddr, SecretKey, TransportAddr};

use tokio::{io, time};
const ECHO_ALPN: &[u8] = b"habilis-network-webrtc/test-echo/0";
const JSEP_DEADLINE: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
struct Echo;

impl ProtocolHandler for Echo {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let (mut send, mut recv) = connection.accept_bi().await?;
        io::copy(&mut recv, &mut send).await?;
        send.finish()?;
        connection.closed().await;
        Ok(())
    }
}

#[test]
fn quic_echo_over_webrtc() -> anyhow::Result<()> {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let key_client = SecretKey::generate();
        let key_server = SecretKey::generate();
        let id_client = key_client.public();
        let id_server = key_server.public();
        let transport_client = WebRtcTransport::new(id_client);
        let transport_server = WebRtcTransport::new(id_server);
        // JSEP with the envelopes handed over in memory (the carrier is the
        // caller's concern by design).
        let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (pending_answer, answer_env) =
            answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
        assert_eq!(
            offer_env.claimed_endpoint()?,
            id_client,
            "the offer is claimed by the client endpoint"
        );
        assert_eq!(
            answer_env.claimed_endpoint()?,
            id_server,
            "the answer is claimed by the server endpoint"
        );
        let (client_session, server_session) = tokio::join!(
            pending_offer.complete(&answer_env, JSEP_DEADLINE),
            pending_answer.complete(JSEP_DEADLINE),
        );
        transport_client.attach(id_server, client_session?)?;
        transport_server.attach(id_client, server_session?)?;
        assert!(
            transport_client.has_session(&id_server),
            "the client has a session with the server"
        );
        assert!(
            transport_server.has_session(&id_client),
            "the server has a session with the client"
        );

        let endpoint_server = Endpoint::builder(transport_server.preset())
            .secret_key(key_server)
            .bind()
            .await?;
        let router = Router::builder(endpoint_server)
            .accept(ECHO_ALPN, Echo)
            .spawn();

        let endpoint_client = Endpoint::builder(transport_client.preset())
            .secret_key(key_client)
            .bind()
            .await?;

        let server_addr =
            EndpointAddr::from_parts(id_server, [TransportAddr::Custom(custom_addr(id_server))]);
        let connection = endpoint_client.connect(server_addr, ECHO_ALPN).await?;

        // The only transport is WebRTC, but assert the selected path anyway so
        // a future regression can't silently reroute.
        let paths = connection.paths();
        let on_webrtc = paths.iter().any(|path| {
            let remote = path.remote_addr();
            matches!(remote, TransportAddr::Custom(address) if address.id() == WEBRTC_TRANSPORT_ID)
        });
        assert!(on_webrtc, "no WebRTC path on the connection: {paths:?}");

        let (mut send, mut recv) = connection.open_bi().await?;
        send.write_all(b"hello over webrtc").await?;
        send.finish()?;
        let echoed = recv.read_to_end(64).await?;
        assert_eq!(
            echoed, b"hello over webrtc",
            "the echo returns the hello bytes over webrtc"
        );

        connection.close(0u32.into(), b"done");
        router.shutdown().await?;
        endpoint_client.close().await;

        Ok(())
    })
}

/// A detach must reach the far side at once. Aborting the driver sent
/// nothing, so the far side held a dead session, and one of its direct-peer
/// slots, until ICE consent timed out.
#[test]
fn a_detach_ends_the_far_sides_session_too() -> anyhow::Result<()> {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let id_client = SecretKey::generate().public();
        let id_server = SecretKey::generate().public();
        let transport_client = WebRtcTransport::new(id_client);
        let transport_server = WebRtcTransport::new(id_server);

        let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (pending_answer, answer_env) =
            answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
        let (client_session, server_session) = tokio::join!(
            pending_offer.complete(&answer_env, JSEP_DEADLINE),
            pending_answer.complete(JSEP_DEADLINE),
        );
        transport_client.attach(id_server, client_session?)?;
        transport_server.attach(id_client, server_session?)?;

        assert!(
            transport_client.detach(&id_server),
            "a detach ends the far side's session too"
        );
        let started = Instant::now();
        while transport_server.has_session(&id_client) {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the far side still holds the session"
            );
            time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    })
}

/// A session that carries nothing hears the detach of the far side as soon as a busy one.
#[test]
fn a_detach_ends_a_quiet_session_of_the_far_side_too() -> anyhow::Result<()> {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let id_client = SecretKey::generate().public();
        let id_server = SecretKey::generate().public();
        let transport_client = WebRtcTransport::new(id_client);
        let transport_server = WebRtcTransport::new(id_server);

        let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (pending_answer, answer_env) =
            answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
        let (client_session, server_session) = tokio::join!(
            pending_offer.complete(&answer_env, JSEP_DEADLINE),
            pending_answer.complete(JSEP_DEADLINE),
        );
        transport_client.attach(id_server, client_session?)?;
        transport_server.attach(id_client, server_session?)?;
        // Every packet of the handshake is answered by then.
        time::sleep(Duration::from_secs(1)).await;

        assert!(
            transport_client.detach(&id_server),
            "the client had a session"
        );
        let started = Instant::now();
        while transport_server.has_session(&id_client) {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the far side still holds the quiet session"
            );
            time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    })
}

/// The far side of a refused attach is open already. It hears at once that no session comes.
#[test]
fn a_refused_attach_ends_the_session_of_the_far_side() -> anyhow::Result<()> {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let id_client = SecretKey::generate().public();
        let id_server = SecretKey::generate().public();
        let transport_server = WebRtcTransport::new(id_server);
        let mut clients = Vec::new();
        for refused in [false, true] {
            let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
            let (pending_answer, answer_env) =
                answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
            let (client_session, server_session) = tokio::join!(
                pending_offer.complete(&answer_env, JSEP_DEADLINE),
                pending_answer.complete(JSEP_DEADLINE),
            );
            // A new transport of the same id, as after a restart of the client.
            let transport_client = WebRtcTransport::new(id_client);
            transport_client.attach(id_server, client_session?)?;
            let attached = transport_server.attach(id_client, server_session?);
            let refusal = refused.then_some(AttachError::AlreadyAttached(id_client));
            assert_eq!(attached.err(), refusal, "the server holds 1 session");
            clients.push(transport_client);
        }

        let started = Instant::now();
        while clients[1].has_session(&id_server) {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the far side of the refused session still holds it"
            );
            time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            clients[0].has_session(&id_server) && transport_server.has_session(&id_client),
            "the session that was there stays"
        );
        Ok(())
    })
}

/// An endpoint that closed holds no session: the far side of each one hears the end at once.
#[test]
fn a_closed_endpoint_ends_its_sessions() -> anyhow::Result<()> {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let key_client = SecretKey::generate();
        let id_client = key_client.public();
        let id_server = SecretKey::generate().public();
        let transport_client = WebRtcTransport::new(id_client);
        let transport_server = WebRtcTransport::new(id_server);

        let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (pending_answer, answer_env) =
            answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
        let (client_session, server_session) = tokio::join!(
            pending_offer.complete(&answer_env, JSEP_DEADLINE),
            pending_answer.complete(JSEP_DEADLINE),
        );
        transport_client.attach(id_server, client_session?)?;
        transport_server.attach(id_client, server_session?)?;

        let endpoint = Endpoint::builder(transport_client.preset())
            .secret_key(key_client)
            .bind()
            .await?;
        drop(transport_client);
        time::sleep(Duration::from_millis(200)).await;
        assert!(
            transport_server.has_session(&id_client),
            "the session lives while its endpoint is open"
        );
        endpoint.close().await;
        drop(endpoint);

        let started = Instant::now();
        while transport_server.has_session(&id_client) {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the far side still holds the session of a closed endpoint"
            );
            time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    })
}

#[test]
fn detach_then_reattach() -> anyhow::Result<()> {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let key_client = SecretKey::generate();
        let key_server = SecretKey::generate();
        let id_client = key_client.public();
        let id_server = key_server.public();
        let transport_client = WebRtcTransport::new(id_client);

        let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (pending_answer, answer_env) =
            answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
        let (client_session, server_session) = tokio::join!(
            pending_offer.complete(&answer_env, JSEP_DEADLINE),
            pending_answer.complete(JSEP_DEADLINE),
        );
        drop(server_session?);

        transport_client.attach(id_server, client_session?)?;
        assert!(
            transport_client.has_session(&id_server),
            "the client keeps its session after the reattach"
        );

        // Second attach while live must fail.
        let (second_offer, second_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (second_pending_answer, second_answer_env) =
            answer_with(id_server, &second_env, &IceConfig::host_only()).await?;
        let (second_client, second_server) = tokio::join!(
            second_offer.complete(&second_answer_env, JSEP_DEADLINE),
            second_pending_answer.complete(JSEP_DEADLINE),
        );
        drop(second_server?);
        let second_session = second_client?;
        assert!(
            transport_client.attach(id_server, second_session).is_err(),
            "a second attach of the same peer is refused"
        );

        assert!(
            transport_client.detach(&id_server),
            "the reattached session detaches"
        );
        assert!(
            !transport_client.has_session(&id_server),
            "the detached session is gone"
        );
        assert_eq!(
            transport_client.session_count(),
            0,
            "the client holds no session after the detach"
        );
        Ok(())
    })
}

/// A refused duplicate must not disturb the session that refused it.
///
/// `detach_then_reattach` above asserts the duplicate attach returns `Err`, but
/// not that the survivor survives — and that is the half that matters. A hub
/// that installs the new channel's handlers *before* it checks for a duplicate
/// leaves the loser's `onclose` live on an orphan channel, and that later
/// removes the winner's entry and kills a working data path mid-transfer.
///
/// This pins the host behaviour that the browser side is being made to match.
/// Duplicates are ordinary here, not exotic: the mount lane and the mesh lane
/// share one registry, so either can reach a peer first.
#[test]
fn a_refused_duplicate_leaves_the_live_session_working() -> anyhow::Result<()> {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let key_client = SecretKey::generate();
        let key_server = SecretKey::generate();
        let id_client = key_client.public();
        let id_server = key_server.public();

        let transport_client = WebRtcTransport::new(id_client);
        let transport_server = WebRtcTransport::new(id_server);

        let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (pending_answer, answer_env) =
            answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
        let (client_session, server_session) = tokio::join!(
            pending_offer.complete(&answer_env, JSEP_DEADLINE),
            pending_answer.complete(JSEP_DEADLINE),
        );
        transport_client.attach(id_server, client_session?)?;
        transport_server.attach(id_client, server_session?)?;

        let endpoint_server = Endpoint::builder(transport_server.preset())
            .secret_key(key_server)
            .bind()
            .await?;
        let router = Router::builder(endpoint_server)
            .accept(ECHO_ALPN, Echo)
            .spawn();
        let endpoint_client = Endpoint::builder(transport_client.preset())
            .secret_key(key_client)
            .bind()
            .await?;

        let server_addr =
            EndpointAddr::from_parts(id_server, [TransportAddr::Custom(custom_addr(id_server))]);
        echo_round_trip(&endpoint_client, &server_addr, b"before the duplicate").await?;

        // A second, fully negotiated session for the same pair — what the other
        // lane would hand us — offered to a registry that already has one.
        let (second_offer, second_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (second_answer, second_answer_env) =
            answer_with(id_server, &second_env, &IceConfig::host_only()).await?;
        let (second_client, second_server) = tokio::join!(
            second_offer.complete(&second_answer_env, JSEP_DEADLINE),
            second_answer.complete(JSEP_DEADLINE),
        );
        assert!(
            transport_client.attach(id_server, second_client?).is_err(),
            "a duplicate attach must be refused"
        );
        assert!(
            transport_server.attach(id_client, second_server?).is_err(),
            "and refused from the other side too"
        );

        assert!(
            transport_client.has_session(&id_server),
            "a refused duplicate leaves the live session working"
        );
        assert_eq!(
            transport_client.session_count(),
            1,
            "the client keeps exactly one session after the refused duplicate"
        );
        // The assertion this test exists for: the surviving session still carries
        // traffic. A duplicate that installed its handlers before checking would
        // have left an orphan channel whose `onclose` later removed this very
        // session, and the data path would die with it.
        echo_round_trip(&endpoint_client, &server_addr, b"after the duplicate").await?;

        router.shutdown().await?;
        endpoint_client.close().await;
        Ok(())
    })
}

/// One echo exchange over a connection of its own.
///
/// A fresh connection each time on purpose: `Echo` serves a single bi-stream
/// and then parks on `connection.closed()`, so a second `open_bi` on the same
/// connection is never accepted. Dialling again also makes the assertion
/// stronger — it proves the session still routes a *new* connection, not just
/// one opened while it was known good.
async fn echo_round_trip(
    endpoint: &Endpoint,
    server: &EndpointAddr,
    payload: &[u8],
) -> anyhow::Result<()> {
    let connection = endpoint.connect(server.clone(), ECHO_ALPN).await?;
    let (mut send, mut recv) = connection.open_bi().await?;
    send.write_all(payload).await?;
    send.finish()?;
    let echoed = recv.read_to_end(payload.len() + 64).await?;
    anyhow::ensure!(echoed == payload, "echo mismatch: {echoed:?}");
    connection.close(0u32.into(), b"done");
    Ok(())
}
