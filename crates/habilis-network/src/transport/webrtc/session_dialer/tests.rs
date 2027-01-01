//! Tests of the dialer against a real acceptor.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointId, SecretKey};
use n0_future::time;

use super::{MAX_PEERS_IN_WORK, PeersInWork, SessionDialer};
use crate::lookup;
use crate::transport::SignalAdmission;
use crate::transport::webrtc::{
    IceProfile, MESH_WEBRTC_SIGNAL_ALPN, NUDGE_ALPN, NudgeAcceptor, WebRtcSignalAcceptor, tests,
};
use crate::util::tuning::MAX_CONNECTIONS;

/// The real acceptor, which turns away its first `turn_away` offers and counts them all.
#[derive(Debug, Clone)]
struct Counting {
    inner: WebRtcSignalAcceptor,
    // The test reads the count that the router adds to.
    offers: Arc<AtomicUsize>,
    turn_away: usize,
}

impl ProtocolHandler for Counting {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        if self.offers.fetch_add(1, Ordering::SeqCst) < self.turn_away {
            connection.close(1u32.into(), b"not yet");
            return Ok(());
        }
        self.inner.accept(connection).await
    }
}

struct Pair {
    dialer: SessionDialer,
    server: Endpoint,
    server_hub: WebRtcHandle,
    router: Router,
    // The test reads the count that the router adds to.
    offers: Arc<AtomicUsize>,
}

const HOST_ONLY: IceProfile = IceProfile { host_only: true };

async fn pair(turn_away: usize) -> Pair {
    let (server, server_hub) = tests::endpoint_with_lookup().await;
    let (client, client_hub) = tests::endpoint_with_lookup().await;
    // The test shares it with the code under test.
    let offers = Arc::new(AtomicUsize::new(0));
    let acceptor = Counting {
        inner: WebRtcSignalAcceptor::new(
            server_hub.clone(),
            server.clone(),
            lookup::address_book(&server),
            server.id(),
            SignalAdmission::new(MAX_CONNECTIONS),
            HOST_ONLY,
        ),
        // The router and the test share the count.
        offers: Arc::clone(&offers),
        turn_away,
    };
    let router: Router = Router::builder(server.clone())
        .accept(MESH_WEBRTC_SIGNAL_ALPN, acceptor)
        // The dialer dials it once its session is attached.
        .accept(NUDGE_ALPN, NudgeAcceptor)
        .spawn();
    let book = lookup::address_book(&client);
    let dialer = SessionDialer::new(client, book, client_hub, HOST_ONLY);
    Pair {
        dialer,
        server,
        server_hub,
        router,
        offers,
    }
}

impl Pair {
    async fn ensure(&self) -> bool {
        Box::pin(self.dialer.ensure_session(self.server.addr()))
            .await
            .is_ok()
    }

    /// Whether the table gets empty: an attempt gives its place up when its task ends.
    async fn nothing_in_work(&self) -> bool {
        for _ in 0..100 {
            if self.dialer.in_work.peers.lock().is_empty() {
                return true;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    async fn close(self) {
        let _ = self.router.shutdown().await;
        self.dialer.endpoint.close().await;
    }
}

fn run(test: impl Future<Output = ()>) {
    habilis_network_test_tracing::run_multi_thread(habilis_network_test_tracing::init(), 4, test);
}

#[test]
fn two_calls_at_once_make_one_offer() {
    run(async {
        let pair = pair(0).await;
        let both = tokio::join!(pair.ensure(), pair.ensure());
        assert_eq!(both, (true, true), "both callers hold a session");
        assert_eq!(
            pair.offers.load(Ordering::SeqCst),
            1,
            "the second caller takes the session of the first"
        );
        assert!(
            pair.server_hub.has_session(&pair.dialer.endpoint.id()),
            "the server holds it too"
        );
        assert!(pair.nothing_in_work().await, "no entry stays");
        pair.close().await;
    });
}

#[test]
fn a_caller_that_waits_for_a_failed_attempt_makes_its_own() {
    run(async {
        let pair = pair(1).await;
        let both = tokio::join!(pair.ensure(), pair.ensure());
        assert_eq!(
            u8::from(both.0) + u8::from(both.1),
            1,
            "the first attempt is turned away and the second attaches: {both:?}"
        );
        assert_eq!(pair.offers.load(Ordering::SeqCst), 2, "2 offers");
        assert!(pair.nothing_in_work().await, "no entry stays");
        pair.close().await;
    });
}

#[test]
fn a_dropped_call_leaves_its_attempt_to_the_next_caller() {
    run(async {
        let pair = pair(0).await;
        let dropped = time::timeout(Duration::from_millis(5), pair.ensure()).await;
        assert!(dropped.is_err(), "the call is dropped in the middle");
        assert!(pair.ensure().await, "the next caller holds a session");
        assert_eq!(
            pair.offers.load(Ordering::SeqCst),
            1,
            "the attempt of the dropped call is the one"
        );
        assert!(pair.nothing_in_work().await, "no entry stays");
        pair.close().await;
    });
}

#[test]
fn the_table_of_peers_in_work_is_bounded_and_empties() {
    // The test shares it with the code under test.
    let table = Arc::new(PeersInWork::default());
    let peer = || -> EndpointId { SecretKey::generate().public() };
    let first = peer();
    let mut places: Vec<_> = (1..MAX_PEERS_IN_WORK)
        .map(|_| PeersInWork::enter(&table, peer()).expect("there is room"))
        .collect();
    places.push(PeersInWork::enter(&table, first).expect("the last one"));
    assert!(
        PeersInWork::enter(&table, peer()).is_none(),
        "one more peer is refused"
    );
    places.push(PeersInWork::enter(&table, first).expect("a peer in work takes more callers"));
    drop(places);
    assert!(table.peers.lock().is_empty(), "no entry stays");
}
