//! Tests of the dialer against a real acceptor.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointId, SecretKey};
use n0_future::time;
use tokio::sync::watch;

use super::{MAX_ATTEMPTS, SessionDialer};
use crate::lookup;
use crate::transport::SignalAdmission;
use crate::transport::webrtc::signal_deadlines::SignalDeadlines;
use crate::transport::webrtc::{
    IceProfile, MESH_WEBRTC_SIGNAL_ALPN, NUDGE_ALPN, NudgeAcceptor, WebRtcSignalAcceptor, tests,
};
use crate::util::clock::Instant;
use crate::util::tuning::MAX_CONNECTIONS;

/// A peer that takes a signal connection and never answers it.
#[derive(Debug, Clone)]
struct Stalling {
    // The test reads the count that the router adds to.
    offers: Arc<AtomicUsize>,
}

impl ProtocolHandler for Stalling {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        self.offers.fetch_add(1, Ordering::SeqCst);
        connection.closed().await;
        Ok(())
    }
}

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
            if self.dialer.attempts.lock().is_empty() {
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
fn a_call_after_a_failed_attempt_ended_makes_its_own() {
    run(async {
        let pair = pair(1).await;
        let both = tokio::join!(pair.ensure(), pair.ensure());
        assert_eq!(
            both,
            (false, false),
            "the caller that waited gets the failure of the attempt"
        );
        assert_eq!(pair.offers.load(Ordering::SeqCst), 1, "1 offer for 2 calls");
        assert!(pair.ensure().await, "a later call makes a new attempt");
        assert_eq!(pair.offers.load(Ordering::SeqCst), 2, "2 offers");
        assert!(pair.nothing_in_work().await, "no entry stays");
        pair.close().await;
    });
}

#[test]
fn calls_behind_a_stalled_attempt_end_with_it() {
    run(async {
        let (server, _server_hub) = tests::endpoint_with_lookup().await;
        // The test and the peer that stalls share the count.
        let offers = Arc::new(AtomicUsize::new(0));
        let stalling = Stalling {
            // The router and the test share the count.
            offers: Arc::clone(&offers),
        };
        let router: Router = Router::builder(server.clone())
            .accept(MESH_WEBRTC_SIGNAL_ALPN, stalling)
            .spawn();
        let (client, client_hub) = tests::endpoint_with_lookup().await;
        let book = lookup::address_book(&client);
        let mut dialer = SessionDialer::new(client, book, client_hub, HOST_ONLY);
        let round = Duration::from_secs(2);
        dialer.deadlines = SignalDeadlines {
            exchange: round,
            round,
        };
        let started = Instant::now();
        let call = || Box::pin(dialer.ensure_session(server.addr()));
        let all = tokio::join!(call(), call(), call());
        let took = started.elapsed();
        assert!(
            all.0.is_err() && all.1.is_err() && all.2.is_err(),
            "every call fails: {all:?}"
        );
        assert!(
            took < round.saturating_mul(2),
            "the calls end with the one attempt, not one after another: {took:?}"
        );
        assert_eq!(offers.load(Ordering::SeqCst), 1, "1 offer for 3 calls");
        let _ = router.shutdown().await;
        dialer.endpoint.close().await;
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
fn a_dialer_at_its_bound_refuses_one_more_peer() {
    run(async {
        let pair = pair(0).await;
        let (_end, attempt) = watch::channel(None);
        for _ in 0..MAX_ATTEMPTS {
            let other: EndpointId = SecretKey::generate().public();
            pair.dialer.attempts.lock().insert(other, attempt.clone());
        }
        assert!(!pair.ensure().await, "one more peer is refused");
        assert_eq!(pair.offers.load(Ordering::SeqCst), 0, "nothing is offered");
        pair.close().await;
    });
}
