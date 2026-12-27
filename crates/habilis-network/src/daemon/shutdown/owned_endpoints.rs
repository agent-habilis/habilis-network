use crate::daemon::config::{EndpointOwner, TransportSet};

use std::pin::pin;
use std::time::Duration;

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::protocol;
use n0_future::time;

use crate::util::clock::Instant;
use crate::util::tuning::{RENDEZVOUS_CLOSE, ROUTER_SHUTDOWN};

/// The bounds of the close of the owned endpoints, 1 for each wait.
#[derive(Debug, Clone, Copy)]
pub(in crate::daemon) struct CloseBounds {
    /// How long `Router::shutdown` may run.
    pub(in crate::daemon) router: Duration,
    /// How long the close of the endpoint of the router may run, when the router did not end.
    pub(in crate::daemon) endpoint: Duration,
}

impl CloseBounds {
    /// The bounds of a leave: `NODE_LEAVE` is the sum of them and of the other steps of the leave.
    const LEAVE: Self = Self {
        router: ROUTER_SHUTDOWN,
        endpoint: RENDEZVOUS_CLOSE,
    };
}

/// What the loop closes as it ends: the router with its endpoint, and the multi-hop
/// underlay, when the engine bound them. An injected endpoint is the caller's and stays
/// open, though the router is still held to the end so its accept loop outlives the loop.
#[derive(Debug, Clone)]
pub(in crate::daemon) struct OwnedEndpoints {
    pub(in crate::daemon) router: protocol::Router,
    pub(in crate::daemon) owner: EndpointOwner,
    #[cfg(feature = "multihop")]
    pub(in crate::daemon) multihop: Option<habilis_network_iroh_multihop_transport::MultihopHandle>,
    /// The `WebRTC` sessions of those endpoints. A run that a newer one replaced goes on with its handles after the
    /// close, so the sessions do not end by themselves.
    pub(in crate::daemon) sessions: Vec<WebRtcHandle>,
}

impl OwnedEndpoints {
    /// The endpoints of a run. A handle that the caller injected is the caller's: `close` skips it with the endpoint.
    pub(in crate::daemon) fn new(
        router: protocol::Router,
        owner: EndpointOwner,
        transports: &TransportSet,
    ) -> Self {
        Self {
            router,
            owner,
            #[cfg(feature = "multihop")]
            multihop: transports.multihop.clone(),
            sessions: transports.webrtc_handles(),
        }
    }

    /// Dropping an endpoint that was never closed makes iroh log an ERROR and abort its
    /// connections. `Router::shutdown` closes the router and its endpoint; the two
    /// closes run together, as each can wait on peers that are already gone. The wait is
    /// bounded: see [`Self::close_within`].
    pub(in crate::daemon) async fn close(self) {
        self.close_within(CloseBounds::LEAVE).await;
    }

    /// [`Self::close`] with the bounds of the waits.
    ///
    /// `Router::shutdown` runs each protocol handler's shutdown, closes the endpoint, and waits for
    /// the tasks of the accept loop. In the field a leave was seen to wait on it for more than 11 s
    /// (1 leave of 200, measured), until `NODE_LEAVE` aborted the loop task: the abort dropped the
    /// endpoint open. So the wait has a bound, for the router of the application and for the router
    /// of the multi-hop underlay alike. When it runs out, the endpoint of that router is closed by
    /// [`close_router_within`], which keeps a handle of its own, with a second bound, and a WARN says
    /// which router did not end: a hung handler is then a slow leave that says so, and not an
    /// ungraceful abort.
    pub(in crate::daemon) async fn close_within(self, bounds: CloseBounds) {
        if self.owner != EndpointOwner::Engine {
            return;
        }
        let app = close_router_within("app", &self.router, bounds);
        let underlay = async {
            #[cfg(feature = "multihop")]
            if let Some(handle) = self.multihop.as_ref() {
                close_router_within("underlay", handle.router(), bounds).await;
            }
        };
        tokio::join!(app, underlay);
        // After the endpoints, so that the closes of their connections still travel in the sessions.
        let ended: usize = self.sessions.iter().map(WebRtcHandle::detach_all).sum();
        tracing::debug!(target: "habilis_network::lifecycle", ended, "ended the sessions of the endpoints");
    }
}

/// `Router::shutdown` of `router`, waited for up to `bounds.router`. If it does not end, a WARN names
/// the `role`, and the endpoint of the router is closed by this call, for up to `bounds.endpoint`.
///
/// The shutdown future is not dropped at the first bound: the task of the router aborts when it
/// drops, and a close of the endpoint that began cannot be resumed (`Endpoint::close` returns at
/// once, and `is_closed` stays false). The call polls it on while the endpoint closes.
async fn close_router_within(role: &'static str, router: &protocol::Router, bounds: CloseBounds) {
    let endpoint = router.endpoint().clone();
    let started = Instant::now();
    let mut shutdown = pin!(router.shutdown());
    match time::timeout(bounds.router, shutdown.as_mut()).await {
        // It fails only when a protocol handler panicked, which the task has already reported;
        // the loop is ending either way.
        Ok(Err(error)) => {
            tracing::debug!(%error, role, "the router failed while it shut down");
        }
        Ok(Ok(())) => tracing::debug!(
            target: "habilis_network::lifecycle",
            role,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "router shutdown ended"
        ),
        Err(_) => {
            tracing::warn!(
                target: "habilis_network::lifecycle",
                role,
                bound_ms = u64::try_from(bounds.router.as_millis()).unwrap_or(u64::MAX),
                "router shutdown did not end in time; closing its endpoint"
            );
            // A hung handler has not begun the close, so this call closes the endpoint. After a
            // slow close that began, it returns at once and the shutdown ends the close.
            let closing = async {
                endpoint.close().await;
                if !endpoint.is_closed() {
                    let _ = shutdown.as_mut().await;
                }
            };
            if time::timeout(bounds.endpoint, closing).await.is_err() {
                tracing::warn!(
                    target: "habilis_network::lifecycle",
                    role,
                    bound_ms = u64::try_from(bounds.endpoint.as_millis()).unwrap_or(u64::MAX),
                    "the endpoint of the router did not close in time; abandoning it"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{self, Future};
    use std::time::Duration;

    use habilis_network_iroh_webrtc_transport::{
        IceConfig, WebRtcTransport, answer_with, offer_with,
    };
    use iroh::SecretKey;
    use iroh::endpoint::Connection;
    use iroh::protocol::{AcceptError, ProtocolHandler, Router};
    use n0_future::time;

    use super::{CloseBounds, OwnedEndpoints};
    use crate::daemon::config::EndpointOwner;
    use crate::lookup::{TransportHandles, build_endpoint, build_webrtc_handle};
    use crate::protocol::meshes::LookupOpts;

    /// A protocol handler whose shutdown never ends: the part that the loops of the field showed.
    #[derive(Debug, Clone)]
    struct Hung;

    impl ProtocolHandler for Hung {
        fn accept(
            &self,
            _connection: Connection,
        ) -> impl Future<Output = Result<(), AcceptError>> + Send {
            future::ready(Ok(()))
        }

        async fn shutdown(&self) {
            let forever: future::Pending<()> = future::pending();
            forever.await;
        }
    }

    /// **A router that does not stop is not left open.** `Router::shutdown` runs each handler's
    /// shutdown and then closes the endpoint. When a handler never ends, the leave must not wait for
    /// ever: `NODE_LEAVE` then aborts the loop task, and the abort drops the endpoint open (iroh logs
    /// `Endpoint dropped without calling Endpoint::close`). The close of the owned endpoints is bounded
    /// instead, it closes the endpoint of the router by itself when the router does not, and it says
    /// which part did not end.
    #[test]
    fn a_router_whose_handler_never_stops_is_bounded_and_its_endpoint_is_closed() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::lifecycle",
                "router shutdown did not end",
            );
            let endpoint = build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                TransportHandles::default(),
            )
            .await
            .expect("a loopback endpoint");
            let router = Router::builder(endpoint.clone())
                .accept(b"habilis-test/hung/1", Hung)
                .spawn();
            let owned = OwnedEndpoints {
                router,
                owner: EndpointOwner::Engine,
                #[cfg(feature = "multihop")]
                multihop: None,
                sessions: Vec::new(),
            };

            let ended = time::timeout(
                Duration::from_secs(20),
                owned.close_within(CloseBounds {
                    router: Duration::from_millis(300),
                    endpoint: Duration::from_millis(300),
                }),
            )
            .await;

            assert!(
                ended.is_ok(),
                "the close of the owned endpoints did not end in 20 s: a hung handler holds the leave"
            );
            assert!(
                endpoint.is_closed(),
                "the endpoint of the router was left open"
            );
        });
    }

    /// A connection keeps the transports of its endpoint, also after the last handle of the endpoint went. The close of
    /// the owned endpoints ends the sessions without a look at who keeps what.
    #[test]
    fn a_close_ends_the_sessions_beside_a_kept_connection() {
        const ALPN: &[u8] = b"habilis-test/holds/1";
        const SESSION_OPENS: Duration = Duration::from_secs(30);
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let lookups = LookupOpts::loopback();
            let other = build_endpoint(
                &lookups,
                None,
                None,
                Vec::new(),
                TransportHandles::default(),
            )
            .await
            .expect("a loopback endpoint");
            let other_router = Router::builder(other.clone()).accept(ALPN, Holds).spawn();

            let secret = SecretKey::generate();
            let (own, far) = (secret.public(), SecretKey::generate().public());
            let webrtc = build_webrtc_handle(own);
            let handles = TransportHandles {
                webrtc: Some(webrtc.clone()),
                ..TransportHandles::default()
            };
            let endpoint = build_endpoint(&lookups, Some(secret), None, Vec::new(), handles)
                .await
                .expect("an endpoint with sessions");
            let ice = IceConfig::host_only();
            let (offering, offer) = offer_with(far, &ice).await.expect("an offer");
            let (answering, answer) = answer_with(own, &offer, &ice).await.expect("an answer");
            let (far_half, own_half) = tokio::join!(
                offering.complete(&answer, SESSION_OPENS),
                answering.complete(SESSION_OPENS),
            );
            let far_transport = WebRtcTransport::new(far);
            far_transport
                .attach(own, far_half.expect("the far half opens"))
                .expect("the far half attaches");
            webrtc
                .attach(far, own_half.expect("the own half opens"))
                .expect("the own half attaches");

            let kept = endpoint
                .connect(other.addr(), ALPN)
                .await
                .expect("a connection");
            let owned = OwnedEndpoints {
                router: Router::builder(endpoint).spawn(),
                owner: EndpointOwner::Engine,
                #[cfg(feature = "multihop")]
                multihop: None,
                sessions: vec![webrtc],
            };
            assert!(
                far_transport.has_session(&own),
                "the session lives while its endpoint is open"
            );
            owned.close().await;
            let ended = time::timeout(Duration::from_secs(2), async {
                while far_transport.has_session(&own) {
                    time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            drop(kept);
            let stopped = other_router.shutdown().await;

            assert!(
                ended.is_ok(),
                "a kept connection held the session of a closed endpoint"
            );
            stopped.expect("the router of the other endpoint stops");
        });
    }

    /// **An underlay that does not stop is not left open either.** The leave closes the router of
    /// the application and the router of the multi-hop underlay together. A handler of the underlay
    /// that never stops must not hold the leave past its bounds: the abort of `NODE_LEAVE` would
    /// drop the underlay endpoint open, and iroh would log `Endpoint dropped without calling
    /// Endpoint::close`.
    #[cfg(feature = "multihop")]
    #[test]
    fn an_underlay_whose_handler_never_stops_is_bounded_and_its_endpoint_is_closed() {
        use habilis_network_iroh_multihop_transport::{
            HandleConfig, MultihopHandle, ProtocolSet, underlay_secret,
        };
        use iroh::endpoint::presets;

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::lifecycle",
                "router shutdown did not end",
            );
            let endpoint = build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                TransportHandles::default(),
            )
            .await
            .expect("a loopback endpoint");
            let router = Router::builder(endpoint).spawn();
            let secret = SecretKey::generate();
            let underlay: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                .secret_key(underlay_secret(&secret))
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind an underlay");
            let handle = MultihopHandle::with_protocols(
                &secret,
                underlay,
                HandleConfig::default(),
                ProtocolSet::default().protocol(b"habilis-test/hung/1".to_vec(), Hung),
            )
            .expect("a handle");
            let owned = OwnedEndpoints {
                router,
                owner: EndpointOwner::Engine,
                multihop: Some(handle.clone()),
                sessions: Vec::new(),
            };

            let ended = time::timeout(
                Duration::from_secs(20),
                owned.close_within(CloseBounds {
                    router: Duration::from_millis(300),
                    endpoint: Duration::from_millis(300),
                }),
            )
            .await;

            assert!(
                ended.is_ok(),
                "the close of the owned endpoints did not end in 20 s: a hung handler of the underlay holds the leave"
            );
            assert!(
                handle.is_closed(),
                "the endpoint of the underlay was left open"
            );
            assert_eq!(
                (
                    ::habilis_network_test_tracing::warn_count(
                        "habilis_network::lifecycle",
                        "role=\"underlay\""
                    ),
                    ::habilis_network_test_tracing::warn_count(
                        "habilis_network::lifecycle",
                        "role=\"app\""
                    ),
                ),
                (1, 0),
                "the WARN must name the underlay router and no other"
            );
        });
    }

    /// Accepts a connection and holds it until the dialer closes it.
    #[derive(Debug, Clone)]
    struct Holds;

    impl ProtocolHandler for Holds {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            connection.closed().await;
            Ok(())
        }
    }

    /// **A close that runs past the bound is not cut in the middle.** `Router::shutdown` ends with
    /// the close of the endpoint, and the task of the router aborts when the future of the shutdown
    /// drops. iroh does not resume a close that began: `Endpoint::close` returns at once from then
    /// on, and the endpoint never reaches `is_closed`. So a bound that cuts the shutdown in the
    /// middle of the close leaves the endpoint half closed, and its drop logs `Endpoint dropped
    /// without calling Endpoint::close`. The remote of this test cannot answer (its runtime is
    /// frozen), so the close of the local endpoint takes longer than the bound.
    #[test]
    fn a_router_whose_endpoint_is_slow_to_close_ends_with_the_endpoint_closed() {
        use std::{mem, thread};

        use iroh::endpoint::presets;
        use iroh::{Endpoint, RelayMode};
        use tokio::runtime::{Builder, Runtime};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::lifecycle",
                "router shutdown did not end",
            );
            let endpoint = build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                TransportHandles::default(),
            )
            .await
            .expect("a loopback endpoint");
            let router = Router::builder(endpoint.clone())
                .accept(b"habilis-test/holds/1", Holds)
                .spawn();
            let frozen: Runtime = Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("a runtime for the remote");
            let local_addr = endpoint.addr();
            let (remote, connection) = frozen
                .spawn(async move {
                    let remote: Endpoint = Endpoint::builder(presets::Minimal)
                        .relay_mode(RelayMode::Disabled)
                        .bind()
                        .await
                        .expect("bind a remote");
                    let connection = remote
                        .connect(local_addr, b"habilis-test/holds/1")
                        .await
                        .expect("connect");
                    (remote, connection)
                })
                .await
                .expect("the remote connects");
            frozen.spawn(async {
                thread::sleep(Duration::from_secs(40));
            });
            time::sleep(Duration::from_millis(200)).await;
            // The remote and its runtime stay as they are for the rest of the process: no close of
            // the remote is wanted, and its drop would log an ERROR of its own.
            mem::forget((remote, connection, frozen));
            let owned = OwnedEndpoints {
                router,
                owner: EndpointOwner::Engine,
                #[cfg(feature = "multihop")]
                multihop: None,
                sessions: Vec::new(),
            };

            owned
                .close_within(CloseBounds {
                    router: Duration::from_millis(20),
                    endpoint: Duration::from_secs(10),
                })
                .await;

            assert!(
                endpoint.is_closed(),
                "the bound cut the close of the endpoint in the middle, and the endpoint was left half closed"
            );
        });
    }
}
