use crate::daemon::config::{EndpointOwner, TransportSet};

#[cfg(feature = "multihop")]
use std::future::Future;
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
    /// connections. `Router::shutdown` closes the router and its endpoint; the router of
    /// the application goes first, and the underlay follows. The wait is bounded: see
    /// [`Self::close_within`].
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
    ///
    /// The underlay carries the closes of the application over multi-hop: a peer that does not
    /// hear one waits for it at its own leave. So the close of the underlay starts when the close of
    /// the application has ended, or after a hold of half of `bounds.router`, whichever is first.
    /// Its router then gets what is left of `bounds.router`, counted from the start of the hold, so
    /// the whole close stays within `bounds.router + bounds.endpoint`, and `NODE_LEAVE` counts no
    /// more. When the hold ran out, what is left is about half, if its timer fires in time. A late
    /// timer takes from the share of the underlay, not from the total.
    ///
    /// The limit of the hold: when the close of the application takes longer than the hold, or
    /// hangs, the underlay starts to close at the hold. A close that the application sends after
    /// that can have no carrier, and the peer then waits for its close timer.
    ///
    /// The `WebRTC` sessions of the endpoints end last, after each router is closed: the close of a
    /// connection travels in its session, and over multi-hop in a session of the underlay.
    pub(in crate::daemon) async fn close_within(self, bounds: CloseBounds) {
        if self.owner != EndpointOwner::Engine {
            return;
        }
        let app = close_router_within("app", &self.router, bounds);
        #[cfg(feature = "multihop")]
        match self.multihop.as_ref() {
            Some(handle) => close_before_underlay(app, handle.router(), bounds).await,
            None => app.await,
        }
        #[cfg(not(feature = "multihop"))]
        app.await;
        let ended: usize = self.sessions.iter().map(WebRtcHandle::detach_all).sum();
        tracing::debug!(target: "habilis_network::lifecycle", ended, "ended the sessions of the endpoints");
    }
}

/// `app`, the close of the router of the application, and then the close of `underlay`, held back as
/// [`OwnedEndpoints::close_within`] says.
#[cfg(feature = "multihop")]
async fn close_before_underlay(
    app: impl Future<Output = ()>,
    underlay: &protocol::Router,
    bounds: CloseBounds,
) {
    let began = Instant::now();
    let mut app = pin!(app);
    let app_ended = time::timeout(bounds.router / 2, app.as_mut()).await.is_ok();
    let what_is_left = CloseBounds {
        router: bounds.router.saturating_sub(began.elapsed()),
        ..bounds
    };
    let underlay = close_router_within("underlay", underlay, what_is_left);
    if app_ended {
        underlay.await;
    } else {
        tokio::join!(app, underlay);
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
        IceConfig, WebRtcHandle, WebRtcTransport, answer_with, custom_addr, offer_with,
    };
    use iroh::endpoint::{Connection, ConnectionError};
    use iroh::protocol::{AcceptError, ProtocolHandler, Router};
    use iroh::{EndpointAddr, SecretKey, TransportAddr};
    use n0_future::time;
    use tokio::sync::mpsc;

    use super::{CloseBounds, OwnedEndpoints};
    use crate::daemon::config::EndpointOwner;
    use crate::lookup::{TransportHandles, build_endpoint, build_webrtc_handle};
    use crate::protocol::meshes::LookupOpts;
    #[cfg(feature = "multihop")]
    use crate::util::clock::Instant;
    #[cfg(feature = "multihop")]
    use std::sync::Arc;
    #[cfg(feature = "multihop")]
    use tokio::sync::Notify;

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
    /// the application and then the router of the multi-hop underlay. A handler of the underlay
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

    /// The far end of a connection says that it holds it, and then how it ended.
    #[derive(Debug, Clone)]
    struct Hears(mpsc::UnboundedSender<Option<ConnectionError>>);

    impl ProtocolHandler for Hears {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let _ = self.0.send(None);
            let _ = self.0.send(Some(connection.closed().await));
            Ok(())
        }
    }

    /// An endpoint that only a `WebRTC` session can carry, and the handle of its sessions.
    async fn session_only() -> (iroh::Endpoint, WebRtcHandle) {
        use iroh::endpoint::presets;

        let secret = SecretKey::generate();
        let handle = build_webrtc_handle(secret.public());
        let builder = iroh::Endpoint::builder(presets::Minimal)
            .secret_key(secret)
            .relay_mode(iroh::RelayMode::Disabled);
        let transport = handle.transport();
        let selector = handle.path_selector();
        let carried = builder
            .add_custom_transport(transport)
            .path_selector(selector)
            .clear_ip_transports();
        let bound = carried.bind().await;
        let endpoint: iroh::Endpoint = bound.expect("an endpoint that only a session carries");
        (endpoint, handle)
    }

    /// A node closes a connection that only a session carries. The peer hears the close, so the
    /// session still lived when the endpoint closed, and after that the session ends.
    async fn leave_over_a_session(
        owned_with: impl FnOnce(Router, Vec<WebRtcHandle>) -> OwnedEndpoints,
    ) {
        const ALPN: &[u8] = b"habilis-test/hears/1";
        const SESSION_OPENS: Duration = Duration::from_secs(30);
        let (endpoint, webrtc) = session_only().await;
        let (peer, peer_webrtc) = session_only().await;
        let (own, far) = (endpoint.id(), peer.id());
        let ice = IceConfig::host_only();
        let (offering, offer) = offer_with(far, &ice).await.expect("an offer");
        let (answering, answer) = answer_with(own, &offer, &ice).await.expect("an answer");
        let (far_half, own_half) = tokio::join!(
            offering.complete(&answer, SESSION_OPENS),
            answering.complete(SESSION_OPENS),
        );
        peer_webrtc
            .attach(own, far_half.expect("the far half opens"))
            .expect("the far half attaches");
        webrtc
            .attach(far, own_half.expect("the own half opens"))
            .expect("the own half attaches");

        let (said, mut heard) = mpsc::unbounded_channel();
        let peer_router = Router::builder(peer).accept(ALPN, Hears(said)).spawn();
        let at = EndpointAddr::from_parts(far, [TransportAddr::Custom(custom_addr(far))]);
        let dial = time::timeout(Duration::from_secs(20), endpoint.connect(at, ALPN)).await;
        let kept = dial
            .expect("the dial over the session ends")
            .expect("a connection over the session");
        let held = time::timeout(Duration::from_secs(20), heard.recv()).await;
        assert_eq!(held, Ok(Some(None)), "the peer holds the connection");
        let owned = owned_with(Router::builder(endpoint).spawn(), vec![webrtc]);

        owned.close().await;
        let reason = time::timeout(Duration::from_secs(5), heard.recv()).await;
        let ended = time::timeout(Duration::from_secs(2), async {
            while peer_webrtc.has_session(&own) {
                time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        drop(kept);
        let stopped = peer_router.shutdown().await;

        assert!(
            matches!(
                reason,
                Ok(Some(Some(ConnectionError::ApplicationClosed(_))))
            ),
            "the peer did not hear the leave: {reason:?}"
        );
        assert!(
            ended.is_ok(),
            "the session of a closed endpoint did not end"
        );
        stopped.expect("the router of the other endpoint stops");
    }

    #[test]
    fn a_leave_is_heard_in_a_session_and_then_ends_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            Box::pin(leave_over_a_session(|router, sessions| OwnedEndpoints {
                router,
                owner: EndpointOwner::Engine,
                #[cfg(feature = "multihop")]
                multihop: None,
                sessions,
            }))
            .await;
        });
    }

    /// The close of a node with multi-hop has its own order, and the sessions end after it too.
    #[cfg(feature = "multihop")]
    #[test]
    fn a_leave_with_multihop_is_heard_in_a_session_and_then_ends_it() {
        use habilis_network_iroh_multihop_transport::ProtocolSet;

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (unused, underlay) = multihop_node(ProtocolSet::default()).await;
            Box::pin(leave_over_a_session(|router, sessions| OwnedEndpoints {
                router,
                owner: EndpointOwner::Engine,
                multihop: Some(underlay),
                sessions,
            }))
            .await;
            unused.close().await;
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

    /// A protocol handler that answers 1 stream and then holds the connection, and whose shutdown
    /// takes half a second.
    #[cfg(feature = "multihop")]
    #[derive(Debug, Clone)]
    struct SlowToStop;

    #[cfg(feature = "multihop")]
    impl ProtocolHandler for SlowToStop {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let (mut send, mut recv) = connection.accept_bi().await?;
            let said = recv.read_to_end(16).await.map_err(AcceptError::from_err)?;
            send.write_all(&said).await.map_err(AcceptError::from_err)?;
            send.finish().map_err(AcceptError::from_err)?;
            connection.closed().await;
            Ok(())
        }

        async fn shutdown(&self) {
            time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// A node whose application endpoint has the multi-hop transport and no other, over an underlay
    /// of its own on the loopback.
    #[cfg(feature = "multihop")]
    async fn multihop_node(
        protocols: habilis_network_iroh_multihop_transport::ProtocolSet,
    ) -> (
        iroh::Endpoint,
        habilis_network_iroh_multihop_transport::MultihopHandle,
    ) {
        use habilis_network_iroh_multihop_transport::{
            HandleConfig, MultihopHandle, underlay_secret,
        };
        use iroh::endpoint::{Builder, presets};
        use iroh::{Endpoint, RelayMode, SecretKey};

        let secret = SecretKey::generate();
        let underlay_builder: Builder = Endpoint::builder(presets::Minimal)
            .secret_key(underlay_secret(&secret))
            .relay_mode(RelayMode::Disabled);
        let underlay: Endpoint = underlay_builder.bind().await.expect("bind an underlay");
        let handle =
            MultihopHandle::with_protocols(&secret, underlay, HandleConfig::default(), protocols)
                .expect("a handle");
        let builder: Builder = Endpoint::builder(presets::Minimal)
            .secret_key(secret)
            .relay_mode(RelayMode::Disabled);
        let over_multihop = builder.clear_ip_transports().preset(handle.clone());
        let bound = over_multihop.bind().await;
        let endpoint: Endpoint = bound.expect("bind an application endpoint");
        (endpoint, handle)
    }

    /// **The peer hears a leave over multi-hop.** The connections of the application send their
    /// close through the underlay. An underlay that closes while the application still closes takes
    /// the carrier away: the peer never hears the close, and waits for it at its own leave until its
    /// close timer ends, which was seen to take more than the bound of the router.
    #[cfg(feature = "multihop")]
    #[test]
    fn a_leave_reaches_the_peer_over_multihop_when_a_handler_is_slow_to_stop() {
        use habilis_network_iroh_multihop_transport::ProtocolSet;
        use iroh::endpoint::ConnectionError;
        use iroh::{EndpointAddr, TransportAddr};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (leaver_endpoint, leaver) = multihop_node(ProtocolSet::default()).await;
            let (stayer_endpoint, stayer) = multihop_node(ProtocolSet::default()).await;
            let of_leaver = leaver.link_vector(vec![(stayer.app_id(), 1)]);
            let of_stayer = stayer.link_vector(vec![(leaver.app_id(), 1)]);
            for vector in [of_leaver, of_stayer] {
                let _ = leaver.feed_topology(vector.clone());
                let _ = stayer.feed_topology(vector);
            }
            let router = Router::builder(leaver_endpoint.clone())
                .accept(b"habilis-test/slow-to-stop/1", SlowToStop)
                .spawn();
            let route = stayer.route_addr(leaver.app_id()).expect("a route");
            let address =
                EndpointAddr::from_parts(leaver_endpoint.id(), [TransportAddr::Custom(route)]);
            let dial = stayer_endpoint.connect(address, b"habilis-test/slow-to-stop/1");
            let dialed = time::timeout(Duration::from_secs(20), dial).await;
            let connected = dialed.expect("the dial over multihop ends");
            let connection: Connection = connected.expect("connect over multihop");
            // An answer on a stream says that the handler of the accepting end holds the connection.
            let round_trip = async {
                let (mut send, mut recv) = connection.open_bi().await.expect("open a stream");
                send.write_all(b"held").await.expect("write the stream");
                send.finish().expect("finish the stream");
                recv.read_to_end(16).await.expect("read the answer")
            };
            let answer = time::timeout(Duration::from_secs(20), round_trip).await;
            assert_eq!(
                answer.expect("the handler answers over multihop"),
                b"held",
                "the handler of the accepting end answered something else"
            );
            let owned = OwnedEndpoints {
                router,
                owner: EndpointOwner::Engine,
                multihop: Some(leaver),
                sessions: Vec::new(),
            };

            let leave = tokio::spawn(owned.close_within(CloseBounds {
                router: Duration::from_secs(4),
                endpoint: Duration::from_secs(2),
            }));
            let heard = time::timeout(Duration::from_secs(2), connection.closed()).await;

            let reason =
                heard.expect("the peer did not hear the leave in 2 s: the close had no carrier");
            assert!(
                matches!(reason, ConnectionError::ApplicationClosed(_)),
                "the connection ended for another reason than a close by the peer: {reason:?}"
            );
            leave.await.expect("the leave ends");
            stayer_endpoint.close().await;
            stayer.close().await;
        });
    }

    /// A protocol handler that says when its shutdown began, and whose shutdown never ends.
    #[cfg(feature = "multihop")]
    #[derive(Debug, Clone)]
    // the test waits on the notify that the handler of the router holds
    struct HungAndSays(Arc<Notify>);

    #[cfg(feature = "multihop")]
    impl ProtocolHandler for HungAndSays {
        fn accept(
            &self,
            _connection: Connection,
        ) -> impl Future<Output = Result<(), AcceptError>> + Send {
            future::ready(Ok(()))
        }

        async fn shutdown(&self) {
            self.0.notify_one();
            let forever: future::Pending<()> = future::pending();
            forever.await;
        }
    }

    /// **An application that does not stop holds the underlay only for a part of its bound.** The
    /// underlay waits for the application, so that the closes of the application have a carrier, but
    /// no longer than half of the bound of the router. Its own bound is then what is left, so the
    /// whole close stays within the bound of 1 router and 1 endpoint, which `NODE_LEAVE` counts.
    /// Here neither router stops.
    #[cfg(feature = "multihop")]
    #[test]
    fn a_hung_application_holds_the_underlay_for_half_the_bound_and_the_total_stays() {
        use habilis_network_iroh_multihop_transport::ProtocolSet;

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
            // the test waits on the notify that the handler of the router holds
            let began = Arc::new(Notify::new());
            let hung = HungAndSays(Arc::clone(&began));
            let protocols = ProtocolSet::default().protocol(b"habilis-test/hung/1".to_vec(), hung);
            let (underlay_app, handle) = multihop_node(protocols).await;
            let owned = OwnedEndpoints {
                router,
                owner: EndpointOwner::Engine,
                multihop: Some(handle.clone()),
                sessions: Vec::new(),
            };

            // Router 8 s and endpoint 1 s: the hold is 4 s, and the whole close 9 s. The upper
            // limits leave 3 s for a loaded computer. They stay under the 8 s at which an underlay
            // that waits for the application would begin, and under the 13 s of a close in which
            // the underlay got the whole bound after the hold.
            let bounds = CloseBounds {
                router: Duration::from_secs(8),
                endpoint: Duration::from_secs(1),
            };
            let started = Instant::now();
            let leave = tokio::spawn(owned.close_within(bounds));
            let underlay_began = time::timeout(Duration::from_secs(7), began.notified()).await;
            underlay_began.expect("the hung application held the underlay past the hold");
            let began_after = started.elapsed();
            let left = Duration::from_secs(12).saturating_sub(began_after);
            let ended = time::timeout(left, leave).await;

            assert!(
                began_after >= bounds.router / 2,
                "the underlay did not wait for the application: it began after {began_after:?}"
            );
            ended
                .expect("the whole close passed the bound of 1 router and 1 endpoint")
                .expect("the leave does not panic");
            assert!(
                endpoint.is_closed(),
                "the endpoint of the application was left open"
            );
            assert!(
                handle.is_closed(),
                "the endpoint of the underlay was left open"
            );
            underlay_app.close().await;
        });
    }
}
