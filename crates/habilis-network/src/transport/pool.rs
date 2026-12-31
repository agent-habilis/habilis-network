//! The dial side of the unicast plane: a per-peer connection pool that dials
//! lazily, reuses a warm QUIC connection across messages, and re-dials after a
//! close. Modeled on the application bridge's shared connection, but keyed per endpoint
//! and with a short dial budget so a send to an unreachable peer fails fast
//! rather than stalling the event loop.

mod asker;
mod committed;
mod hold;
mod in_flight_dial;
mod outgoing_frame;
mod registration;
mod send_fault;
mod uncommitted_stream;
pub(crate) use send_fault::SendFault;
mod timeouts;
pub use timeouts::LONGEST_SEND_CALL;
#[cfg(test)]
pub(crate) use timeouts::SEND_ANSWER_TIMEOUT;
pub(crate) use timeouts::{COOLDOWN_REFUSED, DIAL_TIMEOUT};
mod unicast_pool;
pub(crate) use unicast_pool::UnicastPool;
mod warm_send;
pub(crate) use warm_send::WarmSend;

#[cfg(test)]
mod tests {
    use crate::testing;
    use crate::util::clock::Instant;
    use std::time::Duration;

    use super::super::admission::ConnectionHook;
    use super::asker::Asker;
    use super::timeouts::DIAL_FAILURE_COOLDOWN;
    use crate::util::cooldown::Cooldown;

    use crate::lookup;
    use crate::transport::{PayloadPath, RELAY_REFUSED};
    use crate::util::tuning;
    use futures_util::future::join_all;
    use iroh::endpoint::{ConnectionError, presets};
    use iroh::{endpoint, protocol};
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Wake, Waker};
    use std::{future, mem, net};
    use tokio::sync::{Notify, mpsc};
    use tokio::{runtime, task, time};
    #[test]
    fn a_fresh_failure_puts_the_endpoint_on_cooldown() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut failures: Cooldown<iroh::EndpointId> = Cooldown::new(DIAL_FAILURE_COOLDOWN);
        let bob = testing::endpoint_id(1);
        let now = Instant::now();
        failures.note(bob, now);
        assert!(
            failures.on_cooldown(&bob, now),
            "a fresh failure puts the endpoint on cooldown"
        );
        // Another endpoint is unaffected.
        assert!(
            !failures.on_cooldown(&testing::endpoint_id(2), now),
            "another endpoint is not on cooldown"
        );
    }

    #[test]
    fn an_expired_failure_allows_the_dial_and_is_pruned() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut failures: Cooldown<iroh::EndpointId> = Cooldown::new(DIAL_FAILURE_COOLDOWN);
        let bob = testing::endpoint_id(1);
        let failed_at = Instant::now();
        failures.note(bob, failed_at);
        let later = failed_at + DIAL_FAILURE_COOLDOWN + Duration::from_millis(1);
        assert!(
            !failures.on_cooldown(&bob, later),
            "an expired failure allows the dial again"
        );
        // Pruning happens on the next write rather than on the read, so the
        // table still cannot grow without bound.
        failures.note(testing::endpoint_id(2), later);
        assert_eq!(
            failures.len(),
            1,
            "the stale entry is dropped, not retained"
        );
    }

    /// The offer decision reads the pooled connection synchronously: a UDP
    /// connection reads `true`, while a busy lock or an unknown peer reads
    /// `false`, so the node offers rather than wrongly skipping the race.
    #[test]
    fn a_pooled_udp_connection_reads_as_udp_selected() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::endpoint::Connection;
                use iroh::protocol::{AcceptError, ProtocolHandler, Router};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }
                let bind = || async {
                    iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled)
                        .bind()
                        .await
                        .expect("bind a loopback endpoint")
                };
                let server = bind().await;
                let router = Router::builder(server.clone())
                    .accept(super::super::UNICAST_ALPN, Hold)
                    .spawn();
                let client = bind().await;
                lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
                let pool = super::UnicastPool::new(client.clone(), false);

                assert!(!pool.selected_is_udp(server.id()), "nothing pooled yet");
                pool.warm_or_dial(server.id()).await.expect("dial");
                let started = Instant::now();
                while !pool.selected_is_udp(server.id()) {
                    assert!(
                        started.elapsed() < Duration::from_secs(10),
                        "udp never selected"
                    );
                    time::sleep(Duration::from_millis(50)).await;
                }
                let held = pool.inner.conns.lock().await;
                assert!(
                    !pool.selected_is_udp(server.id()),
                    "a busy lock reads as not selected"
                );
                drop(held);

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A loopback server that holds every unicast connection open, and a pool
    /// dialed to it with the given idle timeout.
    async fn pool_with_idle(
        idle: Duration,
    ) -> (
        super::UnicastPool,
        iroh::EndpointId,
        protocol::Router,
        iroh::Endpoint,
    ) {
        use iroh::endpoint::Connection;
        use iroh::protocol::{AcceptError, ProtocolHandler};

        /// A server that reads each frame and acknowledges it.
        #[derive(Debug, Clone, Copy)]
        struct Acknowledge;
        impl ProtocolHandler for Acknowledge {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                while let Ok((acknowledgement, stream)) = connection.accept_bi().await {
                    let _ =
                        super::super::unicast_acceptor::receive_for_test(acknowledgement, stream)
                            .await;
                }
                Ok(())
            }
        }
        pool_serving(idle, Acknowledge).await
    }

    /// [`pool_with_idle`] with the handler that the server runs.
    async fn pool_serving<Serving: protocol::ProtocolHandler>(
        idle: Duration,
        handler: Serving,
    ) -> (
        super::UnicastPool,
        iroh::EndpointId,
        protocol::Router,
        iroh::Endpoint,
    ) {
        use iroh::protocol::Router;

        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(super::super::UNICAST_ALPN, handler)
            .spawn();
        let client = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
        let pool = super::UnicastPool::with_idle(client.clone(), false, idle);
        (pool, server.id(), router, client)
    }

    /// Step the paused clock a second at a time, so the sweeper's timer fires
    /// in order with the connection's own.
    async fn advance_secs(seconds: u64) {
        for _ in 0..seconds {
            time::advance(Duration::from_secs(1)).await;
            task::yield_now().await;
        }
    }

    /// Closed by this side, not timed out by QUIC and not closed by the peer.
    fn closed_as_idle(connection: &endpoint::Connection) -> bool {
        matches!(
            connection.close_reason(),
            Some(ConnectionError::LocallyClosed)
        )
    }

    /// A pinned connection rides multihop for a peer that the node could not dial directly, and
    /// the members that forward for it pay for each minute it stays. It closes after the pinned
    /// idle (60 s), which is shorter than the idle timeout of a direct connection.
    #[test]
    fn a_pinned_connection_is_closed_after_a_minute_idle_and_a_direct_one_is_not() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(300), Duration::from_secs(8)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let connection = pool.warm_or_dial(server).await.expect("dial");
            time::pause();

            advance_secs(61).await;
            assert!(
                connection.close_reason().is_none(),
                "a direct connection keeps the idle timeout of the pool"
            );

            admission.plan_dial(server, true, super::super::ceiling::DialReason::Demand);
            admission.note_connection(&connection);
            assert!(admission.is_pinned(server), "the ledger pins the peer");
            {
                let mut conns = pool.inner.conns.lock().await;
                let pooled = conns.get_mut(&server).expect("the connection is pooled");
                pooled.last_used = time::Instant::now();
            }
            advance_secs(55).await;
            assert!(
                connection.close_reason().is_none(),
                "inside the pinned idle the connection stays"
            );
            advance_secs(10).await;
            assert!(
                closed_as_idle(&connection),
                "a pinned connection idle for a minute is closed as idle"
            );

            time::resume();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A connection that took no unit (the ceiling holds only a busy peer) is an extra: it closes
    /// after the extra idle, as a pinned one does.
    #[test]
    fn a_connection_that_took_no_unit_is_closed_after_a_minute_idle() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(300), Duration::from_secs(8)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            let _busy = admission.busy(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let connection = pool.warm_or_dial(server).await.expect("dial");
            admission.note_connection(&connection);
            assert!(admission.is_extra(server), "no unit was free or evictable");
            time::pause();

            advance_secs(55).await;
            assert!(
                connection.close_reason().is_none(),
                "inside the extra idle the connection stays"
            );
            advance_secs(10).await;
            assert!(
                closed_as_idle(&connection),
                "an extra idle for a minute is closed as idle"
            );

            time::resume();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// The node is at its ceiling with an extra that it dialed: no unit was free or evictable, and
    /// no route was known when it dialed. A send finds the connection unusable, a route exists now,
    /// and the plan says: dial through multihop. The pool used to find the open connection first
    /// and reuse it, so the plan was not made and every later send failed the same way. The
    /// connection is not the pinned one, so the route replaces it: it closes, and the dial takes the
    /// route. The route of the test answers nothing, so the dial itself fails.
    #[test]
    fn a_pinned_dial_replaces_an_open_connection_that_the_ledger_does_not_pin() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(300), Duration::from_secs(8)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            let _busy = admission.busy(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let connection = pool.warm_or_dial(server).await.expect("dial");
            admission.note_connection(&connection);
            assert!(admission.is_extra(server), "no unit was free or evictable");
            assert_eq!(pool.dials_to(server), 1, "one dial made the connection");

            assert!(
                pool.dial_and_send_in_background(server, bytes::Bytes::from_static(b"hi"), || {
                    Some(a_route())
                })
                .await,
                "a send with a route plans a dial"
            );
            time::timeout(Duration::from_secs(10), async {
                while pool.is_dialing(server) {
                    task::yield_now().await;
                }
            })
            .await
            .expect("the dial ends");

            assert!(
                connection.close_reason().is_some(),
                "the connection that the ledger does not pin is closed for the route"
            );
            assert_eq!(
                pool.dials_to(server),
                2,
                "the plan dialed through the route"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// Control: the plan is a direct dial, because the peer holds a unit. The open connection is
    /// reused and nothing is dialed, though the send has a route.
    #[test]
    fn a_direct_plan_reuses_an_open_connection() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(300), Duration::from_secs(8)).await;
            let admission = SignalAdmission::new(3);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let connection = pool.warm_or_dial(server).await.expect("dial");
            admission.note_connection(&connection);
            assert!(!admission.is_extra(server), "the connection holds a unit");

            assert!(
                pool.dial_and_send_in_background(server, bytes::Bytes::from_static(b"hi"), || {
                    Some(a_route())
                })
                .await,
                "a send with a route plans a dial"
            );
            time::timeout(Duration::from_secs(10), async {
                while pool.is_dialing(server) {
                    task::yield_now().await;
                }
            })
            .await
            .expect("the dial ends");

            assert!(
                connection.close_reason().is_none(),
                "the connection of a unit stays"
            );
            assert_eq!(pool.dials_to(server), 1, "nothing is dialed");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// Control: the ledger pins the peer and its pinned connection is open. The plan is Multihop
    /// and the open connection is the pinned one: it is reused and nothing is dialed.
    #[test]
    fn a_pinned_dial_reuses_the_open_connection_that_the_ledger_pins() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(300), Duration::from_secs(8)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            let _busy = admission.busy(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let connection = pool.warm_or_dial(server).await.expect("dial");
            admission.plan_dial(server, true, super::super::ceiling::DialReason::Demand);
            admission.note_connection(&connection);
            assert!(
                admission.pinned_peers().contains(&server),
                "the ledger pins the open connection"
            );

            assert!(
                pool.dial_and_send_in_background(server, bytes::Bytes::from_static(b"hi"), || {
                    Some(a_route())
                })
                .await,
                "a send with a route plans a dial"
            );
            time::timeout(Duration::from_secs(10), async {
                while pool.is_dialing(server) {
                    task::yield_now().await;
                }
            })
            .await
            .expect("the dial ends");

            assert!(
                connection.close_reason().is_none(),
                "the pinned connection stays"
            );
            assert_eq!(pool.dials_to(server), 1, "nothing is dialed");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// The pool counts its dials for each peer, so that a test can say that a node dialed nobody
    /// for a peer. A dial counts when it reaches the endpoint, and a send over a warm connection
    /// does not.
    #[test]
    fn the_pool_counts_each_dial_it_makes_for_a_peer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let other = testing::endpoint_id(8);
            assert_eq!(pool.dials_to(server), 0, "no dial before the first send");
            pool.warm_or_dial(server).await.expect("dial");
            assert_eq!(pool.dials_to(server), 1, "the first send dials once");
            pool.warm_or_dial(server).await.expect("warm");
            assert_eq!(
                pool.dials_to(server),
                1,
                "a send over the warm connection is not a dial"
            );
            assert_eq!(pool.dials_to(other), 0, "another peer is counted apart");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A direct dial that has a route takes it as one more address, beside the address of the peer:
    /// a peer that no direct path reaches is reached through the route. A pinned dial takes the
    /// route alone.
    #[test]
    fn a_direct_dial_adds_its_route_to_the_address_and_a_pinned_dial_takes_the_route_alone() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let known = iroh::EndpointAddr::new(server).with_ip_addr(([192, 0, 2, 1], 4433).into());
            pool.note_addr(&known);

            let roomy = SignalAdmission::new(4);
            pool.set_admission(roomy);
            let registration = pool.register_planned_dial(server, || Some(a_route()));
            let planned = pool.inner.routes.lock().remove(&server);
            let address = pool.dial_address(server, planned);
            assert!(
                address.addrs.contains(&a_route())
                    && address.addrs.iter().any(iroh::TransportAddr::is_ip),
                "a direct dial keeps the address of the peer and adds the route: {address:?}"
            );
            drop(registration);

            let full = SignalAdmission::new(1);
            full.note_success(testing::endpoint_id(7));
            let (full_pool, full_server, router_two, client_two) =
                pool_with_idle(Duration::from_secs(300)).await;
            full_pool.note_addr(
                &iroh::EndpointAddr::new(full_server).with_ip_addr(([192, 0, 2, 2], 4433).into()),
            );
            full_pool.set_admission(full);
            let pinned_registration =
                full_pool.register_planned_dial(full_server, || Some(a_route()));
            let pinned_plan = full_pool.inner.routes.lock().remove(&full_server);
            let pinned_address = full_pool.dial_address(full_server, pinned_plan);
            let pinned_addrs: Vec<iroh::TransportAddr> =
                pinned_address.addrs.iter().cloned().collect();
            assert_eq!(
                pinned_addrs,
                vec![a_route()],
                "a pinned dial takes the route and no other address"
            );
            drop(pinned_registration);
            router.shutdown().await.expect("shutdown");
            router_two.shutdown().await.expect("shutdown");
            client.close().await;
            client_two.close().await;
        });
    }

    /// A custom address that stands for a route to a peer, for the tests of a pinned dial: the
    /// dial itself fails, as the test endpoints run no custom transport.
    fn a_route() -> iroh::TransportAddr {
        iroh::TransportAddr::Custom(habilis_network_iroh_webrtc_transport::custom_addr(
            testing::endpoint_id(9),
        ))
    }

    /// A dial that ends with no connection gives its unit back: a peer on the dial-failure
    /// cooldown, and a send that finds a warm connection, both planned a dial and reserved a unit.
    #[test]
    fn a_planned_dial_that_ends_without_a_connection_gives_its_unit_back() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(2);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let other = testing::endpoint_id(8);

            pool.note_dial_failure(server).await;
            let registration = pool.register_planned_dial(server, || None);
            let refused = pool
                .send_registered(registration, server, bytes::Bytes::from_static(b"one"))
                .await;
            assert!(refused.is_err(), "a peer on the cooldown is not dialed");
            assert!(
                admission.has_room(other),
                "the dial that the cooldown stopped gave its unit back"
            );

            pool.inner.dial_failures.lock().await.forget(&server);
            pool.warm_or_dial(server).await.expect("dial");
            admission.release_dial(server);
            let warm_registration = pool.register_planned_dial(server, || None);
            pool.send_registered(warm_registration, server, bytes::Bytes::from_static(b"two"))
                .await
                .expect("send over the warm connection");
            assert!(
                admission.has_room(other),
                "a send that found a warm connection gave back the unit that it planned"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A courtesy dial at the ceiling with a route pins the peer and dials through the route. The
    /// dial is held at its gate, so the test reads the pin before the dial ends and gives it back.
    #[test]
    fn a_courtesy_dial_at_the_ceiling_with_a_route_pins_the_peer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let gate = pool.hold_next_dial();
            assert!(
                pool.dial_and_send_in_background(server, bytes::Bytes::from_static(b"hi"), || {
                    Some(a_route())
                })
                .await,
                "a courtesy reply with a route is sent"
            );
            assert!(
                admission.is_pinned(server),
                "the courtesy dial at the ceiling pins the peer on its route"
            );
            gate.notify_one();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A courtesy dial at the ceiling with no route evicts nobody and sends nothing: a backfill is
    /// not the answer to a request. With a free unit it dials.
    #[test]
    fn a_courtesy_dial_at_the_ceiling_with_no_route_dials_nobody() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            assert!(
                !pool
                    .dial_and_send_in_background(server, bytes::Bytes::from_static(b"hi"), || None)
                    .await,
                "no route and no free unit: no courtesy dial"
            );
            assert!(!pool.is_dialing(server), "no dial is in flight");
            assert!(
                !admission.has_room(testing::endpoint_id(8)),
                "the ledger still holds its one unit and reserves no other"
            );

            let roomy = SignalAdmission::new(2);
            roomy.note_success(testing::endpoint_id(7));
            let (roomy_pool, roomy_server, router_two, client_two) =
                pool_with_idle(Duration::from_secs(300)).await;
            roomy_pool.set_admission(roomy);
            assert!(
                roomy_pool
                    .dial_and_send_in_background(
                        roomy_server,
                        bytes::Bytes::from_static(b"hi"),
                        || None
                    )
                    .await,
                "a free unit: the courtesy dial goes"
            );
            router.shutdown().await.expect("shutdown");
            router_two.shutdown().await.expect("shutdown");
            client.close().await;
            client_two.close().await;
        });
    }

    /// A pinned peer is not dialed again by the pool: only the loop holds a fresh route, so the next
    /// send plans the dial. Any other peer is planned with no route.
    #[test]
    fn a_redial_of_a_pinned_peer_is_not_made_and_another_peer_is_planned() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let first = pool.register_planned_dial(server, || Some(a_route()));
            assert!(admission.is_pinned(server), "the first dial pins the peer");
            assert!(
                pool.redial_registration(server).is_none(),
                "a pinned peer is not dialed again with a route that may be gone"
            );
            drop(first);
            assert!(
                pool.redial_registration(server).is_some(),
                "a peer that is not pinned is planned as any send"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A probe that is cancelled while its dial runs gives its unit back.
    #[test]
    fn a_probe_that_is_dropped_mid_dial_gives_its_unit_back() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(2);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let _gate = pool.hold_next_dial();
            let probing = pool.clone();
            let probe = tokio::spawn(async move { probing.probe_connection(server).await });
            while admission.has_room(testing::endpoint_id(8)) {
                task::yield_now().await;
            }
            probe.abort();
            let _ = probe.await;
            assert!(
                admission.has_room(testing::endpoint_id(8)),
                "the probe that was dropped gave its unit back"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// Wakes a waiter of the dial to `peer`, which registers as the next dialer at once.
    struct NextDialer {
        pool: super::UnicastPool,
        peer: iroh::EndpointId,
        route: Option<iroh::TransportAddr>,
        place: Mutex<Option<super::registration::Registration>>,
    }

    impl Wake for NextDialer {
        // the trait takes the shared handle that each waker holds
        fn wake(self: Arc<Self>) {
            let route = self.route.clone();
            let place = self.pool.register_planned_dial(self.peer, || route);
            *self.place.lock().expect("place") = Some(place);
        }
    }

    /// **The end of a dial takes only its own plan.** A probe is dropped in its dial, and a send registers as the next
    /// dialer as soon as the outcome is out, before the drop of the probe is over. The plan of the send stays, so its
    /// connection evicts at the ceiling, or its pin holds when it has a route.
    #[test]
    fn the_end_of_a_dropped_probe_leaves_the_plan_of_the_next_dialer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            for route in [None, Some(a_route())] {
                let pinned = route.is_some();
                let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
                let admission = SignalAdmission::new(1);
                pool.set_admission(admission.clone());
                let _gate = pool.hold_next_dial();
                let mut probe = Box::pin(pool.probe_connection(server));
                let started = probe.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                assert!(started.is_pending(), "the dial of the probe is held");
                let member = testing::endpoint_id(7);
                admission.note_success(member);

                let super::registration::Registration::Waiter(mut outcome) =
                    pool.register_dial(server)
                else {
                    panic!("the probe is the dialer");
                };
                // the waker of the waiter, and this test, which reads the place
                let next = Arc::new(NextDialer {
                    pool: pool.clone(),
                    peer: server,
                    route,
                    place: Mutex::new(None),
                });
                let waker = Waker::from(Arc::clone(&next));
                let mut ended = std::pin::pin!(outcome.changed());
                let waiting = ended.as_mut().poll(&mut Context::from_waker(&waker));
                assert!(waiting.is_pending(), "the dial of the probe goes on");
                drop(probe);

                let place = next.place.lock().expect("place").take();
                assert!(
                    matches!(place, Some(super::registration::Registration::Dialer(_))),
                    "the send is the next dialer"
                );
                let opened = admission
                    .lock()
                    .ceiling
                    .register_quic(server, Instant::now());
                let evicted = if pinned { vec![] } else { vec![member] };
                assert_eq!(
                    (opened.evict, admission.is_pinned(server)),
                    (evicted, pinned),
                    "the connection of the send follows its own plan, with a route: {pinned}"
                );
                drop(place);
                router.shutdown().await.expect("shutdown");
                client.close().await;
            }
        });
    }

    /// The route of a pinned connection is gone, but the peer became a gossip neighbor: it is a
    /// direct peer now, and its connection is not closed for the route.
    #[test]
    fn a_connection_of_a_peer_that_is_no_longer_pinned_is_not_closed_for_its_route() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(300), Duration::from_secs(8)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let connection = pool.warm_or_dial(server).await.expect("dial");
            admission.plan_dial(server, true, super::super::ceiling::DialReason::Demand);
            admission.note_connection(&connection);
            assert!(admission.is_pinned(server), "the ledger pins the peer");
            admission.set_neighbors(&HashSet::from([server]));
            assert!(
                !pool.close_pinned(server).await && connection.close_reason().is_none(),
                "the ledger does not pin the peer any more: the connection stays"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A probe is a dial that no send asked for. It takes a free unit and never the last one at the
    /// ceiling: it is refused and evicts nobody. With a free unit it dials.
    #[test]
    fn a_probe_at_the_ceiling_dials_nobody() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            assert!(
                !pool.has_room_for_unprompted_dial(server),
                "a ceiling of 1 with 1 unit has no room"
            );

            let probe = pool.probe_connection(server).await;
            assert!(
                probe.is_err_and(|error| error.to_string().contains("at its ceiling")),
                "a probe at the ceiling is refused"
            );

            let roomy = SignalAdmission::new(2);
            roomy.note_success(testing::endpoint_id(7));
            let (roomy_pool, roomy_server, router_two, client_two) =
                pool_with_idle(Duration::from_secs(300)).await;
            roomy_pool.set_admission(roomy);
            assert!(
                roomy_pool.probe_connection(roomy_server).await.is_ok(),
                "a probe with a free unit dials"
            );
            router.shutdown().await.expect("shutdown");
            router_two.shutdown().await.expect("shutdown");
            client.close().await;
            client_two.close().await;
        });
    }

    /// The route of a pinned connection is gone: the connection closes, and a direct connection
    /// of the same pool is left alone.
    #[test]
    fn a_pinned_connection_closes_when_its_route_is_gone_and_a_direct_one_stays() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(300), Duration::from_secs(8)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let connection = pool.warm_or_dial(server).await.expect("dial");
            assert!(
                !pool.close_pinned(server).await && connection.close_reason().is_none(),
                "a direct connection stays"
            );
            admission.plan_dial(server, true, super::super::ceiling::DialReason::Demand);
            admission.note_connection(&connection);
            assert!(
                pool.close_pinned(server).await,
                "a pinned connection closes"
            );
            assert!(
                closed_as_idle(&connection) && pool.inner.conns.lock().await.is_empty(),
                "and leaves the pool, so that the next send is cold"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    #[test]
    fn a_pooled_connection_nothing_sends_on_is_closed_after_the_idle_timeout() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(8)).await;
            let connection = pool.warm_or_dial(server).await.expect("dial");
            time::pause();

            advance_secs(6).await;
            assert!(
                connection.close_reason().is_none() && pool.connection(server).is_some(),
                "inside the idle timeout the connection stays pooled"
            );

            advance_secs(6).await;
            assert!(
                pool.inner.conns.lock().await.is_empty(),
                "an unused connection leaves the pool"
            );
            assert!(
                closed_as_idle(&connection),
                "and is closed, not just dropped"
            );

            time::resume();
            pool.warm_or_dial(server).await.expect("a send dials again");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A peer that answers each frame by its first byte. A frame that starts with `a` gets no answer
    /// at all, or `NOT_TAKEN` when `refuse_a` is set. Any other frame is held, committed and
    /// acknowledged.
    #[derive(Debug, Clone, Copy)]
    struct Picky {
        refuse_a: bool,
    }

    impl protocol::ProtocolHandler for Picky {
        async fn accept(
            &self,
            connection: endpoint::Connection,
        ) -> Result<(), protocol::AcceptError> {
            use super::super::unicast_acceptor::{HELD, NOT_TAKEN};

            let refuse_a = self.refuse_a;
            let mut streams = task::JoinSet::new();
            while let Ok((mut ack, mut recv)) = connection.accept_bi().await {
                streams.spawn(async move {
                    let mut prefix = [0u8; 4];
                    recv.read_exact(&mut prefix).await.ok()?;
                    let mut frame = vec![0u8; usize::try_from(u32::from_be_bytes(prefix)).ok()?];
                    recv.read_exact(&mut frame).await.ok()?;
                    if frame.first() == Some(&b'a') {
                        if refuse_a {
                            ack.reset(NOT_TAKEN.into()).ok()?;
                        } else {
                            let () = future::pending().await;
                        }
                        return Some(());
                    }
                    ack.write_all(&[HELD]).await.ok()?;
                    recv.read_to_end(0).await.ok()?;
                    ack.finish().ok()?;
                    ack.stopped().await.ok()?;
                    Some(())
                });
            }
            Ok(())
        }
    }

    /// **A caller that waits for the dial of another is not held up by the frame of the dialer.** The
    /// dialer sends a frame that the peer never answers, and its send waits for the whole wait of a
    /// send. The waiter wanted a connection, and it has one as soon as the dial is ready: it sends its
    /// own frame, and the peer takes it. Before, the dialer told its waiters only when its own send
    /// ended, so every frame behind it waited for the verdict of a frame that was not its own.
    #[test]
    fn a_waiter_sends_its_own_frame_while_the_frame_of_its_dialer_waits_for_the_peer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) =
                pool_serving(Duration::from_secs(600), Picky { refuse_a: false }).await;
            let dialer = pool.register_dial(server);
            let waiter = pool.register_dial(server);
            let first = pool.send_registered(dialer, server, bytes::Bytes::from_static(b"a frame"));
            let second =
                pool.send_registered(waiter, server, bytes::Bytes::from_static(b"b frame"));
            tokio::pin!(first);

            let outcome = tokio::select! {
                _ = &mut first => panic!("the frame that the peer never answers ended at once"),
                outcome = time::timeout(Duration::from_secs(5), second) => outcome,
            };

            assert!(
                matches!(outcome, Ok(Ok(()))),
                "the waiter did not deliver its own frame while the frame of its dialer waited: {outcome:?}"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A caller that waits for the dial of another gets the verdict of its own frame.** The peer
    /// refuses the frame of the dialer and takes the frame of the waiter. The dialer says "not
    /// delivered", and the waiter says "delivered": before, the waiter got the error of the frame of
    /// the dialer, and its own frame was never sent.
    #[test]
    fn a_waiter_delivers_its_own_frame_when_the_frame_of_its_dialer_is_refused() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) =
                pool_serving(Duration::from_secs(600), Picky { refuse_a: true }).await;
            let dialer = pool.register_dial(server);
            let waiter = pool.register_dial(server);
            let first = pool.send_registered(dialer, server, bytes::Bytes::from_static(b"a frame"));
            let second =
                pool.send_registered(waiter, server, bytes::Bytes::from_static(b"b frame"));

            let (first, second) = tokio::join!(first, second);

            assert!(first.is_err(), "the peer refused the frame of the dialer");
            assert!(
                second.is_ok(),
                "the waiter got the verdict of the frame of its dialer: {second:?}"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A connection that dies right after the dial published it costs one new dial, not one for
    /// each waiter.** Four callers send to a cold peer: one is the dialer and three wait for it. The
    /// connection is closed after the dialer made it ready and before it published. The dialer sends
    /// on a lost connection and dials again, and the waiters find the pool cold: they take a new place
    /// behind that dial. All four frames arrive, and the pool made two dials, the first and the
    /// second, and not one for each waiter.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn waiters_of_a_connection_that_dies_after_the_publish_make_one_new_dial_together() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) =
                pool_serving(Duration::from_secs(600), Picky { refuse_a: false }).await;
            let (reached, release) = pool.hold_next_outcome(server);
            let sends: Vec<_> = (0..4)
                .map(|index| {
                    let registration = pool.register_dial(server);
                    let frame = bytes::Bytes::from(format!("b frame {index}"));
                    pool.send_registered(registration, server, frame)
                })
                .collect();
            let lose = async {
                reached.await.expect("the dialer holds its outcome");
                let connection = pool
                    .connection(server)
                    .expect("the dialer pooled a connection");
                connection.close(0u32.into(), b"lost");
                pool.inner.conns.lock().await.remove(&server);
                drop(release);
            };

            let (outcomes, ()) = tokio::join!(join_all(sends), lose);

            for outcome in outcomes {
                outcome.expect("each caller delivers its own frame");
            }
            assert_eq!(
                pool.dials_to(server),
                2,
                "the first dial, and one new dial for the dialer and the three waiters"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A probe and a send to one cold peer at once make one dial.** The probe is not a send: it
    /// plans its dial as a courtesy. Both ask the pool for a connection to the same peer, and the
    /// peer is dialed once, by whoever asked first.
    #[test]
    fn a_probe_and_a_send_to_one_cold_peer_at_once_make_one_dial() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) =
                pool_serving(Duration::from_secs(600), Picky { refuse_a: false }).await;

            let probe = pool.probe_connection(server);
            let send = pool.dial_or_warm_send(server, bytes::Bytes::from_static(b"b frame"));
            let (connection, delivered) = tokio::join!(probe, send);

            connection.expect("the probe has a connection");
            delivered.expect("the send is delivered");
            assert_eq!(
                pool.dials_to(server),
                1,
                "one dial for the probe and the send"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A dial that fails reaches every caller that waited for it, a probe included, with the error
    /// of the dial.** Four sends and one probe ask for a peer that is not there. The peer is dialed
    /// once, and each caller says why: none of them meets the cooldown of the dial that it waited for.
    #[test]
    fn callers_of_a_dial_that_fails_make_one_dial_and_each_gets_its_error() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let gone = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint");
            let address = gone.addr();
            let peer = gone.id();
            gone.close().await;
            let client = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint");
            lookup::add_peer_addr(&lookup::address_book(&client), address);
            let pool =
                super::UnicastPool::with_idle(client.clone(), false, Duration::from_secs(600));
            time::pause();

            let probe = pool.probe_connection(peer);
            let sends: Vec<_> = (0..4)
                .map(|index| {
                    let registration = pool.register_dial(peer);
                    let frame = bytes::Bytes::from(format!("b frame {index}"));
                    pool.send_registered(registration, peer, frame)
                })
                .collect();
            let (probed, sent) = tokio::join!(probe, join_all(sends));

            let mut errors: Vec<String> = sent
                .into_iter()
                .map(|outcome| format!("{:#}", outcome.expect_err("the peer is not there")))
                .collect();
            errors.push(format!("{:#}", probed.expect_err("the peer is not there")));
            assert_eq!(pool.dials_to(peer), 1, "one dial for the five callers");
            let first = errors[0].clone();
            assert!(
                errors.iter().all(|error| *error == first),
                "each caller got the error of the dial: {errors:?}"
            );
            client.close().await;
        });
    }

    /// **A courtesy reply that waited for a dial evicts nobody.** The dialer is dropped, and the courtesy reply takes
    /// its place. At the ceiling with no route it has no dial, as a courtesy reply that asks first.
    #[test]
    fn a_courtesy_reply_in_the_place_of_a_dropped_dialer_dials_nobody_at_the_ceiling() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission);
            let dialer = pool.register_dial(server);
            let reply = bytes::Bytes::from_static(b"hi");
            assert!(
                pool.dial_and_send_in_background(server, reply, || None)
                    .await,
                "the reply waits for the dial"
            );
            wait_until(|| pool.waiting_callers() == 1).await;

            drop(dialer);
            wait_until(|| pool.waiting_callers() == 0).await;
            wait_until(|| !pool.is_dialing(server)).await;

            assert_eq!(pool.dials_to(server), 0, "dials of the courtesy reply");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A courtesy reply takes the connection that another caller opened after its own was lost.** The peer is an
    /// extra at a full ceiling, so no new dial has a place, and the open connection needs none.
    #[test]
    fn a_courtesy_reply_at_the_ceiling_is_sent_again_on_an_open_connection() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            pool.warm_or_dial(server)
                .await
                .expect("another caller opens a connection");
            let admission = SignalAdmission::new(1);
            admission.note_success(testing::endpoint_id(7));
            pool.set_admission(admission.clone());
            let dials = pool.dials_to(server);
            let reply = bytes::Bytes::from_static(b"hi");
            let lost = anyhow::anyhow!("the first connection was lost");

            let sent = pool
                .redial_and_send(server, reply, Asker::Courtesy, &lost)
                .await;

            let units = admission.direct_units();
            router.shutdown().await.expect("shutdown");
            client.close().await;
            assert!(
                sent.is_ok(),
                "an open connection takes the frame, with no place for a dial: {sent:?}"
            );
            assert_eq!(pool.dials_to(server), dials, "the reply dials nobody");
            assert_eq!(units, 1, "the reply takes no unit");
        });
    }

    /// **A probe that waited for a dial evicts nobody.** The ceiling fills while the probe waits,
    /// then the dialer drops: at the ceiling the probe must not take over and dial.
    #[test]
    fn a_probe_in_the_place_of_a_dropped_dialer_dials_nobody_at_the_ceiling() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(300)).await;
            let admission = SignalAdmission::new(1);
            pool.set_admission(admission.clone());
            let dialer = pool.register_dial(server);
            let probe = {
                let pool = pool.clone();
                tokio::spawn(async move { pool.probe_connection(server).await })
            };
            wait_until(|| pool.waiting_callers() == 1).await;
            admission.set_neighbors(&HashSet::from([testing::endpoint_id(7)]));

            drop(dialer);
            let outcome = probe.await.expect("the probe task ends");
            let dials = pool.dials_to(server);
            router.shutdown().await.expect("shutdown");
            client.close().await;
            assert!(
                outcome.is_err(),
                "a probe at the ceiling must not take over a dropped dialer: {outcome:?}"
            );
            assert_eq!(dials, 0, "dials of the probe");
        });
    }

    /// **A probe at a full node waits for the dial that is in flight, and ends with it.** The dial of a send to a peer
    /// that never answers runs into its own timeout. The probe makes no dial, and its wait is not longer.
    #[test]
    fn a_probe_behind_a_dial_at_a_full_node_ends_with_that_dial() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::admission::SignalAdmission;
                let (pool, peer, endpoint, _silent) = pool_with_silent_peer().await;
                let admission = SignalAdmission::new(1);
                admission.note_success(testing::endpoint_id(7));
                pool.set_admission(admission);
                let sending = pool.clone();
                let dialer = tokio::spawn(async move {
                    let frame = bytes::Bytes::from_static(b"one");
                    sending.dial_and_send(peer, frame).await
                });
                wait_until(|| pool.dials_to(peer) == 1).await;

                let limit = super::DIAL_TIMEOUT + Duration::from_secs(1);
                let probe = time::timeout(limit, pool.probe_connection(peer))
                    .await
                    .expect("the wait of the probe ends with the dial");
                let refusal = probe.expect_err("nobody answers").to_string();
                let sent = dialer.await.expect("the send ends");
                endpoint.close().await;

                assert!(sent.is_err(), "the peer never answers the send");
                assert_ne!(
                    refusal,
                    super::timeouts::AT_CEILING,
                    "the probe waited for the dial"
                );
                assert_eq!(pool.dials_to(peer), 1, "the probe dials nobody");
            },
        );
    }

    /// **A courtesy reply with a route whose unit was taken while its dial ran evicts nobody.**
    /// One unit is free when the courtesy reply plans its dial with a route, so it takes a direct
    /// plan. A neighbor then fills the ceiling before the dial completes. When the connection opens,
    /// the existing non-neighbor unit must stay open and the courtesy connection must be an extra.
    #[test]
    fn a_courtesy_reply_with_a_route_whose_unit_was_taken_evicts_nobody() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::admission::SignalAdmission;
                use iroh::endpoint::Connection;
                use iroh::protocol::{AcceptError, ProtocolHandler, Router};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }

                let bind_server = || async {
                    let builder = iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled);
                    builder.bind().await.expect("server")
                };
                let admission = SignalAdmission::new(2);
                let victim_server: iroh::Endpoint = bind_server().await;
                let victim_router = Router::builder(victim_server.clone())
                    .accept(super::super::UNICAST_ALPN, Hold)
                    .spawn();
                let target_server: iroh::Endpoint = bind_server().await;
                let target_router = Router::builder(target_server.clone())
                    .accept(super::super::UNICAST_ALPN, Hold)
                    .spawn();
                let client_builder = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(admission.connection_hook());
                let client: iroh::Endpoint = client_builder.bind().await.expect("client");
                let book = lookup::address_book(&client);
                lookup::add_peer_addr(&book, victim_server.addr());
                lookup::add_peer_addr(&book, target_server.addr());

                let pool = super::UnicastPool::new(client.clone(), true);
                pool.set_admission(admission.clone());
                let victim_connection: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("victim connection");
                assert_eq!(admission.direct_units(), 1, "victim holds unit 1");

                let gate = pool.hold_next_dial();
                let target_id = target_server.id();
                let started: bool = pool
                    .dial_and_send_in_background(
                        target_id,
                        bytes::Bytes::from_static(b"hi"),
                        || Some(a_route()),
                    )
                    .await;
                wait_until(|| pool.is_dialing(target_server.id())).await;
                admission.set_neighbors(&HashSet::from([testing::endpoint_id(1)]));
                let units_before = admission.direct_units();

                gate.notify_one();
                wait_until(|| !pool.is_dialing(target_server.id())).await;

                let victim_closed = victim_connection.close_reason();
                let target_is_extra = admission.is_extra(target_server.id());
                let units_after = admission.direct_units();

                victim_router.shutdown().await.expect("shutdown victim");
                target_router.shutdown().await.expect("shutdown target");
                client.close().await;

                assert!(
                    started,
                    "courtesy reply with a route starts when 1 unit is free"
                );
                assert_eq!(
                    units_before, 2,
                    "a neighbor fills unit 2 while the courtesy dial runs"
                );
                assert!(
                    victim_closed.is_none(),
                    "courtesy dial with a route evicted victim: {victim_closed:?}"
                );
                assert!(
                    target_is_extra,
                    "courtesy connection at a full ceiling must be an extra"
                );
                assert_eq!(units_after, 2, "units stay at the ceiling");
            },
        );
    }

    #[derive(Debug, Clone, Copy)]
    struct HoldConnection;

    impl protocol::ProtocolHandler for HoldConnection {
        async fn accept(
            &self,
            connection: endpoint::Connection,
        ) -> Result<(), protocol::AcceptError> {
            connection.closed().await;
            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    struct RecordFrames {
        // shared between the test handler and the assertions
        frames: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    impl protocol::ProtocolHandler for RecordFrames {
        async fn accept(
            &self,
            connection: endpoint::Connection,
        ) -> Result<(), protocol::AcceptError> {
            while let Ok((acknowledgement, stream)) = connection.accept_bi().await {
                if let Some(frame) =
                    super::super::unicast_acceptor::receive_for_test(acknowledgement, stream).await
                {
                    self.frames.lock().expect("frames").push(frame);
                }
            }
            Ok(())
        }
    }

    /// An endpoint of the loopback, with the `hook` of an admission table if it has one.
    async fn node(hook: Option<ConnectionHook>) -> iroh::Endpoint {
        let builder =
            iroh::Endpoint::builder(presets::Minimal).relay_mode(iroh::RelayMode::Disabled);
        let builder = match hook {
            Some(hook) => builder.hooks(hook),
            None => builder,
        };
        builder.bind().await.expect("an endpoint")
    }

    /// **A send to a peer that connected to a full node takes no place of a member.** The inbound connection of the peer
    /// is an extra. The send dials a connection of its own, or goes over one that is open. The frame arrives, the idle
    /// member stays, and the peer is still an extra.
    #[test]
    fn a_send_to_a_peer_with_an_inbound_extra_takes_no_place_of_a_member() {
        use super::super::admission::SignalAdmission;
        use iroh::protocol::Router;

        let guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::run_multi_thread(guard, 2, async {
            for is_open in [false, true] {
                let row = format!("a connection of this node is open: {is_open}");
                let admission = SignalAdmission::new(1);
                let member = testing::endpoint_id(7);
                admission.note_success(member);
                let client: iroh::Endpoint = node(Some(admission.connection_hook())).await;
                let full = Router::builder(client.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                // shared between the test handler and the assertions
                let frames = Arc::new(Mutex::new(Vec::new()));
                let record = RecordFrames {
                    frames: Arc::clone(&frames),
                };
                let server: iroh::Endpoint = node(None).await;
                let peer = server.id();
                lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
                let asking = server.connect(client.addr(), super::super::UNICAST_ALPN);
                let inbound = asking.await.expect("the peer connects");
                let asker = Router::builder(server).accept(super::super::UNICAST_ALPN, record);
                let asker = asker.spawn();
                wait_until(|| admission.is_extra(peer)).await;

                let pool = super::UnicastPool::new(client.clone(), true);
                pool.set_admission(admission.clone());
                if is_open {
                    let busy = admission.busy(member);
                    pool.warm_or_dial(peer).await.expect("dial");
                    assert!(admission.is_extra(peer), "no unit was free: {row}");
                    drop(busy);
                }
                let frame = bytes::Bytes::from_static(b"send");
                let sent = pool.dial_or_warm_send(peer, frame).await;

                assert!(sent.is_ok(), "the send failed: {sent:?}; {row}");
                wait_until(|| !frames.lock().expect("frames").is_empty()).await;
                assert_eq!(pool.dials_to(peer), 1, "the dials of this node; {row}");
                assert!(
                    admission.last_use(member).is_some(),
                    "the idle member went; {row}"
                );
                assert!(admission.is_extra(peer), "the peer took a unit; {row}");
                assert_eq!(admission.direct_units(), 1, "the units; {row}");

                drop(inbound);
                asker.shutdown().await.expect("shutdown");
                full.shutdown().await.expect("shutdown");
            }
        });
    }

    /// **A send waiting on an unprompted dial at a full ceiling rides the extra and evicts nobody.**
    /// The waiter does not change the dial kind to demand: when a neighbor fills the ceiling while
    /// the unprompted dial runs, the connection becomes an extra, the existing direct peer stays
    /// open, and the waiting send delivers its frame over that extra connection.
    #[test]
    fn a_send_waiting_on_an_unprompted_dial_at_the_ceiling_delivers_over_the_extra_and_evicts_nobody()
     {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::admission::SignalAdmission;
                use iroh::endpoint::Connection;
                use iroh::protocol::Router;

                let bind_server = || async {
                    let builder = iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled);
                    builder.bind().await.expect("server")
                };
                let admission = SignalAdmission::new(2);
                let victim_server: iroh::Endpoint = bind_server().await;
                let victim_router = Router::builder(victim_server.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                // shared between the test handler and the assertions
                let frames = Arc::new(Mutex::new(Vec::new()));
                let target_server: iroh::Endpoint = bind_server().await;
                let target_router: Router = Router::builder(target_server.clone())
                    .accept(
                        super::super::UNICAST_ALPN,
                        RecordFrames {
                            frames: Arc::clone(&frames),
                        },
                    )
                    .spawn();
                let client_builder = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(admission.connection_hook());
                let client: iroh::Endpoint = client_builder.bind().await.expect("client");
                let book = lookup::address_book(&client);
                lookup::add_peer_addr(&book, victim_server.addr());
                lookup::add_peer_addr(&book, target_server.addr());

                let pool = super::UnicastPool::new(client.clone(), true);
                pool.set_admission(admission.clone());
                let victim_connection: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("victim connection");
                let units_start = admission.direct_units();

                let gate = pool.hold_next_dial();
                let target_id = target_server.id();
                let started: bool = pool
                    .dial_and_send_in_background(
                        target_id,
                        bytes::Bytes::from_static(b"courtesy"),
                        || None,
                    )
                    .await;
                wait_until(|| pool.is_dialing(target_server.id())).await;

                let registration = pool.register_planned_dial(target_server.id(), || None);
                let send_task = {
                    let pool = pool.clone();
                    let target = target_server.id();
                    tokio::spawn(async move {
                        pool.send_registered(
                            registration,
                            target,
                            bytes::Bytes::from_static(b"demand"),
                        )
                        .await
                    })
                };
                wait_until(|| pool.waiting_callers() == 1).await;

                admission.set_neighbors(&HashSet::from([testing::endpoint_id(1)]));
                gate.notify_one();
                let send_outcome = send_task.await.expect("send task ends");
                wait_until(|| !pool.is_dialing(target_server.id())).await;

                let victim_closed = victim_connection.close_reason();
                let target_is_extra = admission.is_extra(target_server.id());
                let units_after = admission.direct_units();
                // The server ends the stream before it records the frame, so the send can return first.
                let recorded = || {
                    let frames = frames.lock().expect("frames");
                    frames.iter().any(|frame| frame.as_slice() == b"demand")
                };
                let delivered = time::timeout(Duration::from_secs(5), async {
                    while !recorded() {
                        time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .is_ok();

                victim_router.shutdown().await.expect("shutdown victim");
                target_router.shutdown().await.expect("shutdown target");
                client.close().await;

                assert_eq!(units_start, 1, "victim holds unit 1");
                assert!(started, "courtesy dial starts when 1 unit is free");
                assert!(
                    send_outcome.is_ok(),
                    "waiting send must deliver over the extra connection: {send_outcome:?}"
                );
                assert!(delivered, "server must receive the waiting send frame");
                assert!(
                    victim_closed.is_none(),
                    "waiting send on unprompted dial evicted victim: {victim_closed:?}"
                );
                assert!(
                    target_is_extra,
                    "connection stays an extra at a full ceiling"
                );
                assert_eq!(units_after, 2, "units stay at the ceiling");
            },
        );
    }

    /// **A demand dial that ended with no connection leaves no entry in the ledger.**
    /// The demand dial plans while the peer holds a unit (`Demand { unit: false }`), then ends
    /// without a connection (its guard drops). A later unprompted dial to that peer at the
    /// ceiling must become an extra and evict nobody.
    #[test]
    fn a_demand_dial_that_ended_with_no_connection_leaves_no_entry() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::admission::SignalAdmission;
                use iroh::endpoint::Connection;
                use iroh::protocol::Router;

                let bind_server = || async {
                    let builder = iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled);
                    builder.bind().await.expect("server")
                };
                let admission = SignalAdmission::new(2);
                let victim_server: iroh::Endpoint = bind_server().await;
                let victim_router = Router::builder(victim_server.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                let target_server: iroh::Endpoint = bind_server().await;
                let target_router = Router::builder(target_server.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                let client_builder = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(admission.connection_hook());
                let client: iroh::Endpoint = client_builder.bind().await.expect("client");
                let book = lookup::address_book(&client);
                lookup::add_peer_addr(&book, victim_server.addr());
                lookup::add_peer_addr(&book, target_server.addr());

                let pool = super::UnicastPool::new(client.clone(), true);
                pool.set_admission(admission.clone());
                let victim_connection: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("victim connection");
                let target_id = target_server.id();
                // Target holds a unit as a neighbor, so plan_dial records Demand { unit: false }.
                admission.set_neighbors(&HashSet::from([target_id]));
                let abandoned = pool.register_planned_dial(target_id, || None);
                drop(abandoned);
                admission.set_neighbors(&HashSet::new());

                let gate = pool.hold_next_dial();
                let started: bool = pool
                    .dial_and_send_in_background(
                        target_id,
                        bytes::Bytes::from_static(b"hi"),
                        || None,
                    )
                    .await;
                wait_until(|| pool.inner.dial_gate.lock().expect("gate").is_none()).await;
                admission.set_neighbors(&HashSet::from([testing::endpoint_id(1)]));

                gate.notify_one();
                wait_until(|| !pool.is_dialing(target_id)).await;

                let victim_closed = victim_connection.close_reason();
                let target_is_extra = admission.is_extra(target_id);
                let units_after = admission.direct_units();

                victim_router.shutdown().await.expect("shutdown victim");
                target_router.shutdown().await.expect("shutdown target");
                client.close().await;

                assert!(started, "courtesy dial starts when 1 unit is free");
                assert!(
                    victim_closed.is_none(),
                    "proactive dial after ended demand dial evicted victim: {victim_closed:?}"
                );
                assert!(
                    target_is_extra,
                    "proactive connection at the ceiling must be an extra"
                );
                assert_eq!(units_after, 2, "units stay at the ceiling");
            },
        );
    }

    /// **An unprompted dial followed by `forget` at the ceiling evicts nobody when it connects.**
    /// While the unprompted dial is in flight, a neighbor fills the ceiling and `forget` runs
    /// (graceful `Left`). Because only the end of the dial removes its ledger entry, a handshake
    /// that still connects becomes an extra and evicts nobody.
    #[test]
    fn an_unprompted_dial_at_the_cap_followed_by_forget_evicts_nobody() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::admission::SignalAdmission;
                use iroh::endpoint::Connection;
                use iroh::protocol::Router;

                let bind_server = || async {
                    let builder = iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled);
                    builder.bind().await.expect("server")
                };
                let admission = SignalAdmission::new(2);
                let victim_server: iroh::Endpoint = bind_server().await;
                let victim_router = Router::builder(victim_server.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                let target_server: iroh::Endpoint = bind_server().await;
                let target_router = Router::builder(target_server.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                let client_builder = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(admission.connection_hook());
                let client: iroh::Endpoint = client_builder.bind().await.expect("client");
                let book = lookup::address_book(&client);
                lookup::add_peer_addr(&book, victim_server.addr());
                lookup::add_peer_addr(&book, target_server.addr());

                let pool = super::UnicastPool::new(client.clone(), true);
                pool.set_admission(admission.clone());
                let victim_connection: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("victim connection");
                assert_eq!(admission.direct_units(), 1, "victim holds unit 1");

                let gate = pool.hold_next_dial();
                let target_id = target_server.id();
                let started: bool = pool
                    .dial_and_send_in_background(
                        target_id,
                        bytes::Bytes::from_static(b"hi"),
                        || None,
                    )
                    .await;
                // Wait until dial_now has read the address and parked at the dial gate.
                wait_until(|| pool.inner.dial_gate.lock().expect("gate").is_none()).await;
                admission.set_neighbors(&HashSet::from([testing::endpoint_id(1)]));
                pool.forget(target_id).await;

                gate.notify_one();
                wait_until(|| !pool.is_dialing(target_id)).await;

                let dials = pool.dials_to(target_id);
                let connected = pool.connection(target_id).is_some();
                let victim_closed = victim_connection.close_reason();
                let target_is_extra = admission.is_extra(target_id);
                let units_after = admission.direct_units();

                victim_router.shutdown().await.expect("shutdown victim");
                target_router.shutdown().await.expect("shutdown target");
                client.close().await;

                assert!(started, "courtesy dial starts when 1 unit is free");
                assert_eq!(dials, 1, "the held dial must attempt the connect");
                assert!(connected, "the held dial must finish connecting");
                assert!(
                    victim_closed.is_none(),
                    "unprompted dial after forget evicted victim: {victim_closed:?}"
                );
                assert!(
                    target_is_extra,
                    "unprompted connection after forget must stay an extra at the ceiling"
                );
                assert_eq!(units_after, 2, "units stay at the ceiling");
            },
        );
    }

    /// **A probe that waits behind the dial of a send leaves the connection held as used.** The
    /// probe reads the connection with its own hold, which does not turn a connection that a send
    /// opened into a probe hold.
    #[test]
    fn a_probe_that_waits_on_a_send_dial_leaves_the_connection_as_used() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) =
                pool_serving(Duration::from_secs(600), Picky { refuse_a: false }).await;

            let gate = pool.hold_next_dial();
            let send = pool.dial_or_warm_send(server, bytes::Bytes::from_static(b"b frame"));
            let probe = async {
                wait_until(|| pool.is_dialing(server)).await;
                pool.probe_connection(server).await
            };
            // The dial of the send is held while the probe asks for the same peer.
            let release = async {
                time::sleep(Duration::from_millis(300)).await;
                gate.notify_one();
            };
            let (delivered, connection, ()) = tokio::join!(send, probe, release);

            delivered.expect("the send is delivered");
            connection.expect("the probe has a connection");
            let hold = pool
                .inner
                .conns
                .lock()
                .await
                .get(&server)
                .map(|pooled| pooled.hold);
            assert!(
                matches!(hold, Some(super::hold::Hold::Used)),
                "the connection of a send stays used, not {hold:?}"
            );
            assert_eq!(pool.dials_to(server), 1, "one dial");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A dialer that is dropped in its dial does not fail the caller that waits for it.** The probe
    /// dials, and its future is dropped while the dial is held, as a task that is aborted. A send that
    /// waited for that dial did not fail to dial: nobody dialed. It takes the place of the dialer, dials
    /// once, and is delivered.
    #[test]
    fn a_dialer_that_is_dropped_in_its_dial_does_not_fail_the_caller_that_waits_for_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) =
                pool_serving(Duration::from_secs(600), Picky { refuse_a: false }).await;

            let _gate = pool.hold_next_dial();
            let dialer = {
                let pool = pool.clone();
                tokio::spawn(async move { pool.probe_connection(server).await })
            };
            wait_until(|| pool.is_dialing(server)).await;
            let waiter = {
                let pool = pool.clone();
                let registration = pool.register_dial(server);
                tokio::spawn(async move {
                    pool.send_registered(
                        registration,
                        server,
                        bytes::Bytes::from_static(b"b frame"),
                    )
                    .await
                })
            };
            wait_until(|| pool.waiting_callers() >= 1).await;
            dialer.abort();
            let _ = dialer.await;

            let delivered = waiter.await.expect("the send task ends");

            assert!(
                delivered.is_ok(),
                "the send failed because another caller was dropped: {delivered:?}"
            );
            assert_eq!(
                pool.dials_to(server),
                1,
                "the send dialed once, in place of the dialer"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A send that waits behind a probe uses the unit that the probe reserved.** The probe reserves
    /// one of the two units for the peer. The other unit is taken while the probe dials, and then a
    /// send to the same peer waits for that dial. The connection takes the reserved unit: it is no
    /// extra, the count is not over the ceiling, and nobody is evicted for the send.
    #[test]
    fn a_send_that_waits_behind_a_probe_uses_the_unit_that_the_probe_reserved() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;

            let (pool, server, router, client) =
                pool_serving(Duration::from_secs(600), Picky { refuse_a: false }).await;
            let admission = SignalAdmission::new(2);
            pool.set_admission(admission.clone());
            let other = testing::endpoint_id(7);

            let gate = pool.hold_next_dial();
            let probe = pool.probe_connection(server);
            let send = async {
                wait_until(|| pool.is_dialing(server)).await;
                admission.note_success(other);
                let registration = pool.register_dial(server);
                pool.send_registered(registration, server, bytes::Bytes::from_static(b"b frame"))
                    .await
            };
            let release = async {
                wait_until(|| pool.waiting_callers() >= 1).await;
                gate.notify_one();
            };
            let (connection, delivered, ()) = tokio::join!(probe, send, release);

            let connection = connection.expect("the probe has a connection");
            delivered.expect("the send is delivered");
            admission.note_connection(&connection);
            assert!(
                !admission.is_extra(server),
                "the connection took the unit that the probe reserved"
            );
            assert_eq!(
                admission.over_ceiling(),
                0,
                "the count is not over the ceiling"
            );
            assert!(
                !admission.is_extra(other),
                "the peer that took the other unit was not evicted for the send"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **No path of one send call is longer than `LONGEST_SEND_CALL`.** The paths are the ones of the
    /// code: a call that dials and dials again after a lost connection (`dial_and_send`), a send on a
    /// warm connection that dials after it was lost (`send_if_warm`, `redial_and_send`), and a caller
    /// that waits for the dial of another, sends its own frame, and dials after a lost connection.
    /// Each is a sum of the named bounds, and the longest is the constant.
    #[test]
    fn no_path_of_a_send_call_is_longer_than_the_longest_send_call() {
        use super::super::probe::NO_PATH_GRACE;
        use super::timeouts::{
            DIAL_TIMEOUT, PATH_SELECT_TIMEOUT, SEND_ANSWER_TIMEOUT, SEND_TIMEOUT,
        };

        let send: Duration = SEND_TIMEOUT + SEND_ANSWER_TIMEOUT * 2;
        let connection: Duration = DIAL_TIMEOUT + PATH_SELECT_TIMEOUT;
        // The grace of an empty path list, the wait on a pooled connection with no allowed path,
        // then the one that replaces it.
        let replaced: Duration = NO_PATH_GRACE + PATH_SELECT_TIMEOUT + connection;
        let paths = [
            (
                "dial_and_send, then redial_and_send",
                connection + send + connection + send,
            ),
            (
                "send_if_warm, then redial_and_send",
                send + connection + send,
            ),
            (
                "a waiter: the connection of its dialer, its own send, then a redial",
                connection + send + connection + send,
            ),
            (
                "a pooled connection replaced before the send, and again before the redial",
                replaced + send + replaced + send,
            ),
        ];

        for (name, length) in paths {
            assert!(
                length <= super::LONGEST_SEND_CALL,
                "{name} takes {length:?}, longer than {:?}",
                super::LONGEST_SEND_CALL
            );
        }
        assert_eq!(
            paths.iter().map(|(_, length)| *length).max(),
            Some(super::LONGEST_SEND_CALL),
            "the constant is the longest path, and no more"
        );
    }

    /// A send to a peer that reads nothing ends. The peer accepts the connection, never accepts a stream and keeps
    /// the connection alive, so no stream gets its acknowledgement: the send ends with the deadline of a send, and
    /// not with a wait without a bound. Each send sits in a task of its own, so a wait without a bound grows the
    /// tasks of the node for as long as the peer answers nothing.
    #[test]
    fn a_send_to_a_peer_that_reads_nothing_ends_within_its_budget() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use iroh::endpoint::Connection;
            use iroh::protocol::{AcceptError, ProtocolHandler};

            #[derive(Debug, Clone, Copy)]
            struct Mute;
            impl ProtocolHandler for Mute {
                async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                    connection.closed().await;
                    Ok(())
                }
            }
            let (pool, server, router, client) = pool_serving(Duration::from_secs(600), Mute).await;
            let connection = pool.warm_or_dial(server).await.expect("dial");
            time::pause();

            let ended = time::timeout(
                super::timeouts::SEND_TIMEOUT + super::timeouts::SEND_ANSWER_TIMEOUT * 2,
                super::unicast_pool::send_one(&connection, b"frame", None, None),
            )
            .await;

            let refusal: String = ended
                .expect("a send to a peer that reads nothing is still waiting, so the wait of a send has no bound")
                .expect_err("a peer that reads nothing acknowledges nothing")
                .to_string();
            assert!(
                refusal.contains(super::timeouts::SEND_TIMED_OUT),
                "the send ended with \"{refusal}\", which is not the deadline of a send"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A write that fails drops the connection it failed on, and not the one that another dial
    /// pooled while it waited. A send that times out holds for `SEND_ANSWER_TIMEOUT`, which is long enough
    /// for a parallel send to replace a dead connection, and an eviction by endpoint id alone would
    /// put that replacement out of the pool as well.
    #[test]
    fn a_write_that_fails_leaves_the_connection_that_a_later_dial_pooled() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(600)).await;
            let dead = pool.warm_or_dial(server).await.expect("dial");
            // The pool must hold a replacement, so the dead connection leaves the map open: a
            // second dial pools the replacement under the same endpoint id.
            pool.inner.conns.lock().await.remove(&server);
            let live = pool.warm_or_dial(server).await.expect("dial again");
            assert_ne!(
                dead.stable_id(),
                live.stable_id(),
                "two dials give two connections"
            );
            dead.close(0u32.into(), b"dead");

            assert!(
                pool.send_marked(server, &dead, b"frame").await.is_err(),
                "the write on the closed connection fails"
            );

            assert_eq!(
                pool.connection(server).map(|pooled| pooled.stable_id()),
                Some(live.stable_id()),
                "the write failed on the closed connection, so the pool keeps the live one"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    #[test]
    fn a_send_restarts_the_idle_timeout() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) = pool_with_idle(Duration::from_secs(8)).await;
            let connection = pool.warm_or_dial(server).await.expect("dial");
            time::pause();

            advance_secs(5).await;
            assert!(
                pool.warm(server).await.is_some(),
                "a send takes the connection"
            );
            advance_secs(5).await;
            assert!(
                connection.close_reason().is_none() && pool.connection(server).is_some(),
                "five seconds after a send is inside the timeout"
            );

            advance_secs(7).await;
            assert!(closed_as_idle(&connection), "then it idles out as well");

            time::resume();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A loopback server that holds every unicast connection open, and a pool
    /// dialed to it with the given idle timeout and probe hold.
    async fn pool_with_holds(
        idle: Duration,
        probe_hold: Duration,
    ) -> (
        super::UnicastPool,
        iroh::EndpointId,
        protocol::Router,
        iroh::Endpoint,
    ) {
        use iroh::endpoint::Connection;
        use iroh::protocol::{AcceptError, ProtocolHandler, Router};

        #[derive(Debug, Clone, Copy)]
        struct Hold;
        impl ProtocolHandler for Hold {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                connection.closed().await;
                Ok(())
            }
        }
        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(super::super::UNICAST_ALPN, Hold)
            .spawn();
        let client = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
        let pool = super::UnicastPool::with_timeouts(client.clone(), false, idle, probe_hold);
        (pool, server.id(), router, client)
    }

    /// The connection of a direct-path probe is not a send: it counts as no use,
    /// and is closed a fixed hold after the probe ends, long before the idle
    /// timeout, unless a send takes it first.
    #[test]
    fn a_probe_connection_is_closed_after_the_hold_unless_a_send_takes_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client) =
                pool_with_holds(Duration::from_secs(80), Duration::from_secs(8)).await;
            let connection = pool.probe_connection(server).await.expect("dial");
            assert!(
                pool.used_connection(server).is_none(),
                "a probe is not a send"
            );
            pool.probe_done(server).await;
            time::pause();

            advance_secs(6).await;
            assert!(
                connection.close_reason().is_none() && pool.connection(server).is_some(),
                "inside the hold the probe connection stays, so the graft can form on it"
            );
            advance_secs(6).await;
            assert!(
                pool.inner.conns.lock().await.is_empty(),
                "after the hold the connection leaves the pool"
            );
            assert!(
                closed_as_idle(&connection),
                "and is closed, not just dropped"
            );

            time::resume();
            let probed = pool.probe_connection(server).await.expect("probe again");
            pool.probe_done(server).await;
            time::pause();
            advance_secs(5).await;
            assert!(
                pool.warm_or_dial(server).await.is_ok(),
                "a send takes the probe connection"
            );
            assert!(pool.used_connection(server).is_some(), "and now it is used");
            advance_secs(20).await;
            assert!(
                probed.close_reason().is_none(),
                "a used connection follows the idle timeout, not the hold"
            );

            time::resume();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A background dial that ends early — dropped with its runtime here, the
    /// same unwinding a panic in the dial gives — must still clear its
    /// in-flight entry, or every later cold send to that peer is refused.
    #[test]
    fn a_background_dial_dropped_mid_flight_clears_its_in_flight_entry() {
        // The endpoint lives on a runtime of its own, so that dropping the runtime of the dial
        // leaves the endpoint a runtime to close on.
        let _guard = ::habilis_network_test_tracing::init();
        let endpoint_runtime = runtime::Runtime::new().expect("an endpoint runtime");
        let endpoint = endpoint_runtime.block_on(async {
            let builder =
                iroh::Endpoint::builder(presets::Minimal).relay_mode(iroh::RelayMode::Disabled);
            builder.bind().await.expect("bind a loopback endpoint")
        });
        let runtime = runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let silent = net::UdpSocket::bind("127.0.0.1:0").expect("bind a silent socket");
        let bob = iroh::SecretKey::generate().public();
        let pool = runtime.block_on(async {
            let bob_addr = iroh::EndpointAddr::from_parts(
                bob,
                [iroh::TransportAddr::Ip(
                    silent.local_addr().expect("silent addr"),
                )],
            );
            lookup::add_peer_addr(&lookup::address_book(&endpoint), bob_addr);
            let pool = super::UnicastPool::new(endpoint.clone(), false);
            assert!(
                pool.dial_and_send_in_background(bob, bytes::Bytes::new(), || None)
                    .await,
                "a background send is accepted after the dropped dial"
            );
            task::yield_now().await;
            pool
        });

        drop(runtime);

        let still_in_flight = pool.inner.dialing.lock().contains_key(&bob);
        // The dropped runtime also held the driver of the connection that the dial had started. In
        // 1 run of 10 under load no close can drain that connection, and `Endpoint::close` waits
        // for it for good. A drop without a close logs an ERROR, and the drop of the runtime of
        // the endpoint logs a WARN of the network monitor. So when the close does not end, the
        // endpoint and its runtime stay as they are until the process ends.
        let closed = endpoint_runtime.block_on(async {
            time::timeout(Duration::from_secs(5), endpoint.close())
                .await
                .is_ok()
        });
        if !closed {
            mem::forget(pool);
            mem::forget(endpoint);
            mem::forget(endpoint_runtime);
        }
        assert!(
            !still_in_flight,
            "the dropped dial left {bob} marked in flight"
        );
    }

    /// A loopback server that keeps the frame of every unicast stream it is sent, and a pool
    /// dialed to it.
    async fn pool_with_collecting_server() -> (
        super::UnicastPool,
        iroh::EndpointId,
        protocol::Router,
        iroh::Endpoint,
        mpsc::UnboundedReceiver<Vec<u8>>,
    ) {
        use iroh::endpoint::Connection;
        use iroh::protocol::{AcceptError, ProtocolHandler, Router};

        #[derive(Debug, Clone)]
        struct Collect(mpsc::UnboundedSender<Vec<u8>>);
        impl ProtocolHandler for Collect {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                while let Ok((acknowledgement, stream)) = connection.accept_bi().await {
                    if let Some(frame) =
                        super::super::unicast_acceptor::receive_for_test(acknowledgement, stream)
                            .await
                    {
                        let _ = self.0.send(frame);
                    }
                }
                Ok(())
            }
        }
        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let (frames_tx, frames) = mpsc::unbounded_channel();
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(super::super::UNICAST_ALPN, Collect(frames_tx))
            .spawn();
        let client = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
        let pool = super::UnicastPool::new(client.clone(), false);
        (pool, server.id(), router, client, frames)
    }

    /// A pool whose only known peer is an address that nobody answers, so that a dial to it stays
    /// in flight for the whole dial budget. The socket keeps the address silent: drop it last.
    async fn pool_with_silent_peer() -> (
        super::UnicastPool,
        iroh::EndpointId,
        iroh::Endpoint,
        net::UdpSocket,
    ) {
        let silent = net::UdpSocket::bind("127.0.0.1:0").expect("bind a silent socket");
        let bob = iroh::SecretKey::generate().public();
        let endpoint = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .bind()
            .await
            .expect("bind a loopback endpoint");
        let bob_addr = iroh::EndpointAddr::from_parts(
            bob,
            [iroh::TransportAddr::Ip(
                silent.local_addr().expect("silent addr"),
            )],
        );
        lookup::add_peer_addr(&lookup::address_book(&endpoint), bob_addr);
        let pool = super::UnicastPool::new(endpoint.clone(), false);
        (pool, bob, endpoint, silent)
    }

    #[derive(Debug, Clone, Copy)]
    enum Lost {
        NoPath,
        NotAllowed,
    }

    /// Makes the pooled connection of `eid` read as lost, and returns it.
    fn lose(pool: &super::UnicastPool, eid: iroh::EndpointId, how: Lost) -> endpoint::Connection {
        let connection = pool.connection(eid).expect("a pooled connection");
        let mut lost = pool.inner.lost.lock().expect("lost paths");
        let id = connection.stable_id();
        match how {
            Lost::NoPath => {
                lost.pathless.insert(id, u32::MAX);
            }
            Lost::NotAllowed => {
                lost.refused.insert(id);
            }
        }
        connection
    }

    /// The send after a connection lost its path goes out on a new connection, and the peer gets
    /// each frame once.
    fn a_lost_connection_is_replaced(how: Lost) {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async move {
                let (pool, server, router, client, mut frames) =
                    pool_with_collecting_server().await;
                pool.dial_and_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("the first send");
                assert_eq!(next_frame(&mut frames).await, b"one", "the first frame");
                let stale = lose(&pool, server, how);

                pool.dial_and_send(server, bytes::Bytes::from_static(b"two"))
                    .await
                    .expect("the send after the loss");
                assert_eq!(
                    next_frame(&mut frames).await,
                    b"two",
                    "the frame after the loss"
                );
                assert!(frames.try_recv().is_err(), "the peer got each frame once");
                let fresh = pool.connection(server).expect("a new connection");
                assert_ne!(fresh.stable_id(), stale.stable_id(), "a new connection");
                assert!(stale.close_reason().is_some(), "the old one is closed");
                assert_eq!(pool.dials_to(server), 2, "1 dial, and 1 replacement");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    #[test]
    fn a_pooled_connection_with_no_path_is_replaced_at_the_next_send() {
        a_lost_connection_is_replaced(Lost::NoPath);
    }

    #[test]
    fn a_pooled_connection_with_no_allowed_path_is_replaced_after_the_wait() {
        a_lost_connection_is_replaced(Lost::NotAllowed);
    }

    /// A pair that stays with no allowed path dials once more, not once for each send.
    #[test]
    fn a_pair_that_stays_refused_is_not_dialed_again_at_each_send() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, server, router, client, _frames) = pool_with_collecting_server().await;
                pool.dial_and_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("the first send");
                pool.inner.lost.lock().expect("lost paths").every = true;
                for _ in 0..3 {
                    pool.dial_and_send(server, bytes::Bytes::from_static(b"two"))
                        .await
                        .expect_err("no allowed path");
                }
                assert_eq!(pool.dials_to(server), 2, "1 replacement, then none");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A dial that stood still in a freeze says nothing of the peer: the next send dials again at
    /// once. A dial that failed while the node ran starts the cooldown.
    #[test]
    fn a_dial_that_stood_still_starts_no_cooldown() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, bob, endpoint, _silent) = pool_with_silent_peer().await;
                *pool.inner.clock_jump.lock().expect("clock jump") = Duration::from_secs(45);
                pool.dial_and_send(bob, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect_err("nobody answers");
                assert!(!pool.is_cooling(bob).await, "no cooldown after a freeze");

                *pool.inner.clock_jump.lock().expect("clock jump") = Duration::ZERO;
                pool.dial_and_send(bob, bytes::Bytes::from_static(b"two"))
                    .await
                    .expect_err("nobody answers");
                assert!(
                    pool.is_cooling(bob).await,
                    "a failed dial cools the peer down"
                );
                endpoint.close().await;
            },
        );
    }

    /// A path list can read empty for a moment between 2 path events. The connection is not
    /// replaced for that: a frame of another send can be in flight on it.
    #[test]
    fn a_connection_that_reads_no_path_for_a_moment_is_kept() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, server, router, client, mut frames) =
                    pool_with_collecting_server().await;
                pool.dial_and_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("the first send");
                let connection = pool.connection(server).expect("a pooled connection");
                pool.inner
                    .lost
                    .lock()
                    .expect("lost paths")
                    .pathless
                    .insert(connection.stable_id(), 1);

                pool.dial_and_send(server, bytes::Bytes::from_static(b"two"))
                    .await
                    .expect("the send");
                assert_eq!(next_frame(&mut frames).await, b"one", "the first frame");
                assert_eq!(next_frame(&mut frames).await, b"two", "the second frame");
                assert_eq!(pool.dials_to(server), 1, "no replacement");
                assert!(connection.close_reason().is_none(), "still open");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// Only the loop holds a route to a pinned peer, so the pool does not give its connection up:
    /// the send ends with the refusal.
    #[test]
    fn a_pinned_connection_with_no_path_is_not_replaced() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::admission::SignalAdmission;

                let (pool, server, router, client, _frames) = pool_with_collecting_server().await;
                let admission = SignalAdmission::new(1);
                admission.note_success(testing::endpoint_id(7));
                pool.set_admission(admission.clone());
                let connection = pool.warm_or_dial(server).await.expect("dial");
                admission.plan_dial(server, true, super::super::ceiling::DialReason::Demand);
                admission.note_connection(&connection);
                assert!(admission.is_pinned(server), "the premise: a pinned peer");
                lose(&pool, server, Lost::NoPath);

                let error = pool
                    .dial_and_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect_err("no allowed path");
                assert!(
                    format!("{error:#}").contains(RELAY_REFUSED),
                    "the refusal of before: {error:#}"
                );
                assert!(connection.close_reason().is_none(), "the pin keeps it");
                assert_eq!(pool.dials_to(server), 1, "no replacement");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A send that was waiting while another replaced the connection in vain does not replace it
    /// again: 1 dial for both.
    #[test]
    fn a_send_that_waited_through_a_vain_replacement_makes_none() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, server, router, client, _frames) = pool_with_collecting_server().await;
                pool.dial_and_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("the first send");
                {
                    let mut lost = pool.inner.lost.lock().expect("lost paths");
                    lost.every = true;
                    lost.wait = Duration::from_secs(2);
                }
                let late = async {
                    wait_until(|| pool.dials_to(server) == 2).await;
                    // The replacement is in the pool, and its wait has not ended.
                    time::sleep(Duration::from_millis(500)).await;
                    pool.dial_and_send(server, bytes::Bytes::from_static(b"three"))
                        .await
                };
                let (first, second) = tokio::join!(
                    pool.dial_and_send(server, bytes::Bytes::from_static(b"two")),
                    late
                );
                first.expect_err("no allowed path");
                second.expect_err("no allowed path");
                assert_eq!(pool.dials_to(server), 2, "1 replacement for both");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A peer that left takes its vain replacement with it: it may come back with a new path.
    #[test]
    fn a_forgotten_peer_keeps_no_vain_replacement() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let pool = super::UnicastPool::disconnected();
                let bob = testing::endpoint_id(1);
                pool.inner
                    .vain_replacements
                    .lock()
                    .await
                    .note(bob, Instant::now());
                pool.forget(bob).await;
                assert!(
                    !pool
                        .inner
                        .vain_replacements
                        .lock()
                        .await
                        .on_cooldown(&bob, Instant::now()),
                    "the cooldown left with the peer"
                );
            },
        );
    }

    /// The collecting server, but it leaves the second stream that it accepts unread until the
    /// test says so.
    #[derive(Debug, Clone)]
    struct HoldSecond {
        frames: mpsc::UnboundedSender<Vec<u8>>,
        // the handler of the router and the test count the same streams
        streams: Arc<AtomicUsize>,
        // the held stream waits for the test
        release: Arc<Notify>,
    }

    impl protocol::ProtocolHandler for HoldSecond {
        async fn accept(
            &self,
            connection: endpoint::Connection,
        ) -> Result<(), protocol::AcceptError> {
            while let Ok((acknowledgement, stream)) = connection.accept_bi().await {
                let server = self.clone();
                task::spawn(async move {
                    if server.streams.fetch_add(1, Ordering::SeqCst) == 1 {
                        server.release.notified().await;
                    }
                    if let Some(frame) =
                        super::super::unicast_acceptor::receive_for_test(acknowledgement, stream)
                            .await
                    {
                        let _ = server.frames.send(frame);
                    }
                });
            }
            Ok(())
        }
    }

    /// The close of a replacement cuts a send that is in flight on the old connection. It sends
    /// again on the new one: its verdict is true, and the peer takes the frame once.
    #[test]
    fn a_send_in_flight_on_a_replaced_connection_delivers_its_frame_once() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (frames_tx, mut frames) = mpsc::unbounded_channel();
                let handler = HoldSecond {
                    frames: frames_tx,
                    streams: Arc::default(),
                    release: Arc::default(),
                };
                let (streams, release) =
                    (Arc::clone(&handler.streams), Arc::clone(&handler.release));
                let (pool, server, router, client) =
                    pool_serving(Duration::from_secs(600), handler).await;
                pool.dial_and_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("the first send");

                let replacing = async {
                    wait_until(|| streams.load(Ordering::SeqCst) == 2).await;
                    lose(&pool, server, Lost::NoPath);
                    pool.dial_and_send(server, bytes::Bytes::from_static(b"three"))
                        .await
                };
                let (in_flight, replacement) = tokio::join!(
                    pool.dial_and_send(server, bytes::Bytes::from_static(b"two")),
                    replacing
                );
                in_flight.expect("the send in flight is delivered");
                replacement.expect("the send that replaced the connection");
                release.notify_one();

                let mut got = Vec::new();
                for _ in 0..3 {
                    got.push(next_frame(&mut frames).await);
                }
                got.sort();
                assert_eq!(
                    got,
                    [b"one".to_vec(), b"three".to_vec(), b"two".to_vec()],
                    "each frame once"
                );
                time::sleep(Duration::from_millis(500)).await;
                assert!(frames.try_recv().is_err(), "no frame twice");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The pin, the dial cooldown and a vain replacement can each come during the grace of an empty
    /// path list, so the question is asked again after it.
    #[test]
    fn a_replacement_noted_during_the_grace_stops_the_dial() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, server, router, client, _frames) = pool_with_collecting_server().await;
                pool.dial_and_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("the first send");
                lose(&pool, server, Lost::NoPath);
                let meanwhile = async {
                    time::sleep(Duration::from_millis(100)).await;
                    pool.inner
                        .vain_replacements
                        .lock()
                        .await
                        .note(server, Instant::now());
                };
                let (sent, ()) = tokio::join!(
                    pool.dial_and_send(server, bytes::Bytes::from_static(b"two")),
                    meanwhile
                );
                sent.expect_err("no allowed path");
                assert_eq!(pool.dials_to(server), 1, "no replacement");
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    async fn next_frame(frames: &mut mpsc::UnboundedReceiver<Vec<u8>>) -> Vec<u8> {
        time::timeout(Duration::from_secs(10), frames.recv())
            .await
            .expect("a frame arrives in time")
            .expect("the server keeps its channel")
    }

    /// A unicast write is counted in the tally of its own pool, once, under the tag of the frame,
    /// and not in the tally of another loop.
    #[test]
    fn a_unicast_write_is_counted_in_the_sent_bytes() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use crate::daemon::state::{WireOutTally, app_frame_with_tag};

                let (pool, server, router, client, mut frames) =
                    pool_with_collecting_server().await;
                let (ours, other) = (WireOutTally::default(), WireOutTally::default());
                pool.set_tally(ours.clone());
                let frame = app_frame_with_tag("unicast_count_probe");

                pool.dial_or_warm_send(server, bytes::Bytes::from(frame.clone()))
                    .await
                    .expect("the pool sends");

                assert_eq!(next_frame(&mut frames).await, frame, "the frame arrives");
                assert_eq!(
                    ours.tag_bytes("unicast_count_probe"),
                    frame.len() as u64,
                    "the one frame, once"
                );
                assert_eq!(
                    other.tag_bytes("unicast_count_probe"),
                    0,
                    "the tally of another loop does not take the bytes"
                );

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// Two sends to one cold peer share one dial: the second caller waits for the dial in flight
    /// and writes on the connection it made, as a warm send. Each dial is a handshake and a
    /// connection, and the pool keeps only the last one.
    #[test]
    fn a_second_send_during_a_dial_waits_and_writes_warm() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, server, router, client, mut frames) =
                    pool_with_collecting_server().await;

                let (first, second) = tokio::join!(
                    pool.dial_or_warm_send(server, bytes::Bytes::from_static(b"one")),
                    pool.dial_or_warm_send(server, bytes::Bytes::from_static(b"two")),
                );

                first.expect("the dialer sends");
                second.expect("the waiter sends");
                assert_eq!(pool.dial_attempts(), 1, "the second send dialed again");
                let mut got = vec![next_frame(&mut frames).await, next_frame(&mut frames).await];
                got.sort();
                assert_eq!(
                    got,
                    vec![b"one".to_vec(), b"two".to_vec()],
                    "two sends during a dial arrive in order and warm the pool"
                );

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// **A send that registers after a dial published its outcome dials again.**
    ///
    /// The dialer publishes, then its guard leaves the map of dials in flight when it drops. A
    /// register in that gap must not wait on the dial that ended: it would take the old outcome at
    /// once, without a dial of its own.
    #[test]
    fn a_register_after_the_outcome_is_a_new_dialer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, bob, endpoint, _silent) = pool_with_silent_peer().await;

            let super::registration::Registration::Dialer(first) = pool.register_dial(bob) else {
                panic!("the first register of a peer is its dialer");
            };
            first.publish(Err("an old dial failed".to_owned()));
            let second = pool.register_dial(bob);
            let is_dialer = matches!(second, super::registration::Registration::Dialer(_));
            drop(second);
            drop(first);

            assert!(
                is_dialer,
                "a register after the outcome waited on the dial that had ended"
            );
            endpoint.close().await;
        });
    }

    /// **The plan of a dial that published is released before its entry leaves the map.**
    ///
    /// The dial A publishes, so that its entry leaves and B registers and plans a dial of the same
    /// peer. The drop of A must not release the plan by peer: that is the reservation of B, and B
    /// would dial without the unit that its plan holds. With 1 unit, the reservation of B keeps
    /// another peer out until B ends.
    #[test]
    fn the_drop_of_a_dial_that_published_keeps_the_reservation_of_the_next_dial() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::super::admission::SignalAdmission;
            let (pool, bob, endpoint, _silent) = pool_with_silent_peer().await;
            let admission = SignalAdmission::new(1);
            pool.set_admission(admission.clone());

            let first = pool.register_planned_dial(bob, || None);
            if let super::registration::Registration::Dialer(first) = &first {
                first.publish(Err("an old dial failed".to_owned()));
            }
            let second = pool.register_planned_dial(bob, || None);
            drop(first);

            let room_for_another = admission.has_room(testing::endpoint_id(8));
            drop(second);
            endpoint.close().await;
            assert!(
                !room_for_another,
                "the drop of the old dial released the reservation of the new one"
            );
        });
    }

    /// **The guard of an old dial that drops keeps the entry of the new dialer.**
    ///
    /// A third send while the new dial is in flight waits for it, and does not start a second dial.
    #[test]
    fn an_old_dial_that_drops_keeps_the_entry_of_the_new_dialer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, bob, endpoint, _silent) = pool_with_silent_peer().await;

            let old = pool.register_dial(bob);
            if let super::registration::Registration::Dialer(old) = &old {
                old.publish(Err("an old dial failed".to_owned()));
            }
            let new = pool.register_dial(bob);
            drop(old);
            let third = pool.register_dial(bob);
            let is_waiter = matches!(third, super::registration::Registration::Waiter(_));
            drop(third);
            drop(new);

            assert!(
                is_waiter,
                "the drop of the old dial removed the entry of the new dial"
            );
            endpoint.close().await;
        });
    }

    /// Two sends to a peer that nobody serves: the waiter gets the error of the one dial there was,
    /// and does not dial again. The peer is on the dial-failure cooldown afterwards.
    #[test]
    fn a_waiter_gets_the_dial_error_without_a_second_dial() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, bob, endpoint, _silent) = pool_with_silent_peer().await;

            let (first, second) = tokio::join!(
                pool.dial_or_warm_send(bob, bytes::Bytes::new()),
                pool.dial_or_warm_send(bob, bytes::Bytes::new()),
            );

            let first = first.expect_err("the dialer fails");
            let second = second.expect_err("the waiter fails");
            assert_eq!(
                first.to_string(),
                second.to_string(),
                "the waiter gets the text of the dial it waited for"
            );
            assert_eq!(pool.dial_attempts(), 1, "the waiter dialed again");
            assert!(
                pool.is_cooling(bob).await,
                "the failed dial puts the peer on cooldown"
            );

            endpoint.close().await;
        });
    }

    /// A background send during a dial is not dropped: it waits for the dial and is delivered after
    /// it. It does not return `false` and send nothing.
    #[test]
    fn a_background_frame_during_a_dial_is_delivered_after_it() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, server, router, client, mut frames) =
                    pool_with_collecting_server().await;

                let gate = pool.hold_next_dial();
                assert!(
                    pool.dial_and_send_in_background(
                        server,
                        bytes::Bytes::from_static(b"one"),
                        || None
                    )
                    .await,
                    "the first frame starts the dial"
                );
                assert!(
                    pool.dial_and_send_in_background(
                        server,
                        bytes::Bytes::from_static(b"two"),
                        || None
                    )
                    .await,
                    "the second frame waits for the dial instead of being dropped"
                );
                gate.notify_one();

                let mut got = vec![next_frame(&mut frames).await, next_frame(&mut frames).await];
                got.sort();
                assert_eq!(
                    got,
                    vec![b"one".to_vec(), b"two".to_vec()],
                    "a background frame during a dial is delivered after the earlier frame"
                );
                assert_eq!(pool.dial_attempts(), 1, "the second frame dialed again");

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A dialer that is aborted mid-dial hands its place to the callers that wait on it. The cancelled
    /// dialer leaves no entry, and the first waiter wakes at once, long before the dial would have
    /// timed out, and dials in its place. A dial that nobody failed is no error for a waiter. (The
    /// test said that the waiter "gets an error that says the dial was cancelled".)
    #[test]
    fn a_cancelled_dialer_hands_its_place_to_the_callers_that_wait_on_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, bob, endpoint, _silent) = pool_with_silent_peer().await;
            let dialer = tokio::spawn({
                let pool = pool.clone();
                async move { pool.dial_or_warm_send(bob, bytes::Bytes::new()).await }
            });
            let started = Instant::now();
            while !pool.inner.dialing.lock().contains_key(&bob) {
                assert!(
                    started.elapsed() < Duration::from_secs(2),
                    "the dialer never registered"
                );
                time::sleep(Duration::from_millis(5)).await;
            }
            let waiter = tokio::spawn({
                let pool = pool.clone();
                async move { pool.dial_or_warm_send(bob, bytes::Bytes::new()).await }
            });
            wait_until(|| pool.waiting_callers() >= 1).await;

            dialer.abort();
            let _ = dialer.await;

            wait_until(|| pool.is_dialing(bob) && pool.waiting_callers() == 0).await;
            assert!(
                !waiter.is_finished(),
                "the waiter dials in the place of the dialer, and does not end with an error"
            );
            waiter.abort();
            let _ = waiter.await;
            assert!(
                !pool.is_dialing(bob),
                "the entry of the last dialer is gone with it"
            );

            endpoint.close().await;
        });
    }

    /// A test that needs a cold send drops the pooled connection of a peer: the cooldown goes with
    /// it, the address stays, and the next send dials again.
    #[test]
    fn dropping_a_pooled_connection_keeps_the_address_and_clears_the_cooldown() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (pool, server, router, client, mut frames) =
                    pool_with_collecting_server().await;
                assert!(!pool.drop_connection(server).await, "nothing is pooled yet");
                pool.dial_or_warm_send(server, bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("a cold send dials");
                assert_eq!(
                    next_frame(&mut frames).await,
                    b"one".to_vec(),
                    "the first frame after dropping the pooled connection arrives"
                );
                pool.note_dial_failure(server).await;
                assert!(
                    pool.is_cooling(server).await,
                    "the failure put the peer on cooldown"
                );

                assert!(
                    pool.drop_connection(server).await,
                    "a connection was pooled"
                );

                assert!(!pool.is_cooling(server).await, "the cooldown went with it");
                assert!(
                    !pool.drop_connection(server).await,
                    "and now none is pooled"
                );
                pool.dial_or_warm_send(server, bytes::Bytes::from_static(b"two"))
                    .await
                    .expect("the address stays, so the send dials again");
                assert_eq!(
                    next_frame(&mut frames).await,
                    b"two".to_vec(),
                    "the next frame after the drop arrives too"
                );
                assert_eq!(pool.dial_attempts(), 2, "the second send was cold");

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A graceful `Left` forgets the peer's pool slots: the dial cooldown is
    /// cleared so a rejoin dials immediately, and forgetting an unknown
    /// endpoint is a no-op. (Closing a warm `Connection` needs a live
    /// endpoint pair; that path is covered by the network suite.)
    #[test]
    fn forget_clears_the_cooldown_and_tolerates_absence() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let pool = super::UnicastPool::disconnected();
            let bob = testing::endpoint_id(1);
            pool.inner
                .dial_failures
                .lock()
                .await
                .note(bob, Instant::now());

            pool.forget(bob).await;

            assert!(
                pool.inner.dial_failures.lock().await.is_empty(),
                "forget clears the dial failures"
            );
            assert!(
                pool.inner.conns.lock().await.is_empty(),
                "forget clears the pooled connections"
            );
            // Absent endpoint: nothing to drop, nothing panics.
            pool.forget(testing::endpoint_id(2)).await;
        });
    }

    /// A send over a pooled connection is a use of it: the ledger of the ceiling moves its
    /// last use to the end of the send, so the connection of a peer that is being talked to
    /// is not the least recently used.
    /// Two frames sent at once to a peer with no warm connection both arrive. A leaver's mirror of its two
    /// channels is this case.
    #[test]
    fn two_frames_sent_at_once_to_a_cold_peer_both_arrive() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use std::sync::atomic::Ordering;

                use iroh::protocol::Router;

                use super::super::unicast_acceptor::UnicastAcceptor;

                let (tx, mut frames) = mpsc::channel(8);
                let server = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let router = Router::builder(server.clone())
                    .accept(
                        super::super::UNICAST_ALPN,
                        UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                    )
                    .spawn();
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&node), server.addr());
                let pool = super::UnicastPool::new(node.clone(), true);

                // The first dial is held until the second send has started its own dial, so the race is the
                // same on each run: a pool that dials twice replaces the first connection, and its frame is lost.
                let gate = pool.hold_next_dial();
                let first_send = pool.dial_and_send(server.id(), bytes::Bytes::from_static(b"one"));
                let second_send = async {
                    time::sleep(Duration::from_millis(200)).await;
                    pool.dial_and_send(server.id(), bytes::Bytes::from_static(b"two"))
                        .await
                };
                let release = async {
                    time::sleep(Duration::from_millis(600)).await;
                    gate.notify_one();
                };
                let (first, second, ()) = tokio::join!(first_send, second_send, release);
                first.expect("the first send");
                second.expect("the second send");
                let dials = pool.inner.dials_started.load(Ordering::Relaxed);
                assert_eq!(
                    dials, 1,
                    "two sends at once to a cold peer make one dial, not {dials}"
                );

                let mut arrived = 0;
                while arrived < 2 {
                    match time::timeout(Duration::from_secs(5), frames.recv()).await {
                        Ok(Some(_)) => arrived += 1,
                        _ => {
                            panic!("only {arrived} of the 2 frames sent at once arrived within 5 s")
                        }
                    }
                }
                router.shutdown().await.expect("shutdown");
                node.close().await;
                server.close().await;
            },
        );
    }

    /// Waits until `condition` holds, polling every 10 ms, so that a test orders its calls by what the pool shows and
    /// not by a sleep. It fails after 5 s.
    async fn wait_until(mut condition: impl FnMut() -> bool) {
        let started = time::Instant::now();
        while !condition() {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "the pool did not reach the state that the test waits for"
            );
            time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Two probes that dial one cold peer at once share one connection, and it keeps the hold of a probe: `Probing`
    /// while the probes run, and `Probed` once they end. A send is what turns it into `Used`.
    #[test]
    fn two_probes_at_once_leave_the_hold_probing() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::Router;

                use super::super::unicast_acceptor::UnicastAcceptor;
                use super::hold::Hold;

                let (tx, _frames) = mpsc::channel(8);
                let server = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let router = Router::builder(server.clone())
                    .accept(
                        super::super::UNICAST_ALPN,
                        UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                    )
                    .spawn();
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&node), server.addr());
                let pool = super::UnicastPool::new(node.clone(), true);
                let peer = server.id();

                let gate = pool.hold_next_dial();
                let first_probe = pool.probe_connection(peer);
                let second_probe = async {
                    wait_until(|| pool.is_dialing_any()).await;
                    pool.probe_connection(peer).await
                };
                let release = async {
                    wait_until(|| pool.waiting_callers() >= 1).await;
                    gate.notify_one();
                };
                let (one, two, ()) = tokio::join!(first_probe, second_probe, release);
                one.expect("the first probe connection");
                two.expect("the second probe connection");
                let running = pool
                    .inner
                    .conns
                    .lock()
                    .await
                    .get(&peer)
                    .map(|pooled| pooled.hold);
                assert!(
                    matches!(running, Some(Hold::Probing)),
                    "two probes that share a connection leave it probing, not {running:?}"
                );
                pool.probe_done(peer).await;
                let ended = pool
                    .inner
                    .conns
                    .lock()
                    .await
                    .get(&peer)
                    .map(|pooled| pooled.hold);
                assert!(
                    matches!(ended, Some(Hold::Probed(_))),
                    "the connection is probed once the probes end, not {ended:?}"
                );
                router.shutdown().await.expect("shutdown");
                node.close().await;
                server.close().await;
            },
        );
    }

    /// **A forced dial failure waits for the dial that runs.** A dial that passed the cooldown check
    /// before the failure was forced ends with a success, clears the cooldown and pools a connection.
    /// The next send then succeeds instead of meeting the cooldown that the test forced, and the test
    /// is a race. The forced failure takes the dial lock of the peer, so it comes after that dial.
    #[test]
    fn a_forced_dial_failure_waits_for_the_dial_in_flight_and_so_it_stays() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::Router;

                use super::super::unicast_acceptor::UnicastAcceptor;

                let (tx, _frames) = mpsc::channel(8);
                let server = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let router = Router::builder(server.clone())
                    .accept(
                        super::super::UNICAST_ALPN,
                        UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                    )
                    .spawn();
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&node), server.addr());
                let pool = super::UnicastPool::new(node.clone(), true);
                let peer = server.id();

                let gate = pool.hold_next_dial();
                let dial = pool.probe_connection(peer);
                let force = async {
                    wait_until(|| pool.is_dialing_any()).await;
                    let forcing = pool.fail_dial_for_test(peer);
                    tokio::pin!(forcing);
                    let early = time::timeout(Duration::from_millis(300), &mut forcing).await;
                    assert!(
                        early.is_err(),
                        "the forced failure did not wait for the dial that was in flight"
                    );
                    gate.notify_one();
                    forcing.await;
                };
                let (connected, ()) = tokio::join!(dial, force);
                connected.expect("the dial in flight ends with a connection");

                assert!(
                    pool.is_cooling(peer).await,
                    "the dial in flight cleared the cooldown that the test forced"
                );
                assert!(
                    !pool.has_warm(peer).await,
                    "the dial in flight left a pooled connection after the forced failure"
                );
                router.shutdown().await.expect("shutdown");
                node.close().await;
                server.close().await;
            },
        );
    }

    /// A dial that is cancelled leaves no lock behind: the lock of the peer goes when the dial future is dropped, not
    /// only when the dial ends.
    #[test]
    fn a_cancelled_dial_leaves_no_place_behind() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let pool = super::UnicastPool::new(node.clone(), true);
                let peer = testing::endpoint_id(7);
                let _gate = pool.hold_next_dial();
                let sender = pool.clone();
                let task = tokio::spawn(async move {
                    sender
                        .dial_and_send(peer, bytes::Bytes::from_static(b"one"))
                        .await
                });
                time::sleep(Duration::from_millis(300)).await;
                assert!(
                    pool.is_dialing(peer),
                    "a dial that waits holds the place of its peer"
                );
                task.abort();
                let _ = task.await;
                assert!(
                    !pool.is_dialing(peer),
                    "a cancelled dial leaves no place behind"
                );
                node.close().await;
            },
        );
    }

    /// A send that waits on the dial of a probe finds the probe's connection and takes it: the hold becomes `Used`, so
    /// the sweeper does not close a connection that a send used when the probe ends. The first dial is held until the
    /// send waits on its lock, so the order of the two calls comes from the pool, not from a sleep.
    #[test]
    fn a_send_that_waits_on_a_probe_dial_takes_the_connection_as_used() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::Router;

                use super::super::unicast_acceptor::UnicastAcceptor;

                let (tx, mut frames) = mpsc::channel(8);
                let server = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let router = Router::builder(server.clone())
                    .accept(
                        super::super::UNICAST_ALPN,
                        UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                    )
                    .spawn();
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&node), server.addr());
                let pool = super::UnicastPool::new(node.clone(), true);

                let gate = pool.hold_next_dial();
                let probe_dial = pool.probe_connection(server.id());
                let send = async {
                    wait_until(|| pool.is_dialing_any()).await;
                    pool.dial_and_send(server.id(), bytes::Bytes::from_static(b"one"))
                        .await
                };
                let release = async {
                    wait_until(|| pool.waiting_callers() >= 1).await;
                    gate.notify_one();
                };
                let (dialed, outcome, ()) = tokio::join!(probe_dial, send, release);
                dialed.expect("the probe connection");
                outcome.expect("the send");
                let used: bool = pool
                    .inner
                    .conns
                    .lock()
                    .await
                    .get(&server.id())
                    .is_some_and(|pooled| matches!(pooled.hold, super::hold::Hold::Used));
                assert!(
                    used,
                    "a send that used the probe's connection holds it as used"
                );
                assert!(
                    frames.recv().await.is_some(),
                    "the frame of the send arrives"
                );
                router.shutdown().await.expect("shutdown");
                node.close().await;
                server.close().await;
            },
        );
    }

    #[test]
    fn a_send_marks_its_connection_as_used_in_the_ledger() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::Router;

                use super::super::admission::SignalAdmission;
                use super::super::unicast_acceptor::UnicastAcceptor;

                let (tx, _frames) = mpsc::channel(8);
                let server = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let router = Router::builder(server.clone())
                    .accept(
                        super::super::UNICAST_ALPN,
                        UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                    )
                    .spawn();
                let admission = SignalAdmission::new(8);
                let hook = admission.connection_hook();
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(hook)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&node), server.addr());
                let pool = super::UnicastPool::new(node.clone(), true);
                pool.set_admission(admission.clone());

                pool.dial_and_send(server.id(), bytes::Bytes::from_static(b"one"))
                    .await
                    .expect("the first send");
                let first = admission
                    .last_use(server.id())
                    .expect("the ledger holds it");
                time::sleep(Duration::from_millis(300)).await;
                pool.dial_and_send(server.id(), bytes::Bytes::from_static(b"two"))
                    .await
                    .expect("the second send");
                let second = admission
                    .last_use(server.id())
                    .expect("the ledger holds it");

                assert!(second > first, "the second send is a later use");
                router.shutdown().await.expect("shutdown");
                node.close().await;
            },
        );
    }

    /// A peer that evicted us is left alone by the proactive dial of a probe, and a send to
    /// it dials at once.
    #[test]
    fn an_evicting_peer_is_not_probed_but_a_send_dials_it() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::Router;

                use super::super::admission::SignalAdmission;
                use super::super::unicast_acceptor::UnicastAcceptor;

                let (tx, _frames) = mpsc::channel(8);
                let server = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let router = Router::builder(server.clone())
                    .accept(
                        super::super::UNICAST_ALPN,
                        UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                    )
                    .spawn();
                let admission = SignalAdmission::new(8);
                let hook = admission.connection_hook();
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(hook)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&node), server.addr());
                let pool = super::UnicastPool::new(node.clone(), true);
                pool.set_admission(admission.clone());
                admission.note_evicted(server.id());

                assert!(
                    pool.probe_connection(server.id()).await.is_err(),
                    "the probe waits"
                );
                pool.dial_and_send(server.id(), bytes::Bytes::from_static(b"now"))
                    .await
                    .expect("a send dials at once");

                router.shutdown().await.expect("shutdown");
                node.close().await;
            },
        );
    }

    /// The idle close of a pooled connection is the one backstop of the direct connections.
    #[test]
    fn a_pool_closes_an_idle_connection_after_the_one_backstop() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            super::UnicastPool::disconnected().inner.idle,
            tuning::DIRECT_IDLE_BACKSTOP,
            "the idle backstop is the one set on a disconnected pool"
        );
    }

    /// **A frame that the sender drops before the commit is reset, never finished.** A stream that is
    /// dropped finishes by itself, and the finish is the commit: any early return of a send, or a
    /// send task that is cancelled, would have told the peer to take a frame that the user was told
    /// had failed. The peer reads a reset, and takes nothing.
    #[test]
    fn a_frame_that_is_dropped_before_the_commit_is_reset_and_the_peer_takes_nothing() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, server, router, client, mut frames) = pool_with_collecting_server().await;
            let connection = pool.warm_or_dial(server).await.expect("dial");
            let (stream, held) = connection.open_bi().await.expect("open a stream");
            let mut frame = super::outgoing_frame::OutgoingFrame::new(stream, held);
            frame.write(b"frame").await.expect("write");
            frame.held().await.expect("the peer holds the frame");

            drop(frame);

            // The commit of a frame crosses loopback in well under a millisecond: a second is
            // thousands of round trips, so a frame that the peer meant to take is in by then.
            time::sleep(Duration::from_secs(1)).await;
            assert!(
                frames.try_recv().is_err(),
                "the peer took a frame that the sender dropped before the commit"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **The busy mark lasts until the peer has acknowledged the frame.** `finish()` returns while
    /// the frame is still in flight, so a mark that ended there left a connection with a slow reader
    /// open to eviction, with its frame in the air. The send holds the mark until the peer took the
    /// frame, and the send ends then.
    #[test]
    fn a_send_keeps_its_connection_busy_until_the_peer_has_acknowledged_the_frame() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::{AcceptError, ProtocolHandler, Router};

                use super::super::admission::SignalAdmission;

                #[derive(Debug, Clone)]
                struct SlowReader;
                impl ProtocolHandler for SlowReader {
                    async fn accept(
                        &self,
                        connection: endpoint::Connection,
                    ) -> Result<(), AcceptError> {
                        let (acknowledgement, stream) = connection
                            .accept_bi()
                            .await
                            .map_err(AcceptError::from_err)?;
                        time::sleep(Duration::from_millis(800)).await;
                        let _ = super::super::unicast_acceptor::receive_for_test(
                            acknowledgement,
                            stream,
                        )
                        .await;
                        connection.closed().await;
                        Ok(())
                    }
                }

                let server = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                let router = Router::builder(server.clone())
                    .accept(super::super::UNICAST_ALPN, SlowReader)
                    .spawn();
                let admission = SignalAdmission::new(8);
                let hook = admission.connection_hook();
                let node: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(hook)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&node), server.addr());
                let pool = super::UnicastPool::new(node.clone(), true);
                pool.set_admission(admission.clone());

                let sending = {
                    let pool = pool.clone();
                    let id = server.id();
                    task::spawn(async move {
                        pool.dial_and_send(id, bytes::Bytes::from(vec![7u8; 3000]))
                            .await
                    })
                };
                let mut busy = false;
                for _ in 0..8 {
                    busy |= admission.is_busy(server.id());
                    time::sleep(Duration::from_millis(50)).await;
                }
                assert!(
                    busy,
                    "the frame is in flight: the peer has not read it, so it has not acknowledged it"
                );
                sending
                    .await
                    .expect("the send task")
                    .expect("the peer acknowledged the frame");
                assert!(
                    !admission.is_busy(server.id()),
                    "the mark ends with the acknowledgement"
                );

                router.shutdown().await.expect("shutdown");
                node.close().await;
            },
        );
    }

    /// **A replaced connection takes no place for a courtesy reply.** The unit of the refused
    /// connection goes to another peer while the reply dials again.
    #[test]
    fn a_courtesy_reply_that_replaces_a_refused_connection_evicts_nobody() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::admission::SignalAdmission;
                use iroh::endpoint::Connection;
                use iroh::protocol::Router;

                let bind_server = || async {
                    let builder = iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled);
                    builder.bind().await.expect("server")
                };
                let admission = SignalAdmission::new(1);
                let victim_server: iroh::Endpoint = bind_server().await;
                let victim_router = Router::builder(victim_server.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                let target_server: iroh::Endpoint = bind_server().await;
                let target_router = Router::builder(target_server.clone())
                    .accept(super::super::UNICAST_ALPN, HoldConnection)
                    .spawn();
                let client_builder = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .hooks(admission.connection_hook());
                let client: iroh::Endpoint = client_builder.bind().await.expect("client");
                let book = lookup::address_book(&client);
                lookup::add_peer_addr(&book, victim_server.addr());
                lookup::add_peer_addr(&book, target_server.addr());

                let pool = super::UnicastPool::new(client.clone(), false);
                pool.set_admission(admission.clone());
                let target = target_server.id();
                let stale: Connection = pool.warm_or_dial(target).await.expect("a connection");
                let units_before = admission.direct_units();
                if let Ok(mut lost) = pool.inner.lost.lock() {
                    lost.refused.insert(stale.stable_id());
                }

                let gate = pool.hold_next_dial();
                let started: bool = pool
                    .dial_and_send_in_background(target, bytes::Bytes::from_static(b"hi"), || None)
                    .await;
                wait_until(|| pool.inner.dial_gate.lock().is_ok_and(|slot| slot.is_none())).await;
                wait_until(|| admission.direct_units() == 0).await;
                let victim: Connection = pool
                    .warm_or_dial(victim_server.id())
                    .await
                    .expect("another peer takes the unit");

                gate.notify_one();
                wait_until(|| !pool.is_dialing(target)).await;

                let dials = pool.dials_to(target);
                let victim_closed = victim.close_reason();
                let is_extra = admission.is_extra(target);

                victim_router.shutdown().await.expect("shutdown victim");
                target_router.shutdown().await.expect("shutdown target");
                client.close().await;

                assert!(started, "the reply starts: the target holds the unit");
                assert_eq!(units_before, 1, "the target holds the only unit");
                assert_eq!(dials, 2, "the refused connection is replaced");
                assert!(
                    victim_closed.is_none(),
                    "the replacement for a courtesy reply evicted a peer: {victim_closed:?}"
                );
                assert!(is_extra, "the new connection takes an extra");
            },
        );
    }
}
