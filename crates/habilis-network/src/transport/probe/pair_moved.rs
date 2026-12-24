//! A connection of a pair took a direct path, left one, or got none.

use iroh::EndpointId;
use iroh::endpoint::Connection;
use n0_future::{task, time};
use tokio::sync::mpsc;

use super::kinds;
use super::path_kind::PathKind;
use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::{DirectState, EventLoopState};
use crate::transport::pool::PATH_SELECT_TIMEOUT;
use crate::transport::webrtc;

/// One connection to `peer` took a direct path, left one, or got none. It says that the pair is worth a
/// look, not what the pair reads: another connection of the pair can still be direct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PairMoved {
    pub(crate) peer: EndpointId,
}

/// What the loop does when a connection of a pair moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PairStep {
    /// The last direct path of the pair is gone: offer a session.
    Offer,
    /// The pair is direct again: the next loss is a new one.
    Prove,
    /// Nothing changed for the pair.
    Keep,
}

/// What the loop reads of a pair when one of its connections moved.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PairReads {
    /// The best path of all the connections of the pair.
    pub(crate) best: Option<PathKind>,
    /// The path that a directed send takes: of the watched connection if there is one, else the best.
    pub(crate) sends_on: Option<PathKind>,
    /// The proof that is stored for the pair.
    pub(crate) stored: Option<DirectState>,
}

impl PairStep {
    /// The step for a pair that reads as `reads` now. A pair loses its last direct path when no connection has
    /// one, and it is direct again when a directed send has one. The stored proof is what makes the loss an
    /// edge: the offer takes it back, so the connections that leave after it change nothing. A pair that a
    /// probe still reads is left to that probe.
    pub(crate) fn of(reads: PairReads) -> Self {
        let direct = |kind| matches!(kind, Some(PathKind::Ip | PathKind::WebRtc));
        match (reads.best, reads.stored) {
            (Some(PathKind::Relay | PathKind::Multihop), Some(DirectState::Direct)) => Self::Offer,
            (best, Some(DirectState::RelayOnly)) if direct(best) && direct(reads.sends_on) => {
                Self::Prove
            }
            _ => Self::Keep,
        }
    }
}

/// Tell `sink` each time that `connection` takes a direct path or leaves one. The end of a connection
/// leaves the path that it had. A connection can start on the relay in a pair that has a direct path, so it
/// says that it has none only when it got none in [`PATH_SELECT_TIMEOUT`], the wait of a dial for the same
/// answer. Holds the connection weakly, so that the watch keeps no link open.
pub(crate) fn watch_pair(connection: &Connection, sink: mpsc::UnboundedSender<PairMoved>) {
    use futures_util::StreamExt as _;
    let moved = PairMoved {
        peer: connection.remote_id(),
    };
    let weak = connection.weak_handle();
    let mut events = connection.path_events();
    task::spawn(async move {
        let first_wait = time::sleep(PATH_SELECT_TIMEOUT);
        tokio::pin!(first_wait);
        let mut waited = false;
        let mut direct = None;
        while let Some(open) = weak.upgrade().filter(|held| held.close_reason().is_none()) {
            let now = match kinds::selected_kind(&open) {
                PathKind::Ip | PathKind::WebRtc => Some(true),
                PathKind::Multihop | PathKind::Relay if waited || direct.is_some() => Some(false),
                // The selection reads empty for a moment between 2 paths.
                PathKind::Multihop | PathKind::Relay | PathKind::None => direct,
            };
            drop(open);
            if now != direct {
                direct = now;
                if sink.send(moved).is_err() {
                    return;
                }
            }
            tokio::select! {
                next = events.next() => {
                    if next.is_none() {
                        break;
                    }
                }
                () = &mut first_wait, if !waited => waited = true,
            }
        }
        if direct == Some(true) {
            let _ = sink.send(moved);
        }
    });
}

/// A connection of the pair with `peer` moved: offer a session if that was the last direct path of the
/// pair, and at once. A path that comes back before the loop reads the pair makes no offer.
pub(crate) fn on_pair_moved(
    moved: PairMoved,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    let best = state.webrtc_admission.selected_kind(moved.peer);
    take_step(moved.peer, best, state, context);
}

/// The step for the pair with `peer`, whose best path of all its connections is `best`.
fn take_step(
    peer: EndpointId,
    best: Option<PathKind>,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    // The rendezvous is no member: `offer_rendezvous_on_path_loss` serves it.
    if peer == context.rendezvous_id {
        return;
    }
    let reads = PairReads {
        best,
        sends_on: state.pair_path_kind(peer),
        stored: state.direct.get(&peer).copied(),
    };
    match PairStep::of(reads) {
        PairStep::Offer => {
            if let Some(address) = state.member_address_of(peer) {
                webrtc::negotiate_session::negotiate_session(state, context, peer, address);
            }
        }
        PairStep::Prove => super::mark_proven(state, peer),
        PairStep::Keep => {}
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    #[cfg(feature = "host")]
    use std::iter;
    use std::time::Duration;

    use iroh::endpoint::{Connection, presets};
    use iroh::protocol::{AcceptError, ProtocolHandler, Router};
    use tokio::sync::mpsc;
    use tokio::time;

    use super::{PairMoved, PairReads, PairStep, on_pair_moved, take_step, watch_pair};
    use crate::daemon::state::{DirectState, ProbeId};
    #[cfg(feature = "iroh-test-utils")]
    use crate::lookup::test_relay;
    #[cfg(all(feature = "host", feature = "iroh-test-utils"))]
    use crate::transport::UNICAST_ALPN;
    use crate::transport::UdpTransport;
    use crate::transport::pool::PATH_SELECT_TIMEOUT;
    #[cfg(feature = "host")]
    use crate::transport::probe::PathChange;
    use crate::transport::probe::PathKind;
    #[cfg(all(feature = "host", feature = "iroh-test-utils"))]
    use crate::transport::probe::watchers;
    #[cfg(feature = "host")]
    use crate::transport::webrtc::session_policy::Role;
    use crate::{lookup, testing};

    #[test]
    fn only_a_proven_pair_loses_its_direct_path_and_only_a_relay_only_pair_gets_it_back() {
        let direct = Some(DirectState::Direct);
        let relay_only = Some(DirectState::RelayOnly);
        let probed = Some(DirectState::Pending(ProbeId::default()));
        for (best, stored, step) in [
            (Some(PathKind::Relay), direct, PairStep::Offer),
            (Some(PathKind::Multihop), direct, PairStep::Offer),
            (Some(PathKind::Ip), direct, PairStep::Keep),
            (Some(PathKind::WebRtc), direct, PairStep::Keep),
            (None, direct, PairStep::Keep),
            (Some(PathKind::Relay), relay_only, PairStep::Keep),
            (Some(PathKind::Ip), relay_only, PairStep::Prove),
            (Some(PathKind::WebRtc), relay_only, PairStep::Prove),
            (Some(PathKind::Ip), probed, PairStep::Keep),
            (Some(PathKind::Relay), probed, PairStep::Keep),
            (Some(PathKind::Relay), None, PairStep::Keep),
        ] {
            let sends_on = best;
            let reads = PairReads {
                best,
                sends_on,
                stored,
            };
            assert_eq!(PairStep::of(reads), step, "{reads:?}");
        }
        let link_is_direct = PairReads {
            best: Some(PathKind::Ip),
            sends_on: Some(PathKind::Relay),
            stored: relay_only,
        };
        assert_eq!(
            PairStep::of(link_is_direct),
            PairStep::Keep,
            "a directed send still takes the relay"
        );
    }

    /// The connections of a pair leave their direct path one after the other. The offer goes out with the
    /// last one, and once: a report that comes after it changes nothing until the pair was direct again. The
    /// higher id does not wait for the offer of its peer here, because a loss can be on its side only.
    #[cfg(feature = "host")]
    #[test]
    fn a_pair_is_offered_one_session_when_its_last_direct_path_goes() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            for role in [Role::Lower, Role::Higher] {
                Box::pin(offers_one_session_for_a_loss(role)).await;
            }
        });
    }

    #[cfg(feature = "host")]
    async fn offers_one_session_for_a_loss(role: Role) {
        let node = testing::LaneNode::start().await;
        let local = node.endpoint.id();
        let is_other_end = |peer: &iroh::EndpointId| (local > *peer) == (role == Role::Higher);
        let mut ids = iter::repeat_with(|| iroh::SecretKey::generate().public());
        let peer = ids.find(is_other_end).expect("an id on that side of ours");
        let context = node.context();
        let mut state = node.state();
        state.local_udp_transport = UdpTransport::Present;
        state.bind_peer_endpoint(
            testing::test_key("bob"),
            testing::nick("bob"),
            iroh::EndpointAddr::new(peer).with_ip_addr("192.0.2.1:9".parse().expect("an address")),
        );
        state.linked_endpoints.insert(peer);
        state.direct.insert(peer, DirectState::Direct);
        let mut report = |kind| {
            state.path_watches.assume_kind(peer, kind);
            take_step(peer, Some(kind), &mut state, &context);
            (
                state.webrtc_admission.rounds_begun(),
                state.direct.get(&peer).copied(),
            )
        };
        let direct = Some(DirectState::Direct);
        let relay_only = Some(DirectState::RelayOnly);

        assert_eq!(
            report(PathKind::Ip),
            (0, direct),
            "{role:?}: another connection of the pair is still direct"
        );
        assert_eq!(
            report(PathKind::Relay),
            (1, relay_only),
            "{role:?}: the last one left"
        );
        assert_eq!(
            report(PathKind::Relay),
            (1, relay_only),
            "{role:?}: the same loss again"
        );
        assert_eq!(
            report(PathKind::Ip).1,
            direct,
            "{role:?}: the path is back, so the next loss counts"
        );
        node.stop_gossip().await;
        node.endpoint.close().await;
    }

    /// The path watcher follows 1 connection of the pair. That one can read the relay while another one,
    /// such as the gossip link, is still direct: the pair has not lost its last direct path.
    #[cfg(feature = "host")]
    #[test]
    fn a_pair_with_another_direct_connection_is_offered_no_session() {
        const ALPN: &[u8] = b"habilis-mesh/test-pair-still-direct/0";

        #[derive(Debug, Clone)]
        struct Hold;
        impl ProtocolHandler for Hold {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                connection.closed().await;
                Ok(())
            }
        }
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let node = testing::LaneNode::start().await;
                let builder = iroh::Endpoint::builder(presets::Minimal);
                let server = builder.relay_mode(iroh::RelayMode::Disabled).bind().await;
                let server = server.expect("bind a loopback endpoint");
                let router = Router::builder(server.clone()).accept(ALPN, Hold).spawn();
                let peer = server.id();
                let context = node.context();
                let mut state = node.state();
                state.local_udp_transport = UdpTransport::Present;
                state.bind_peer_endpoint(
                    testing::test_key("bob"),
                    testing::nick("bob"),
                    server.addr(),
                );
                state.linked_endpoints.insert(peer);
                state.direct.insert(peer, DirectState::Direct);
                let link = node.endpoint.connect(server.addr(), ALPN).await;
                let link = link.expect("connect");
                state.webrtc_admission.note_connection(&link);
                let direct = async {
                    while state.webrtc_admission.selected_kind(peer) != Some(PathKind::Ip) {
                        time::sleep(Duration::from_millis(10)).await;
                    }
                };
                let direct = time::timeout(Duration::from_secs(10), direct).await;
                direct.expect("the link is direct");

                state.path_watches.assume_kind(peer, PathKind::Relay);
                on_pair_moved(PairMoved { peer }, &mut state, &context);
                assert_eq!(
                    (
                        state.webrtc_admission.rounds_begun(),
                        state.direct.get(&peer).copied()
                    ),
                    (0, Some(DirectState::Direct)),
                    "the link of the pair is still direct"
                );

                let watched = node.endpoint.connect(server.addr(), ALPN).await;
                let watched = watched.expect("connect");
                state.path_watches.follow(peer, &watched);
                let report = PathChange {
                    peer,
                    kind: PathKind::Relay,
                    conn_id: watched.stable_id(),
                };
                assert!(
                    state.path_watches.record(report),
                    "the watched connection is open"
                );
                assert_eq!(
                    state.pair_path_kind(peer),
                    Some(PathKind::Relay),
                    "the word of the watcher counts"
                );
                assert!(
                    state.path_watches.is_watched(peer),
                    "the watcher follows an open connection"
                );
                watched.close(0u32.into(), b"unused");
                assert!(
                    !state.path_watches.is_watched(peer),
                    "the close ends the watch: a route can prove the pair again"
                );
                assert_eq!(
                    state.pair_path_kind(peer),
                    Some(PathKind::Ip),
                    "a pair whose watch ended reads as a pair with no watcher: the link answers"
                );

                let next = node.endpoint.connect(server.addr(), ALPN).await;
                let next = next.expect("connect");
                state.path_watches.follow(peer, &next);
                assert_eq!(
                    state.pair_path_kind(peer),
                    Some(PathKind::Ip),
                    "the watcher of the next connection said nothing yet: the link answers"
                );
                next.close(0u32.into(), b"done");

                link.close(0u32.into(), b"done");
                router.shutdown().await.expect("shutdown");
                node.stop_gossip().await;
                node.endpoint.close().await;
            },
        );
    }

    /// A watcher follows the connection that a send opened, and the pool closes that connection when no send
    /// uses it. What the watcher said last is then no fact of the pair, whose gossip link can be on the relay.
    #[cfg(all(feature = "host", feature = "iroh-test-utils"))]
    #[test]
    fn a_loss_after_the_end_of_the_watched_connection_is_offered_a_session() {
        #[derive(Debug, Clone)]
        struct Hold;
        impl ProtocolHandler for Hold {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                connection.closed().await;
                Ok(())
            }
        }
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let node = testing::LaneNode::start().await;
                let local = node.endpoint.id();
                // Only the lower id of a pair has a watcher.
                let mut keys = iter::repeat_with(iroh::SecretKey::generate);
                let key = keys.find(|key| key.public() > local);
                let key = key.expect("an id above ours");
                let peer = key.public();
                let limit = Duration::from_secs(10);

                // 2 endpoints have the id of the peer: a send reaches the direct one, and the gossip link
                // is with the one on the relay. So each connection keeps the path that the row needs.
                let direct = iroh::Endpoint::builder(presets::Minimal)
                    .secret_key(key.clone())
                    .relay_mode(iroh::RelayMode::Disabled);
                let direct = direct.bind().await.expect("bind a loopback endpoint");
                let direct_router = Router::builder(direct.clone())
                    .accept(UNICAST_ALPN, Hold)
                    .spawn();
                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let on_relay = || {
                    let relay_mode = iroh::RelayMode::custom([relay_url.clone()]);
                    iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(relay_mode)
                        .clear_ip_transports()
                };
                let relayed = on_relay().secret_key(key).bind().await;
                let relayed = relayed.expect("bind the peer on the relay");
                let relayed_router = Router::builder(relayed.clone())
                    .accept(UNICAST_ALPN, Hold)
                    .spawn();
                let dialer = on_relay().bind().await.expect("bind on the relay");
                let address = iroh::EndpointAddr::new(peer).with_relay_url(relay_url.clone());
                let link = dialer.connect(address, UNICAST_ALPN).await;
                let link = link.expect("connect over the relay");

                let context = node.context();
                let mut state = node.state();
                state.webrtc_admission.note_connection(&link);
                let on_the_relay = async {
                    while state.webrtc_admission.selected_kind(peer) != Some(PathKind::Relay) {
                        time::sleep(Duration::from_millis(10)).await;
                    }
                };
                let on_the_relay = time::timeout(limit, on_the_relay).await;
                on_the_relay.expect("the link is on the relay");
                let (sink, mut changes) = mpsc::unbounded_channel();
                state.path_changes = sink;
                state.local_udp_transport = UdpTransport::Present;
                state.bind_peer_endpoint(
                    testing::test_key("bob"),
                    testing::nick("bob"),
                    direct.addr(),
                );
                state.linked_endpoints.insert(peer);
                state.unicast_pool.note_addr(&direct.addr());
                let used = state.unicast_pool.warm_or_dial(peer).await.expect("dial");
                watchers::ensure_watchers(&mut state, local, context.rendezvous_id);
                while state.pair_path_kind(peer) != Some(PathKind::Ip) {
                    let change = time::timeout(limit, changes.recv()).await;
                    let change = change.expect("a report").expect("the watcher lives");
                    watchers::on_path_change(change, &mut state, &context).await;
                }
                let rounds = state.webrtc_admission.rounds_begun();
                assert_eq!(
                    state.direct.get(&peer),
                    Some(&DirectState::Direct),
                    "the used connection is direct"
                );

                used.close(0u32.into(), b"unused");
                on_pair_moved(PairMoved { peer }, &mut state, &context);
                assert_eq!(
                    (
                        state.webrtc_admission.rounds_begun() - rounds,
                        state.direct.get(&peer).copied()
                    ),
                    (1, Some(DirectState::RelayOnly)),
                    "the pair has its link on the relay and nothing else"
                );

                let late = PathChange {
                    peer,
                    kind: PathKind::Ip,
                    conn_id: used.stable_id(),
                };
                watchers::on_path_change(late, &mut state, &context).await;
                assert_eq!(
                    state.direct.get(&peer),
                    Some(&DirectState::RelayOnly),
                    "a report of a closed connection proves no pair"
                );

                link.close(0u32.into(), b"done");
                direct_router.shutdown().await.expect("shutdown");
                relayed_router.shutdown().await.expect("shutdown");
                dialer.close().await;
                node.stop_gossip().await;
                node.endpoint.close().await;
            },
        );
    }

    /// The end of a connection takes its direct path away from the pair, with no path event before it.
    #[test]
    fn a_connection_reports_the_path_that_it_takes_and_its_end() {
        const ALPN: &[u8] = b"habilis-mesh/test-pair-moved/0";

        #[derive(Debug, Clone)]
        struct Hold;
        impl ProtocolHandler for Hold {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                connection.closed().await;
                Ok(())
            }
        }
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let bind = || async {
                    iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled)
                        .bind()
                        .await
                        .expect("bind a loopback endpoint")
                };
                let server = bind().await;
                let router = Router::builder(server.clone()).accept(ALPN, Hold).spawn();
                let client = bind().await;
                lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
                let connection = client.connect(server.id(), ALPN).await.expect("connect");
                let (sink, mut moves) = mpsc::unbounded_channel();
                let report = Some(PairMoved { peer: server.id() });
                let limit = Duration::from_secs(10);

                watch_pair(&connection, sink);
                let taken = time::timeout(limit, moves.recv()).await;
                assert_eq!(taken.expect("a report"), report, "the path is taken");
                let later = time::timeout(PATH_SELECT_TIMEOUT + limit / 10, moves.recv()).await;
                assert!(
                    later.is_err(),
                    "a connection that keeps its direct path reported {later:?}"
                );
                connection.close(0u32.into(), b"done");
                let left = time::timeout(limit, moves.recv()).await;
                assert_eq!(left.expect("a report"), report, "the path is left");
                let end = time::timeout(limit, moves.recv()).await;
                let end = end.expect("the watch ends");
                assert_eq!(end, None, "a report after the end of the connection");

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The connections of a pair can all close, and the next one can come up on the relay. That one takes
    /// no direct path and leaves none, so it says itself that it has none.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_connection_that_gets_no_direct_path_reports_it_one_time() {
        const ALPN: &[u8] = b"habilis-mesh/test-pair-on-relay/0";

        #[derive(Debug, Clone)]
        struct Hold;
        impl ProtocolHandler for Hold {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                connection.closed().await;
                Ok(())
            }
        }
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let bind = || {
                    let relay_mode = iroh::RelayMode::custom([relay_url.clone()]);
                    async move {
                        iroh::Endpoint::builder(presets::Minimal)
                            .relay_mode(relay_mode)
                            .clear_ip_transports()
                            .bind()
                            .await
                            .expect("bind an endpoint on the relay")
                    }
                };
                let server = bind().await;
                let router = Router::builder(server.clone()).accept(ALPN, Hold).spawn();
                let client = bind().await;
                let on_relay =
                    iroh::EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());
                let limit = PATH_SELECT_TIMEOUT + Duration::from_secs(5);

                let watched = || async {
                    let connection = client.connect(on_relay.clone(), ALPN).await;
                    let connection = connection.expect("connect");
                    let (sink, moves) = mpsc::unbounded_channel();
                    watch_pair(&connection, sink);
                    (connection, moves)
                };

                let (short, mut short_moves) = watched().await;
                short.close(0u32.into(), b"done");
                let short_end = time::timeout(limit, short_moves.recv()).await;
                assert_eq!(
                    short_end.expect("the watch ends"),
                    None,
                    "a report of a connection that closed early"
                );

                let (connection, mut moves) = watched().await;
                let none = time::timeout(limit, moves.recv()).await;
                assert_eq!(
                    none.expect("a report"),
                    Some(PairMoved { peer: server.id() }),
                    "the connection has no direct path"
                );
                connection.close(0u32.into(), b"done");
                let end = time::timeout(limit, moves.recv()).await;
                let end = end.expect("the watch ends");
                assert_eq!(end, None, "a second report of the same connection");

                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }
}
