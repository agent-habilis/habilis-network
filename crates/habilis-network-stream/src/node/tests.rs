//! The stream node's tests: a loopback producer and consumer.

use std::time::Duration;
use std::{mem, thread};

use habilis_network::iroh::endpoint::Connection;
use habilis_network::iroh::protocol::{AcceptError, ProtocolHandler, Router};
use habilis_network::net::direct::WebRtcHandle;
use habilis_network::net::test_relay;
use habilis_network::runtime;
use habilis_network::util::tuning::ROUTER_SHUTDOWN;

use habilis_network::net::TransportOpts;
use habilis_network::protocol::{Lookup, MeshConfig, Transport};
use n0_future::{future, task, time};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::oneshot;

use super::{StreamNode, StreamOpts};
// A stream is one direct lane: a list that names `multihop` is refused
// before anything binds.
#[test]
fn a_stream_node_refuses_multihop() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let options = StreamOpts {
            transport: vec![Transport::Udp, Transport::Multihop],
            ..StreamOpts::default()
        };
        let refused = StreamNode::bind(&options)
            .await
            .expect_err("multihop is refused");
        assert!(
            refused.to_string().contains("no multihop"),
            "the error names the reason: {refused}"
        );
    });
}

// The mesh default has `multihop`. An empty list for a stream must not take it.
#[test]
fn an_empty_list_is_udp_and_webrtc_for_a_stream() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let node = StreamNode::bind(&StreamOpts::default())
            .await
            .expect("bind a loopback node");
        let policy = node.transport;
        assert!(
            policy.allows(Transport::Udp) && policy.allows(Transport::WebRtc),
            "udp and webrtc are on"
        );
        assert!(!policy.allows(Transport::Multihop), "multihop is off");
        node.endpoint.close().await;
    });
}

// A browser has no UDP, so a list without `webrtc` leaves relay payload as
// its only path: without `relay` in the list, nothing carries its bytes.
#[test]
fn a_browser_refuses_a_list_with_no_path_it_can_run() {
    let _guard = ::habilis_network_test_tracing::init();
    let refused = |transport: &[Transport]| {
        let config = MeshConfig::resolve(&[Lookup::Relay], None, transport).expect("valid");
        let transports = TransportOpts::default().within(&config.transport);
        runtime::refuse_in_browser(&config.lookups, &config.transport, transports).is_err()
    };
    assert!(refused(&[Transport::Udp]), "udp only");
    assert!(
        !refused(&[Transport::Udp, Transport::Relay]),
        "relay payload"
    );
    assert!(!refused(&[Transport::WebRtc]), "a data channel");
}

// A data channel's handshake crosses the relay, and a browser has no
// other way to reach a producer.
#[test]
fn a_browser_refuses_a_stream_with_no_relay_lookup() {
    let _guard = ::habilis_network_test_tracing::init();
    let config = MeshConfig::resolve(&[Lookup::Dht], None, &[Transport::Udp, Transport::WebRtc])
        .expect("valid");
    let transports = TransportOpts::default().within(&config.transport);
    let error = runtime::refuse_in_browser(&config.lookups, &config.transport, transports)
        .expect_err("no path to signal on");
    assert_eq!(
        error.to_string(),
        runtime::BROWSER_NEEDS_RELAY_LOOKUP,
        "a browser refuses a stream with no relay lookup with the browser message"
    );
}

// A reader runs only the paths the producer runs: an offer to a producer
// with no data channel would fail only after its whole JSEP round.
#[test]
fn a_reader_takes_the_producers_transport_list() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            let producer_node = StreamNode::bind(&StreamOpts {
                transport: vec![Transport::Udp],
                ..StreamOpts::default()
            })
            .await
            .expect("bind");
            let hash = producer_node.create().await.hash().clone();
            let reader_node = StreamNode::bind_for(&hash).await.expect("bind for");
            assert!(
                reader_node.transports.udp,
                "a reader takes the producer's udp transport"
            );
            assert!(
                !reader_node.transports.webrtc,
                "no data channel to offer to"
            );
            producer_node.close().await;
            reader_node.close().await;
        },
    );
}

/// A producer node and a consumer node with no UDP, so each open needs the data channel.
async fn lane_pair(relay: &str) -> (StreamNode, StreamNode) {
    let relayed = StreamOpts::default()
        .lookup(vec![Lookup::Relay])
        .relay_urls(vec![relay.to_owned()]);
    let producer_node = StreamNode::bind(&relayed).await.expect("bind");
    let laned = relayed.transport(vec![Transport::WebRtc]);
    let consumer_node = StreamNode::bind(&laned).await.expect("bind");
    (producer_node, consumer_node)
}

#[test]
fn close_ends_the_sessions_of_both_nodes() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        4,
        async {
            let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
            let (producer_node, consumer_node) = lane_pair(url.as_str()).await;
            let producer = producer_node.create().await;
            let _reader = consumer_node.open(producer.hash()).await.expect("open");
            let sessions = [producer_node.webrtc.clone(), consumer_node.webrtc.clone()];
            let counts = || sessions.each_ref().map(WebRtcHandle::session_count);
            assert_eq!(counts(), [1, 1], "each node holds its half");

            consumer_node.close().await;
            producer_node.close().await;

            assert_eq!(counts(), [0, 0], "a session outlives its node");
        },
    );
}

/// The node that closes is in the middle of a round: the producer answers, or another clone of the consumer opens.
#[test]
fn a_node_that_closes_in_the_middle_of_a_round_gets_no_session() {
    let guard = ::habilis_network_test_tracing::init();
    // An early close can end a connection to the relay before the relay sets its options.
    guard.allow_warn(
        "iroh_relay::server::streams",
        "Failed to set TCP socket to NO_DELAY",
    );
    ::habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        for producer_closes in [true, false] {
            for cut_ms in [1, 5, 10, 20, 40, 80] {
                let (producer_node, consumer_node) = lane_pair(url.as_str()).await;
                let hash = producer_node.create().await.hash().clone();
                let (closer, other) = if producer_closes {
                    (producer_node, consumer_node.clone())
                } else {
                    (consumer_node.clone(), producer_node)
                };
                let sessions = closer.webrtc.clone();
                let open = task::spawn(async move { consumer_node.open(&hash).await.is_ok() });
                time::sleep(Duration::from_millis(cut_ms)).await;

                time::timeout(ROUTER_SHUTDOWN, closer.close())
                    .await
                    .expect("the close waits for its bound");

                for _ in 0..50 {
                    assert_eq!(
                        sessions.session_count(),
                        0,
                        "a session came after a close at {cut_ms} ms, producer {producer_closes}"
                    );
                    time::sleep(Duration::from_millis(20)).await;
                }
                open.abort();
                other.close().await;
            }
        }
    });
}

/// A handler of the router whose shutdown never ends.
#[derive(Debug, Clone, Copy)]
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

#[test]
fn a_handler_that_does_not_end_holds_a_close_only_for_its_limit() {
    let guard = ::habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "router shutdown did not end in time",
    );
    ::habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let mut node = StreamNode::bind(&StreamOpts::default())
            .await
            .expect("bind");
        node.router = Router::builder(node.endpoint.clone())
            .accept(b"hung", Hung)
            .spawn();
        let endpoint = node.endpoint.clone();

        let closing = node.close_within(Duration::from_millis(300));
        let ended = time::timeout(Duration::from_secs(20), closing).await;

        ended.expect("the close hangs");
        assert!(endpoint.is_closed(), "the endpoint stays open");
    });
}

/// Holds each connection until the far end closes it.
#[derive(Debug, Clone, Copy)]
struct Holds;

impl ProtocolHandler for Holds {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        connection.closed().await;
        Ok(())
    }
}

/// The limit ends while the router closes the endpoint. The far end is frozen and answers no close, so iroh waits some
/// probe timeouts for it, longer than the limit. On a slow host the limit can miss that wait: the warning is allowed and
/// not asked for, and the test is then weaker, never red.
#[test]
fn a_limit_in_the_middle_of_the_close_of_the_endpoint_leaves_it_closed() {
    let guard = ::habilis_network_test_tracing::init();
    guard.allow_warn(
        "habilis_network::lifecycle",
        "router shutdown did not end in time",
    );
    ::habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let mut node = StreamNode::bind(&StreamOpts::default())
            .await
            .expect("bind");
        node.router = Router::builder(node.endpoint.clone())
            .accept(b"holds", Holds)
            .spawn();
        let endpoint = node.endpoint.clone();
        let address = endpoint.addr();
        let far_runtime: Runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a runtime for the far end");
        let (frozen_tx, frozen_rx) = oneshot::channel();
        far_runtime.spawn(async move {
            let far = StreamNode::bind(&StreamOpts::default())
                .await
                .expect("bind the far end");
            let connection: Connection = far
                .endpoint
                .connect(address, b"holds")
                .await
                .expect("connect");
            // The far end stays open for the rest of the process: its drop would log an ERROR.
            mem::forget((far, connection));
            frozen_tx.send(()).expect("the test waits");
            thread::sleep(Duration::from_secs(40));
        });
        frozen_rx.await.expect("the far end connects");
        mem::forget(far_runtime);

        node.close_within(Duration::from_millis(20)).await;

        assert!(endpoint.is_closed(), "the endpoint is left half closed");
    });
}

#[test]
fn opening_many_streams_adds_one_address_lookup() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            let producer_node = StreamNode::bind(&StreamOpts::default())
                .await
                .expect("bind");
            let consumer_node = StreamNode::bind(&StreamOpts::default())
                .await
                .expect("bind");
            let lookups = || {
                consumer_node
                    .endpoint
                    .address_lookup()
                    .expect("an address book")
                    .len()
            };
            let before = lookups();
            for _ in 0..5 {
                let producer = producer_node.create().await;
                consumer_node.open(producer.hash()).await.expect("open");
            }
            let after = lookups();
            assert!(after <= before + 1, "{before} lookups grew to {after}");
            producer_node.close().await;
            consumer_node.close().await;
        },
    );
}
