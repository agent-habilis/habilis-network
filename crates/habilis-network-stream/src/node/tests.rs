//! The stream node's tests: a loopback producer and consumer.

use std::time::Duration;

use habilis_network::iroh::endpoint::Connection;
use habilis_network::iroh::protocol::{AcceptError, ProtocolHandler, Router};
use habilis_network::net::test_relay;
use habilis_network::runtime;
use habilis_network::util::tuning::ROUTER_SHUTDOWN;

use habilis_network::net::TransportOpts;
use habilis_network::protocol::{Lookup, MeshConfig, Transport};
use n0_future::{future, time};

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

#[test]
fn close_ends_the_sessions_of_both_nodes() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        4,
        async {
            let producer_node = StreamNode::bind(&StreamOpts::default())
                .await
                .expect("bind");
            let consumer_node = StreamNode::bind(&StreamOpts::default())
                .await
                .expect("bind");
            consumer_node
                .dialer
                .ensure_session(producer_node.endpoint.addr())
                .await
                .expect("a session");
            let answered = producer_node.webrtc.clone();
            let dialed = consumer_node.webrtc.clone();
            for _ in 0..500 {
                if answered.session_count() > 0 {
                    break;
                }
                time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(
                (dialed.session_count(), answered.session_count()),
                (1, 1),
                "each node holds its half"
            );

            consumer_node.close().await;
            producer_node.close().await;

            assert_eq!(
                (dialed.session_count(), answered.session_count()),
                (0, 0),
                "a session outlives its node"
            );
        },
    );
}

/// The far end gets live inside its round, which `close` waits out. The producer is closed at
/// some points in the middle of the answer, and once right after the dialer holds its session.
#[test]
fn a_node_that_closes_while_it_answers_gets_no_session() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        4,
        async {
            for cut_ms in [Some(1), Some(3), Some(8), None] {
                let producer_node = StreamNode::bind(&StreamOpts::default())
                    .await
                    .expect("bind");
                let consumer_node = StreamNode::bind(&StreamOpts::default())
                    .await
                    .expect("bind");
                let call = consumer_node
                    .dialer
                    .ensure_session(producer_node.endpoint.addr());
                if let Some(cut_ms) = cut_ms {
                    let _ = time::timeout(Duration::from_millis(cut_ms), call).await;
                } else {
                    call.await.expect("a session");
                }
                let answered = producer_node.webrtc.clone();

                producer_node.close().await;

                for _ in 0..100 {
                    assert_eq!(
                        answered.session_count(),
                        0,
                        "a session came after a close at {cut_ms:?} ms"
                    );
                    time::sleep(Duration::from_millis(20)).await;
                }
                consumer_node.close().await;
            }
        },
    );
}

/// What lets a test drop an open in the middle with 1 poll.
#[test]
fn one_poll_of_an_open_starts_an_attempt_that_runs_on() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        4,
        async {
            let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
            let relayed = StreamOpts::default()
                .lookup(vec![Lookup::Relay])
                .relay_urls(vec![url.to_string()]);
            let producer_node = StreamNode::bind(&relayed).await.expect("bind");
            // No UDP on the consumer, so its open needs the data channel.
            let consumer_node =
                StreamNode::bind(&relayed.clone().transport(vec![Transport::WebRtc]))
                    .await
                    .expect("bind");
            let hash = producer_node.create().await.hash().clone();

            let dropped = future::poll_once(consumer_node.open(&hash)).await;

            assert!(dropped.is_none(), "1 poll ends no open");
            let attached = time::timeout(Duration::from_secs(30), async {
                while consumer_node.webrtc.session_count() == 0 {
                    time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            attached.expect("no attempt runs after the dropped open");
            consumer_node.close().await;
            producer_node.close().await;
        },
    );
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
fn a_handler_that_does_not_end_holds_a_close_only_for_its_bound() {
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

        let ended = time::timeout(ROUTER_SHUTDOWN * 2, node.close()).await;

        ended.expect("the close hangs");
        assert!(endpoint.is_closed(), "the endpoint stays open");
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
