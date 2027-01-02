//! End to end over real endpoints: loopback, and an in-process relay where the
//! path matters.

#![cfg(not(target_arch = "wasm32"))]

use std::time::{Duration, Instant};

use habilis_network::net::test_relay;
use habilis_network::protocol::{Lookup, Transport};
use habilis_network_stream::{
    Producer, Reader, Refused, StreamError, StreamHash, StreamNode, StreamOpts, StreamSecret,
};

use habilis_network::iroh;
use habilis_network::iroh::endpoint::presets;
use habilis_network::net::direct;
use n0_future::future;
use tokio::net::{TcpListener, TcpStream};
use tokio::{io, time};
/// Generous: a relay dial, a JSEP round and a hole punch all fit inside it.
const BUDGET: Duration = Duration::from_mins(1);

async fn loopback() -> StreamNode {
    StreamNode::bind(&StreamOpts::default())
        .await
        .expect("bind a loopback node")
}

/// Read to the end, or fail with whatever ended the stream.
async fn read_all(reader: &mut Reader) -> Result<Vec<u8>, StreamError> {
    let mut out = Vec::new();
    while let Some(chunk) = reader.read().await? {
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn refusal(error: &StreamError) -> Option<Refused> {
    match error {
        StreamError::Refused(refused) => Some(*refused),
        StreamError::Options(_)
        | StreamError::Bind { .. }
        | StreamError::Open { .. }
        | StreamError::NodeClosed
        | StreamError::Closed
        | StreamError::ConsumerGone(_)
        | StreamError::Lost(_)
        | _ => None,
    }
}

/// Write `payload` in `chunk`-sized pieces and close.
async fn produce(mut producer: Producer, payload: Vec<u8>, chunk: usize) {
    for piece in payload.chunks(chunk) {
        producer.write(piece).await.expect("write");
    }
    producer.close().await.expect("close");
}

fn payload(len: usize) -> Vec<u8> {
    (0..len)
        .map(|index| u8::try_from(index * 31 % 251).expect("below 251"))
        .collect()
}

#[test]
fn ten_megabytes_arrive_complete_and_in_order() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let sent = payload(10 * 1024 * 1024);
        let writer = tokio::spawn(produce(producer, sent.clone(), 64 * 1024));

        let mut reader = consumer_node.open(&hash).await.expect("open");
        let started = Instant::now();
        let got = time::timeout(BUDGET, read_all(&mut reader))
            .await
            .expect("within budget")
            .expect("read");
        let elapsed = started.elapsed();
        writer.await.expect("writer");
        println!("10 MB over loopback in {elapsed:?} (gossip pipe baseline: 0.63 s)");
        assert_eq!(
            got.len(),
            sent.len(),
            "ten megabytes arrive complete and in order"
        );
        assert!(got == sent, "bytes differ");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn an_empty_stream_reaches_the_end() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let closer = tokio::spawn(producer.close());
        let mut reader = consumer_node.open(&hash).await.expect("open");
        assert!(
            read_all(&mut reader).await.expect("read").is_empty(),
            "an empty stream reaches the end"
        );
        closer.await.expect("closer").expect("close");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn a_read_after_the_end_is_the_end_again() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let writer = tokio::spawn(produce(producer, b"once".to_vec(), 64));
        let mut reader = consumer_node.open(&hash).await.expect("open");
        assert_eq!(
            read_all(&mut reader).await.expect("read"),
            b"once",
            "a read after the end is the end again"
        );
        writer.await.expect("writer");
        // Past the reader's own `DONE` close, which the first end triggered.
        time::sleep(Duration::from_millis(500)).await;
        assert!(
            reader.read().await.expect("a read after the end").is_none(),
            "the end of stream must repeat"
        );
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn a_second_consumer_is_refused_as_taken() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let mut producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let _first = consumer_node.open(&hash).await.expect("first open");
        producer
            .attached()
            .await
            .expect("the first consumer attaches");

        let mut second = consumer_node.open(&hash).await.expect("second open");
        let error = read_all(&mut second).await.expect_err("second consumer");
        assert_eq!(refusal(&error), Some(Refused::Taken), "{error:#}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn two_racing_consumers_admit_exactly_one() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let mut producer = producer_node.create().await;
        let hash = producer.hash().clone();

        let (left, right) = tokio::join!(consumer_node.open(&hash), consumer_node.open(&hash));
        let (mut left, mut right) = (left.expect("open"), right.expect("open"));
        // Held open until both have their first answer: once the stream closes the
        // hash is spent, and a late loser would read "unknown" instead of "taken".
        producer.write(b"only one").await.expect("write");
        let (first_left, first_right) = tokio::join!(left.read(), right.read());
        let (won, lost) = match (first_left, first_right) {
            (Ok(Some(bytes)), Err(error)) | (Err(error), Ok(Some(bytes))) => (bytes, error),
            other => panic!("exactly one consumer must win: {other:?}"),
        };
        assert_eq!(
            &won[..],
            b"only one",
            "only one of two racing consumers is admitted"
        );
        assert_eq!(refusal(&lost), Some(Refused::Taken), "{lost:#}");
        producer.close().await.expect("close");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn a_wrong_secret_reads_nothing() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let mut forged: StreamHash = producer.hash().clone();
        let mut wrong = *forged.secret.as_bytes();
        wrong[0] ^= 1;
        forged.secret = StreamSecret::from(wrong);
        let mut reader = consumer_node.open(&forged).await.expect("open");
        let error = read_all(&mut reader).await.expect_err("forged hash");
        assert_eq!(refusal(&error), Some(Refused::Unknown), "{error:#}");
        drop(producer);
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn a_closed_stream_is_spent() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let writer = tokio::spawn(produce(producer, b"once".to_vec(), 64));
        let mut reader = consumer_node.open(&hash).await.expect("open");
        assert_eq!(
            read_all(&mut reader).await.expect("read"),
            b"once",
            "a closed stream is spent and reads once"
        );
        writer.await.expect("writer");

        let mut again = consumer_node.open(&hash).await.expect("open again");
        let error = read_all(&mut again).await.expect_err("spent hash");
        assert_eq!(refusal(&error), Some(Refused::Unknown), "{error:#}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn close_or_abandon_with_no_consumer_abandons_at_once() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        time::timeout(Duration::from_secs(1), producer.close_or_abandon())
            .await
            .expect("no wait for a consumer")
            .expect("abandoned");
        let mut reader = consumer_node.open(&hash).await.expect("open");
        let error = read_all(&mut reader).await.expect_err("abandoned stream");
        assert_eq!(refusal(&error), Some(Refused::Unknown), "{error:#}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn close_or_abandon_with_a_consumer_ends_the_stream() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let mut producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let mut reader = consumer_node.open(&hash).await.expect("open");
        producer.write(b"kept").await.expect("write");
        producer.close_or_abandon().await.expect("closed");
        assert_eq!(
            read_all(&mut reader).await.expect("read"),
            b"kept",
            "closing or abandoning with a consumer ends the stream"
        );
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn a_dropped_producer_refuses_later_consumers() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        drop(producer);
        let mut reader = consumer_node.open(&hash).await.expect("open");
        let error = read_all(&mut reader).await.expect_err("abandoned stream");
        assert_eq!(refusal(&error), Some(Refused::Unknown), "{error:#}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn a_producer_dropped_mid_stream_is_an_error_not_an_end() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let mut producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let mut reader = consumer_node.open(&hash).await.expect("open");
        producer.write(b"half").await.expect("write");
        drop(producer);
        let error = read_all(&mut reader)
            .await
            .expect_err("abandoned mid-stream");
        assert_eq!(refusal(&error), Some(Refused::Abandoned), "{error:#}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

/// The consumer's link can reach the producer before anything polls
/// `attached()`, and then waits in the hand-off. A producer dropped then has
/// abandoned the stream as surely as one dropped mid-write.
#[test]
fn a_producer_dropped_with_its_link_unclaimed_abandons_the_stream() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let mut reader = consumer_node.open(&hash).await.expect("open");
        // Past the acceptor's hand-off, without ever calling `attached()`.
        time::sleep(Duration::from_millis(500)).await;
        drop(producer);
        let outcome = time::timeout(BUDGET, read_all(&mut reader))
            .await
            .expect("within budget");
        let error = outcome.expect_err("an abandoned stream must not read as ended");
        assert_eq!(refusal(&error), Some(Refused::Abandoned), "{error:#}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn a_consumer_that_leaves_fails_the_write_and_spends_the_hash() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let mut producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let reader = consumer_node.open(&hash).await.expect("open");
        producer.attached().await.expect("attached");
        drop(reader);

        let chunk = vec![0; 64 * 1024];
        let failed = time::timeout(BUDGET, async {
            loop {
                if producer.write(&chunk).await.is_err() {
                    return;
                }
            }
        })
        .await;
        assert!(
            failed.is_ok(),
            "a write must fail once the consumer is gone"
        );

        let mut again = consumer_node.open(&hash).await.expect("open again");
        let error = read_all(&mut again).await.expect_err("spent hash");
        assert_eq!(refusal(&error), Some(Refused::Taken), "{error:#}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

#[test]
fn two_streams_on_one_node_stay_apart() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (producer_node, consumer_node) = (loopback().await, loopback().await);
        let (first, second) = (producer_node.create().await, producer_node.create().await);
        let (first_hash, second_hash) = (first.hash().clone(), second.hash().clone());
        let writers = (
            tokio::spawn(produce(first, payload(300_000), 4096)),
            tokio::spawn(produce(second, b"second".repeat(50_000), 1000)),
        );
        let (mut first_reader, mut second_reader) = (
            consumer_node.open(&first_hash).await.expect("open first"),
            consumer_node.open(&second_hash).await.expect("open second"),
        );
        let (first_got, second_got) =
            tokio::join!(read_all(&mut first_reader), read_all(&mut second_reader));
        assert_eq!(
            first_got.expect("first"),
            payload(300_000),
            "the first reader gets the whole first payload"
        );
        assert_eq!(
            second_got.expect("second"),
            b"second".repeat(50_000),
            "the second reader gets the whole second payload"
        );
        writers.0.await.expect("first writer");
        writers.1.await.expect("second writer");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

/// A node on the local relay, with `transport` as given.
async fn on_relay(url: &str, transport: Vec<Transport>) -> StreamNode {
    let base = StreamOpts::default();
    let relay_urls = vec![url.to_owned()];
    let options = base
        .lookup(vec![Lookup::Relay])
        .transport(transport)
        .relay_urls(relay_urls);
    StreamNode::bind(&options).await.expect("bind a relay node")
}

#[test]
fn a_relay_transport_stream_admits_a_consumer_with_no_direct_path() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        // The producer has no data channel and the consumer has no UDP, so no
        // direct path can exist between them.
        let producer_node = on_relay(&url, vec![Transport::Udp, Transport::Relay]).await;
        let consumer_node = on_relay(&url, vec![Transport::WebRtc, Transport::Relay]).await;
        let producer = producer_node.create().await;
        assert!(
            producer.hash().transport.allows(Transport::Relay),
            "the producer hash carries the relay transport"
        );
        let hash = producer.hash().clone();
        let writer = tokio::spawn(produce(producer, b"over the relay".to_vec(), 64));
        let mut reader = time::timeout(BUDGET, consumer_node.open(&hash))
            .await
            .expect("within budget")
            .expect("open");
        assert_eq!(
            read_all(&mut reader).await.expect("read"),
            b"over the relay",
            "a relay transport stream admits a consumer with no direct path"
        );
        writer.await.expect("writer");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

/// The consumer has no UDP path and the relay may not carry the bytes, so the
/// only way they arrive is the `WebRTC` data channel.
#[test]
fn a_webrtc_only_consumer_reads_over_the_data_channel() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let producer_node = on_relay(&url, vec![Transport::Udp, Transport::WebRtc]).await;
        let consumer_node = on_relay(&url, vec![Transport::WebRtc]).await;
        let producer = producer_node.create().await;
        assert!(
            !producer.hash().transport.allows(Transport::Relay),
            "the webrtc-only producer hash has no relay transport"
        );
        let hash = producer.hash().clone();
        let sent = payload(1024 * 1024);
        let writer = tokio::spawn(produce(producer, sent.clone(), 16 * 1024));
        let mut reader = time::timeout(BUDGET, consumer_node.open(&hash))
            .await
            .expect("within budget")
            .expect("open");
        let got = time::timeout(BUDGET, read_all(&mut reader))
            .await
            .expect("within budget")
            .expect("read");
        assert!(got == sent, "bytes differ");
        writer.await.expect("writer");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

/// **2 nodes that open a stream of each other at one time both read.** Only a data channel can carry the bytes, and each
/// open dials the other node for one.
#[test]
fn two_nodes_that_open_a_stream_of_each_other_once_both_read() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let left = on_relay(&url, vec![Transport::WebRtc]).await;
        let right = on_relay(&url, vec![Transport::WebRtc]).await;
        let (of_left, of_right) = (left.create().await, right.create().await);
        let (left_hash, right_hash) = (of_left.hash().clone(), of_right.hash().clone());
        let left_writer = tokio::spawn(produce(of_left, b"of the left".to_vec(), 64));
        let right_writer = tokio::spawn(produce(of_right, b"of the right".to_vec(), 64));

        let opens = async { tokio::join!(left.open(&right_hash), right.open(&left_hash)) };
        let (by_left, by_right) = time::timeout(BUDGET, opens).await.expect("within budget");
        let mut by_left = by_left.expect("the left node opens the stream of the right one");
        let mut by_right = by_right.expect("the right node opens the stream of the left one");
        assert_eq!(
            read_all(&mut by_left).await.expect("read"),
            b"of the right",
            "what the left node read"
        );
        assert_eq!(
            read_all(&mut by_right).await.expect("read"),
            b"of the left",
            "what the right node read"
        );
        left_writer.await.expect("the left writer");
        right_writer.await.expect("the right writer");
        left.close().await;
        right.close().await;
    });
}

/// Each node offers the other a data channel, and a pair has one: the node that gives its offer up reads over the
/// channel of the other offer. A second open of that node waits for the same channel, because an offer that lost to the
/// one of the peer is no failure for the caller that waits for the session. A stream has one reader, so the producer
/// refuses the other open: `Taken` while the first one reads, `Unknown` when the stream has ended.
#[test]
fn two_nodes_that_open_a_stream_of_each_other_at_one_time_both_read() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let left = on_relay(&url, vec![Transport::WebRtc]).await;
        let right = on_relay(&url, vec![Transport::WebRtc]).await;
        let (of_left, of_right) = (left.create().await, right.create().await);
        let (left_hash, right_hash) = (of_left.hash().clone(), of_right.hash().clone());
        let left_writer = tokio::spawn(produce(of_left, b"of the left".to_vec(), 64));
        let right_writer = tokio::spawn(produce(of_right, b"of the right".to_vec(), 64));

        let left_opens = async { tokio::join!(left.open(&right_hash), left.open(&right_hash)) };
        let right_opens = async { tokio::join!(right.open(&left_hash), right.open(&left_hash)) };
        let opens = async { tokio::join!(left_opens, right_opens) };
        let in_time = time::timeout(BUDGET, opens).await;
        let ((by_left, left_again), (by_right, right_again)) = in_time.expect("within budget");
        let of_nodes = [
            ("left", [by_left, left_again], b"of the right".as_slice()),
            ("right", [by_right, right_again], b"of the left"),
        ];
        for (node, answers, sent) in of_nodes {
            let mut arrived = Vec::new();
            for answer in answers {
                let mut reader = answer.expect("each open of a node has a data channel");
                match read_all(&mut reader).await {
                    Ok(bytes) => arrived.push(bytes),
                    Err(error) => assert!(
                        matches!(refusal(&error), Some(Refused::Taken | Refused::Unknown)),
                        "{node}: {error:#}"
                    ),
                }
            }
            assert_eq!(
                arrived,
                [sent],
                "a stream has one reader, so one open of the {node} node reads it"
            );
        }
        left_writer.await.expect("the left writer");
        right_writer.await.expect("the right writer");
        left.close().await;
        right.close().await;
    });
}

/// The producer has no UDP path, the relay may not carry the bytes, and the
/// consumer has `WebRTC` off: no lane can exist, so the open fails at once
/// rather than after the direct-path probe.
#[test]
fn a_consumer_with_no_lane_to_a_webrtc_only_producer_fails_fast() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let producer_node = on_relay(&url, vec![Transport::WebRtc]).await;
        let consumer_node = on_relay(&url, vec![Transport::Udp]).await;
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let started = Instant::now();
        let error = consumer_node.open(&hash).await.expect_err("no lane");
        let elapsed = started.elapsed();
        assert_eq!(refusal(&error), Some(Refused::RelayRefused), "{error:#}");
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

/// A `WebRTC` session that attaches makes its answerer dial the offerer on the nudge ALPN, to move
/// the connections of the pair onto the session. A stream node with `WebRTC` must serve that ALPN,
/// or the dial fails with a TLS alert 120 and the node logs a warning for it.
#[test]
fn a_stream_node_with_webrtc_serves_the_nudge_of_a_peer() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let node = loopback().await;
        let producer = node.create().await;
        let address = producer.hash().address.clone();
        let dialer = iroh::Endpoint::bind(presets::Minimal)
            .await
            .expect("bind a dialer");
        let nudge = dialer.connect(address, direct::NUDGE_ALPN).await;
        assert!(nudge.is_ok(), "the nudge was refused: {:?}", nudge.err());
        dialer.close().await;
        node.close().await;
    });
}

/// The mirror case: the reader has only a data channel, and the producer
/// runs none. The hash says so, so the open fails at once instead of offering
/// a round the producer cannot answer.
#[test]
fn a_webrtc_only_consumer_of_a_producer_without_webrtc_fails_fast() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let producer_node = on_relay(&url, vec![Transport::Udp]).await;
        let consumer_node = on_relay(&url, vec![Transport::WebRtc]).await;
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let started = Instant::now();
        let error = consumer_node.open(&hash).await.expect_err("no lane");
        let elapsed = started.elapsed();
        assert_eq!(refusal(&error), Some(Refused::RelayRefused), "{error:#}");
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

/// The consumer's list refuses relay payload even when the producer's allows
/// it. A producer with no UDP and a consumer with no data channel share only
/// the relay, so the open fails at once instead of streaming over it.
#[test]
fn a_consumer_without_relay_payload_refuses_a_relay_only_pair() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let producer_node = on_relay(&url, vec![Transport::WebRtc, Transport::Relay]).await;
        let consumer_node = on_relay(&url, vec![Transport::Udp]).await;
        let producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let started = Instant::now();
        let error = consumer_node.open(&hash).await.expect_err("relay only");
        let elapsed = started.elapsed();
        assert_eq!(refusal(&error), Some(Refused::RelayRefused), "{error:#}");
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
        producer_node.close().await;
        consumer_node.close().await;
    });
}

/// A node made to read a hash can produce as well, and the hash it mints must
/// carry its home relay like one from `bind` does.
#[test]
fn a_hash_minted_by_a_bind_for_node_carries_its_relay() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let first = on_relay(&url, vec![Transport::Udp]).await;
        let given = first.create().await.hash().clone();
        let node = StreamNode::bind_for(&given).await.expect("bind for");
        let minted = node.create().await.hash().clone();
        assert!(
            minted.address.relay_urls().next().is_some(),
            "no relay in {:?}",
            minted.address
        );
        node.close().await;
        first.close().await;
    });
}

/// A relay URL in front of `real` that holds each new connection for `delay` before it forwards.
async fn slow_front(real: &iroh::RelayUrl, delay: Duration) -> iroh::RelayUrl {
    let host = real.host_str().expect("a host");
    let real_port = real.port().expect("a port");
    let upstream = format!("{host}:{real_port}");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let address = listener.local_addr().expect("the bound address");
    let port = address.port();
    tokio::spawn(async move {
        while let Ok((mut stream, _peer)) = listener.accept().await {
            let upstream = upstream.clone();
            tokio::spawn(async move {
                time::sleep(delay).await;
                if let Ok(mut onward) = TcpStream::connect(&upstream).await {
                    drop(io::copy_bidirectional(&mut stream, &mut onward).await);
                }
            });
        }
    });
    let url: iroh::RelayUrl = format!("http://127.0.0.1:{port}/").parse().expect("a URL");
    url
}

/// The relays of a hash that a node mints at once, and of one that it mints once its measurement
/// is long over.
async fn hash_relays(list: &[&iroh::RelayUrl]) -> (Vec<iroh::RelayUrl>, Vec<iroh::RelayUrl>) {
    let mut options = StreamOpts::default();
    options.lookup = vec![Lookup::Relay];
    let urls: Vec<String> = list.iter().map(ToString::to_string).collect();
    options.relay_urls = urls;
    let node = StreamNode::bind(&options).await.expect("bind");
    let early = node.create().await;
    time::sleep(Duration::from_secs(4)).await;
    let later = node.create().await;
    let relays = |producer: &Producer| {
        let address = &producer.hash().address;
        address.relay_urls().cloned().collect()
    };
    let found = (relays(&early), relays(&later));
    node.close().await;
    found
}

#[test]
fn a_hash_minted_right_after_the_bind_names_the_relay_that_the_node_stays_on() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let (behind, _slow_relay) = test_relay::spawn_plain().await.expect("relay");
        let slow = slow_front(&behind, Duration::from_millis(400)).await;
        let (fast, _fast_relay) = test_relay::spawn_plain().await.expect("relay");

        let (cold, cold_later) = hash_relays(&[&slow, &fast]).await;
        // The process now holds the result of the measurement.
        let (warm, warm_later) = hash_relays(&[&slow, &fast]).await;

        assert_eq!(
            cold_later,
            vec![fast.clone()],
            "cold, after the measurement"
        );
        assert_eq!(cold, cold_later, "cold, right after the bind");
        assert_eq!(warm_later, vec![fast], "warm, after the measurement");
        assert_eq!(warm, warm_later, "warm, right after the bind");
    });
}

#[test]
fn a_hash_names_a_live_relay_when_the_first_relay_is_down() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let down: iroh::RelayUrl = "http://127.0.0.1:1/".parse().expect("a URL");
        let (live, _relay) = test_relay::spawn_plain().await.expect("relay");

        let (early, _later) = hash_relays(&[&down, &live]).await;

        assert_eq!(early, vec![live], "the hash names the live relay");
    });
}

const PIECES: usize = 10;
const PIECE: usize = 4 * 1024;

async fn node_on_relay(url: &str, transport: &[Transport]) -> StreamNode {
    let relayed: StreamOpts = StreamOpts::default().lookup(vec![Lookup::Relay]);
    let options: StreamOpts = relayed
        .transport(transport.to_vec())
        .relay_urls(vec![url.to_owned()]);
    StreamNode::bind(&options).await.expect("bind a relay node")
}

/// A producer node and a consumer node with no UDP, so each open needs the data channel.
async fn lane_pair(url: &str, relay: bool) -> (StreamNode, StreamNode) {
    let extra: &[Transport] = if relay { &[Transport::Relay] } else { &[] };
    let producer = [&[Transport::Udp, Transport::WebRtc], extra].concat();
    let consumer = [&[Transport::WebRtc], extra].concat();
    (
        node_on_relay(url, &producer).await,
        node_on_relay(url, &consumer).await,
    )
}

/// A new stream that is written slowly, so that it is still open when a later open arrives.
async fn slow_stream(node: &StreamNode) -> StreamHash {
    let mut producer = node.create().await;
    let hash = producer.hash().clone();
    tokio::spawn(async move {
        for _ in 0..PIECES {
            if producer.write(&[7; PIECE]).await.is_err() {
                return;
            }
            time::sleep(Duration::from_millis(30)).await;
        }
        let _ = producer.close().await;
    });
    hash
}

async fn open_after(node: &StreamNode, hash: &StreamHash, delay: Duration) -> usize {
    time::sleep(delay).await;
    let mut reader = time::timeout(BUDGET, node.open(hash))
        .await
        .expect("the open ends")
        .expect("the open succeeds");
    let read = time::timeout(BUDGET, read_all(&mut reader))
        .await
        .expect("the read ends");
    read.expect("the read succeeds").len()
}

/// Two opens to one producer at the same time, or close behind each other, make one data channel.
#[test]
fn two_opens_to_one_producer_both_read_their_stream() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        for relay in [false, true] {
            for gap_ms in [0, 10, 20, 25, 30] {
                let (producer, consumer) = lane_pair(&url, relay).await;
                let first = slow_stream(&producer).await;
                let second = slow_stream(&producer).await;
                let read = tokio::join!(
                    open_after(&consumer, &first, Duration::ZERO),
                    open_after(&consumer, &second, Duration::from_millis(gap_ms)),
                );
                assert_eq!(
                    read,
                    (PIECES * PIECE, PIECES * PIECE),
                    "both streams arrive whole: gap {gap_ms} ms, relay {relay}"
                );
                consumer.close().await;
                producer.close().await;
            }
        }
    });
}

/// An open that its caller drops in the middle does not spoil the next one.
#[test]
fn an_open_after_a_dropped_open_reads_its_stream() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (url, _relay) = test_relay::spawn_plain().await.expect("relay");
        let url = url.to_string();
        let (producer, consumer) = lane_pair(&url, false).await;
        let first = slow_stream(&producer).await;
        let second = slow_stream(&producer).await;
        // 1 poll starts the offer of the lane, and no offer is answered within it.
        let dropped = future::poll_once(consumer.open(&first)).await;
        assert!(dropped.is_none(), "the first open is dropped in the middle");
        assert_eq!(
            open_after(&consumer, &second, Duration::ZERO).await,
            PIECES * PIECE,
            "the second stream arrives whole"
        );
        consumer.close().await;
        producer.close().await;
    });
}
