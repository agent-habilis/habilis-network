//! The end mark of a reader, on the wire.

use std::sync::mpsc;
use std::thread;

use tokio::sync::oneshot;
use tokio::{runtime, task};

use crate::{StreamNode, StreamOpts};

async fn loopback() -> StreamNode {
    StreamNode::bind(&StreamOpts::default())
        .await
        .expect("bind a loopback node")
}

/// The consumer blocks its only thread, so it acknowledges nothing that the producer writes. Then its close carries the
/// mark, written here as the literals of the wire.
#[test]
fn the_end_mark_ends_a_stream_well_with_no_acknowledgment() {
    let guard = ::habilis_network_test_tracing::init();
    ::habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let producer_node = loopback().await;
        let mut producer = producer_node.create().await;
        let hash = producer.hash().clone();
        let (attach, attached) = oneshot::channel();
        let (stops, stopped) = oneshot::channel();
        let (written, goes_on) = mpsc::channel();
        let consumer = thread::spawn(move || {
            let runtime = runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            runtime.block_on(async {
                let node = loopback().await;
                let reader = node.open(&hash).await.expect("open");
                attached.await.expect("the producer is attached");
                stops.send(()).expect("the test waits for it");
                goes_on.recv().expect("the producer wrote");
                reader.connection.close(0_u32.into(), b"done");
                node.close().await;
            });
        });

        producer.attached().await.expect("the consumer attaches");
        attach.send(()).expect("the consumer waits for it");
        stopped.await.expect("the consumer stops");
        producer.write(&[7; 1024]).await.expect("write");
        written.send(()).expect("the consumer waits for it");
        let closed = producer.close().await;
        let joined = task::spawn_blocking(|| consumer.join());
        joined.await.expect("a thread").expect("the consumer");
        assert!(closed.is_ok(), "the consumer has the end: {closed:?}");
        producer_node.close().await;
    });
}
