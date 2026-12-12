//! A ping round that is in flight when the node leaves is finalized with the pongs that it has, so
//! the caller of the round gets an answer.

#![cfg(feature = "host")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::ops;
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{LookupOpts, Nickname};
use habilis_network::runtime::{
    Node, SetupKind, SetupParams, SignalHandling, derive_topic_mesh_with, setup_mesh,
};
use tokio::sync::{Notify, oneshot};
use tokio::time;

type Rtts = Vec<(Nickname, u64)>;

/// A session request starts one ping round, and `started` tells the test that the round is armed.
struct Pinger {
    // the test waits on the wake that the driver rings from the loop task
    started: Arc<Notify>,
}

#[habilis_network::async_trait]
impl NodeApp for Pinger {
    fn classify(&self, _message: &Authored) -> AppClass {
        AppClass::BEAT.union(AppClass::VALID)
    }

    async fn on_app_frame(
        &mut self,
        _frame: InboundApp<'_>,
        _state: &mut EventLoopState,
        _ctx: &HandlerCtx<'_>,
    ) -> bool {
        false
    }
}

#[habilis_network::async_trait]
impl NodeDriver for Pinger {
    type Session = oneshot::Sender<Rtts>;
    type Http = ();
    type Ipc = serde_json::Value;

    async fn handle_session(
        &mut self,
        response: Self::Session,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) -> bool {
        ops::start_ping_round(state, context, Some(response)).await;
        self.started.notify_one();
        true
    }
}

/// Counts each `PingReport` that the engine emits.
#[derive(Default)]
struct Reports(Mutex<usize>);

impl NodeSink for Reports {
    fn emit(&self, event: NodeEvent) {
        if let NodeEvent::PingReport { .. } = event {
            *self.0.lock().expect("no poison") += 1;
        }
    }
}

#[test]
fn a_ping_round_in_flight_is_answered_when_the_node_leaves() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let nonce: u64 = rand::random();
        let topic = format!("ping-at-leave-{nonce}");
        let mesh =
            derive_topic_mesh_with(&topic, LookupOpts::loopback()).expect("derive a loopback mesh");
        // the sink is shared with the node that writes to it, and the test reads it
        let reports = Arc::new(Reports::default());
        // the test waits on the wake that the driver rings from the loop task
        let started = Arc::new(Notify::new());
        // the sink is shared with the node that writes to it, and the test reads it
        let sink = Arc::clone(&reports);
        let config = setup_mesh(
            SetupKind::Topic {
                mesh,
                topic_string: topic,
            },
            SetupParams::new(Nickname::try_new("alice").expect("valid nickname"), sink)
                .max_connections(16),
        )
        .await
        .expect("setup_mesh on a loopback mesh must not touch the network");
        let driver = Pinger {
            // the test waits on the wake that the driver rings from the loop task
            started: Arc::clone(&started),
        };
        let node = Node::spawn(config, driver, None, SignalHandling::Leave);

        let (response, rows) = oneshot::channel();
        node.send(response)
            .await
            .expect("the ping request reaches the loop");
        time::timeout(Duration::from_secs(30), started.notified())
            .await
            .expect("the round starts");
        node.leave().await.expect("the node leaves");

        let answer = time::timeout(Duration::from_secs(5), rows)
            .await
            .expect("the caller is not left to wait");
        assert_eq!(
            answer,
            Ok(Vec::new()),
            "the round in flight was dropped at the leave, and its caller got no answer"
        );
        assert_eq!(
            *reports.0.lock().expect("no poison"),
            1,
            "the round is reported once"
        );
    });
}
