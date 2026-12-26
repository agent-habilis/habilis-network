//! A node that joins a topic and has no relay connection says so once, and the creator of a
//! room on the same dead relay says nothing. The relay is a closed port of this host, so no
//! traffic leaves the machine.

#![cfg(feature = "host")]

use habilis_network::protocol::messages::Authored;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, JoinStall, NodeApp, NodeDriver, NodeEvent,
    NodeSink,
};
use habilis_network::iroh::RelayUrl;
use habilis_network::protocol::{LookupOpts, MeshConfig, MeshName, Nickname, RelayChoice};
use habilis_network::runtime::{
    Node, SetupKind, SetupParams, SignalHandling, derive_topic_mesh_with, setup_mesh,
};
use tokio::time;

/// The do-nothing application.
struct Probe;

#[habilis_network::async_trait]
impl NodeApp for Probe {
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
impl NodeDriver for Probe {
    type Session = ();
    type Http = ();
    type Ipc = serde_json::Value;
}

/// Records every stalled join that the engine reports.
#[derive(Default)]
struct Stalls(Mutex<Vec<(JoinStall, bool)>>);

impl Stalls {
    fn seen(&self) -> Vec<(JoinStall, bool)> {
        self.0.lock().expect("no poison").clone()
    }
}

impl NodeSink for Stalls {
    fn emit(&self, event: NodeEvent) {
        if let NodeEvent::JoinStalled { cause, topic } = event {
            self.0.lock().expect("no poison").push((cause, topic));
        }
    }
}

/// Lookups with 1 relay that nothing listens on.
fn dead_relay() -> LookupOpts {
    let relay: RelayUrl = "http://127.0.0.1:1/".parse().expect("a relay URL");
    LookupOpts::new(RelayChoice::Custom(vec![relay]))
}

// each sink is shared with the node that writes to it, and the test reads it
async fn spawn(kind: SetupKind, nick: &str, sink: Arc<Stalls>) -> Node<Probe> {
    let author = Nickname::try_new(nick).expect("valid nickname");
    let config = setup_mesh(kind, SetupParams::new(author, sink).max_connections(8))
        .await
        .expect("a dead relay does not fail the setup");
    Node::spawn(config, Probe, None, SignalHandling::Leave)
}

#[test]
fn a_joiner_with_a_dead_relay_says_no_relay_once_and_a_creator_says_nothing() {
    let guard = habilis_network_test_tracing::init();
    // The dead relay is the subject: iroh warns at each dial of it.
    guard.allow_warn("iroh::net_report::reportgen", "probe failed");
    guard.allow_warn(
        "iroh::socket::transports::relay::actor",
        "Failed to connect to relay server",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let nonce: u64 = rand::random();
        let topic = format!("join-stall-{nonce}");
        // the node writes to the sink and the test reads it
        let joiner_saw = Arc::new(Stalls::default());
        // the node writes to the sink and the test reads it
        let creator_saw = Arc::new(Stalls::default());
        let joiner = spawn(
            SetupKind::Topic {
                mesh: derive_topic_mesh_with(&topic, dead_relay()).expect("derive the topic mesh"),
                topic_string: topic.clone(),
            },
            "joiner",
            // the same sink as above, for the node
            Arc::clone(&joiner_saw),
        )
        .await;
        let lookups = dead_relay();
        let transport = MeshConfig::default_transport(&lookups);
        let creator = spawn(
            SetupKind::Create {
                name: MeshName::try_new("join-stall").expect("a name"),
                config: MeshConfig::new(lookups, None, None, transport),
                advertise: None,
                password: None,
                invite_only: false,
            },
            "creator",
            // the same sink as above, for the node
            Arc::clone(&creator_saw),
        )
        .await;

        // Nothing comes before the 20 s of the stall time.
        time::sleep(Duration::from_secs(15)).await;
        assert_eq!(joiner_saw.seen(), Vec::new(), "too early");
        // Past the stall time and 2 readings after it.
        time::sleep(Duration::from_secs(18)).await;
        assert_eq!(
            joiner_saw.seen(),
            vec![(JoinStall::NoRelay, true)],
            "one report, and no repeat while the cause holds"
        );
        assert_eq!(creator_saw.seen(), Vec::new(), "a creator never reports");

        joiner.leave().await.expect("the joiner leaves");
        creator.leave().await.expect("the creator leaves");
    });
}
