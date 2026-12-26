//! A node that joins a topic and has no relay connection says so once, and the creator of a
//! room on the same dead relay says nothing. The relay is a closed port of this host, so no
//! traffic leaves the machine.

#![cfg(feature = "host")]

use habilis_network::protocol::messages::Authored;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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

/// 1 stalled join, and when it came.
#[derive(Debug, Clone, Copy)]
struct Report {
    cause: JoinStall,
    topic: bool,
    at: Instant,
}

/// Records every stalled join that the engine reports.
#[derive(Default)]
struct Stalls(Mutex<Vec<Report>>);

impl Stalls {
    fn seen(&self) -> Vec<Report> {
        self.0.lock().expect("no poison").clone()
    }
}

impl NodeSink for Stalls {
    fn emit(&self, event: NodeEvent) {
        if let NodeEvent::JoinStalled { cause, topic } = event {
            let at = Instant::now();
            self.0
                .lock()
                .expect("no poison")
                .push(Report { cause, topic, at });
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

        // Read before the setup of the joiner, so its stall time cannot start earlier.
        let started = Instant::now();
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
        time::timeout(Duration::from_secs(90), async {
            while joiner_saw.seen().is_empty() {
                time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the joiner reports");
        // The span of the 2 readings after the first report: 5 s, then 15 s.
        time::sleep(Duration::from_secs(22)).await;
        let reports = joiner_saw.seen();
        let [report] = reports.as_slice() else {
            panic!("one report, and no repeat while the cause holds: {reports:?}");
        };
        assert_eq!(
            (report.cause, report.topic),
            (JoinStall::NoRelay, true),
            "a topic joiner with no relay connection"
        );
        let after = report.at.duration_since(started);
        assert!(after >= Duration::from_secs(20), "too early: {after:?}");
        let said = creator_saw.seen();
        assert!(said.is_empty(), "a creator never reports: {said:?}");

        joiner.leave().await.expect("the joiner leaves");
        creator.leave().await.expect("the creator leaves");
    });
}
