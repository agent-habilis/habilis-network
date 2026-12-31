//! The refusal side of the relay transport policy, on a real relay.
//!
//! Two nodes whose only path is a local iroh relay — UDP transports cleared,
//! `WebRTC` off — never link on a mesh whose relay is lookup only: the
//! beacon's accept gate holds each inbound gossip connection until iroh
//! selects a direct path, and here none can ever be selected. The same two
//! nodes on a mesh that lets the relay carry payload link within seconds,
//! which is what proves the first run failed for the right reason.
//!
//! Run with `cargo test -p habilis-network --features iroh-test-utils --test
//! relay_lookup_only_refusal`.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use habilis_network::protocol::messages::Authored;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::iroh::RelayUrl;
use habilis_network::net::TransportOpts;
use habilis_network::protocol::{
    LookupOpts, MeshConfig, MessageKind, Nickname, PresenceSubtype, RelayChoice, TransportPolicy,
};
use habilis_network::runtime::{
    Node, SetupKind, SetupParams, derive_topic_mesh_config, setup_mesh,
};
use tokio::sync::Notify;

use habilis_network::net::test_relay;
use habilis_network::runtime;
use tokio::time;
/// The do-nothing application: presence alone forms a mesh.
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

/// Records every `joined` presence the engine surfaces.
#[derive(Default)]
struct Joined {
    peers: Mutex<Vec<Nickname>>,
    changed: Notify,
}

impl NodeSink for Joined {
    fn emit(&self, event: NodeEvent) {
        if let NodeEvent::Presence { message, .. } = event
            && let MessageKind::Presence {
                subtype: PresenceSubtype::Joined,
            } = message.kind
        {
            self.peers
                .lock()
                .expect("no poison")
                .push(message.author.clone());
            self.changed.notify_waiters();
        }
    }
}

impl Joined {
    async fn wait_for(&self, nick: &Nickname, deadline: Duration) -> bool {
        let seen = || self.peers.lock().expect("no poison").contains(nick);
        let wait = async {
            loop {
                let changed = self.changed.notified();
                if seen() {
                    return;
                }
                changed.await;
            }
        };
        time::timeout(deadline, wait).await.is_ok() || seen()
    }
}

/// A node that can reach the other only through `relay`: no UDP transports,
/// no `WebRTC`, no mDNS or DHT.
async fn spawn(
    topic: &str,
    nick: &str,
    relay: &RelayUrl,
    relay_transport: bool,
    // each member's sink is shared with the node that writes to it, and the test reads it
    sink: Arc<Joined>,
) -> Node<Probe> {
    let lookups: LookupOpts = LookupOpts::new(RelayChoice::Custom(vec![relay.clone().into()]));
    let mesh = derive_topic_mesh_config(
        topic,
        MeshConfig::new(
            lookups,
            None,
            None,
            TransportPolicy::default().relay_transport(relay_transport),
        ),
    )
    .expect("derive a relay-only mesh");
    let author = Nickname::try_new(nick).expect("valid nickname");
    let transports: TransportOpts = TransportOpts::default()
        .udp(false)
        .relay(true)
        .webrtc(false);
    let params = SetupParams::new(author, sink)
        .max_connections(16)
        .transports(transports);
    let config: runtime::EventLoopConfig = setup_mesh(
        SetupKind::Topic {
            mesh,
            topic_string: topic.to_owned(),
        },
        params,
    )
    .await
    .expect("setup_mesh against a local relay");
    Node::spawn(config, Probe, None)
}

/// Whether `logs` hold the line that says that the node `id` serves the rendezvous.
fn claims_beacon(logs: &str, id: &str) -> bool {
    let node = format!("node={id}");
    logs.lines().any(|line| {
        line.contains("beacon role active") && line.split_whitespace().any(|word| word == node)
    })
}

#[test]
fn the_wait_takes_no_beacon_line_of_another_node() {
    let foreign = "INFO beacon role active: serving the rendezvous node=aaaaaaaaaa";
    let own = "INFO beacon role active: serving the rendezvous node=bbbbbbbbbb";
    assert!(
        !claims_beacon(foreign, "bbbbbbbbbb"),
        "the line of another node"
    );
    assert!(
        claims_beacon(&format!("{foreign}\n{own}"), "bbbbbbbbbb"),
        "the line of this node"
    );
}

/// Whether two relay-only nodes see each other join within `deadline`.
async fn pair_links(relay: &RelayUrl, relay_transport: bool, deadline: Duration) -> bool {
    let nonce: u64 = rand::random();
    let topic = format!("relay-refusal-{relay_transport}-{nonce}");
    // each member's sink is shared with the node that writes to it, and the test reads it
    let alice_saw = Arc::new(Joined::default());
    // each member's sink is shared with the node that writes to it, and the test reads it
    let bob_saw = Arc::new(Joined::default());
    habilis_network_test_tracing::clear_captured_logs();
    let alice = spawn(
        &topic,
        "alice",
        relay,
        relay_transport,
        Arc::clone(&alice_saw),
    )
    .await;
    // Let alice's probe-before-claim finish and the beacon come up before
    // bob joins, as a creator does in practice; two simultaneous starts
    // both claim the beacon and spend the run shedding the rival copy.
    // The line of this alice: a member of an earlier pair can write its own late.
    let alice_id = alice.endpoint_id().fmt_short().to_string();
    let beacon_up = async {
        while !claims_beacon(&habilis_network_test_tracing::captured_logs(), &alice_id) {
            time::sleep(Duration::from_millis(100)).await;
        }
    };
    assert!(
        time::timeout(Duration::from_mins(1), beacon_up)
            .await
            .is_ok(),
        "node {alice_id} never claimed the beacon: {}",
        habilis_network_test_tracing::captured_logs()
    );
    let bob = spawn(&topic, "bob", relay, relay_transport, Arc::clone(&bob_saw)).await;

    let bob_nick = Nickname::try_new("bob").expect("valid");
    let alice_nick = Nickname::try_new("alice").expect("valid");
    let linked = alice_saw.wait_for(&bob_nick, deadline).await
        && bob_saw.wait_for(&alice_nick, deadline).await;

    alice.leave().await.expect("alice leaves");
    bob.leave().await.expect("bob leaves");
    linked
}

#[test]
fn relay_only_pair_links_only_when_the_relay_may_carry_payload() {
    let guard = habilis_network_test_tracing::init_capturing("habilis_network=info");
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        // Plain HTTP, the same relay flavour the browser matrix uses.
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay server");

        // The control first: the pair *can* meet through this relay.
        assert!(
            pair_links(&relay, true, Duration::from_mins(1)).await,
            "with the relay as a transport the pair must link through it: {}",
            habilis_network_test_tracing::captured_logs()
        );

        // The gate holds each inbound gossip connection for `PROBE_DEADLINE`
        // (15 s) and then closes it; the deadline here outlasts that plus one
        // heal-tick retry, so a link would have had every chance to form.
        assert!(
            !pair_links(&relay, false, Duration::from_secs(40)).await,
            "with the relay lookup only a relay-only pair must never link: {}",
            habilis_network_test_tracing::captured_logs()
        );
    });
}
