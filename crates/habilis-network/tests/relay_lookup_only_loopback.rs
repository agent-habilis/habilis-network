//! Two real habilis-network nodes on a loopback mesh with the default transport policy
//! — the relay is lookup only — must still form a mesh.
//!
//! Loopback has no relay at all, so every path is direct: this proves the
//! probe-then-graft gate never *blocks* a pair that has a direct path. It
//! cannot prove the refusal side (that needs a relay and a NAT); that is the
//! manual `mesh_peer` run in the plan.

#![cfg(feature = "host")]

use habilis_network::protocol::messages::Authored;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::protocol::{LookupOpts, MessageKind, Nickname, PresenceSubtype, Transport};
use habilis_network::runtime::{Node, SetupKind, SetupParams, derive_topic_mesh_with, setup_mesh};
use tokio::sync::Notify;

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

// each member's sink is shared with the node that writes to it, and the test reads it
async fn spawn(topic: &str, nick: &str, sink: Arc<Joined>) -> Node<Probe> {
    let mesh =
        derive_topic_mesh_with(topic, LookupOpts::loopback()).expect("derive a loopback mesh");
    assert!(
        !mesh.transport().allows(Transport::Relay),
        "the default policy keeps the relay for lookup only"
    );
    let author = Nickname::try_new(nick).expect("valid nickname");
    let config = setup_mesh(
        SetupKind::Topic {
            mesh,
            topic_string: topic.to_owned(),
        },
        SetupParams::new(author, sink).max_connections(16),
    )
    .await
    .expect("setup_mesh on a loopback mesh must not touch the network");
    Node::spawn(config, Probe, None)
}

#[test]
fn two_loopback_nodes_mesh_with_the_relay_lookup_only() {
    // The lines of iroh name each dial, so a refused one shows who dialed whom, where, and with which protocol.
    let guard = habilis_network_test_tracing::init_capturing(
        "iroh=info,iroh::endpoint=debug,iroh::_events::conn=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let nonce: u64 = rand::random();
        let topic = format!("relay-lookup-only-{nonce}");
        // each member's sink is shared with the node that writes to it, and the test reads it
        let alice_saw = Arc::new(Joined::default());
        // each member's sink is shared with the node that writes to it, and the test reads it
        let bob_saw = Arc::new(Joined::default());
        let alice = spawn(&topic, "alice", Arc::clone(&alice_saw)).await;
        let bob = spawn(&topic, "bob", Arc::clone(&bob_saw)).await;

        let deadline = Duration::from_secs(45);
        let bob_nick = Nickname::try_new("bob").expect("valid");
        let alice_nick = Nickname::try_new("alice").expect("valid");
        assert!(
            alice_saw.wait_for(&bob_nick, deadline).await,
            "alice never saw bob join: the graft gate held a direct pair"
        );
        assert!(
            bob_saw.wait_for(&alice_nick, deadline).await,
            "bob never saw alice join: the graft gate held a direct pair"
        );

        alice.leave().await.expect("alice leaves");
        bob.leave().await.expect("bob leaves");
    });
}
