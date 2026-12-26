//! A joiner that never linked tries again before the next heal tick.
//!
//! The creator of this mesh starts after the fast window of the joiner is over. The joiner never
//! claims (`Never`), so no probe of its own finds the creator for it.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::net::test_relay;
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{
    Lookup, Mesh, MeshConfig, MeshName, MessageKind, Nickname, PresenceSubtype, RelayList, Seed,
};
use habilis_network::runtime::{
    CoHostPolicy, Node, SetupKind, SetupParams, SignalHandling, setup_mesh,
};
use habilis_network::util::tuning::{self, Tuning};
use tokio::sync::Notify;
use tokio::time;

use std::process;

/// A seed that differs from run to run, so that the ladder of one run is not the ladder of another
/// run on the same host.
fn fresh_seed() -> Seed {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_nanos();
    let mut bytes = [0u8; 32];
    let chunks = bytes.chunks_mut(16).enumerate();
    for (index, chunk) in chunks {
        let value = nanos.rotate_left(u32::try_from(index * 17).expect("small"))
            ^ u128::from(process::id());
        chunk.copy_from_slice(&value.to_le_bytes());
    }
    Seed::new(bytes)
}

/// Presence alone forms the mesh.
struct Inert;

#[habilis_network::async_trait]
impl NodeApp for Inert {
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
impl NodeDriver for Inert {
    type Session = ();
    type Http = ();
    type Ipc = serde_json::Value;

    async fn handle_session(
        &mut self,
        (): Self::Session,
        _state: &mut EventLoopState,
        _ctx: &HandlerCtx<'_>,
    ) -> bool {
        false
    }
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

fn nick(name: &str) -> Nickname {
    Nickname::try_new(name).expect("valid nickname")
}

// each member's sink is shared with the node that writes to it, and the test reads it
async fn spawn(mesh: &Mesh, name: &str, cohost: CoHostPolicy) -> (Node<Inert>, Arc<Joined>) {
    // each member's sink is shared with the node that writes to it, and the test reads it
    let sink = Arc::new(Joined::default());
    let params = SetupParams::new(nick(name), Arc::clone(&sink))
        .max_connections(16)
        .cohost(cohost);
    let config = setup_mesh(
        SetupKind::Join {
            mesh: mesh.clone(),
            password: None,
        },
        params,
    )
    .await
    .expect("setup_mesh on a loopback mesh must not touch the network");
    (
        Node::spawn(config, Inert, None, SignalHandling::Leave),
        sink,
    )
}

/// The creator starts this long after the joiner: past the window and the first 3 tries.
const CREATOR_LATE: Duration = Duration::from_millis(13_500);

/// From the start of the creator to the link. With the tries it was about 1.1 s; with none, about
/// 7.6 s, on a dial that the joiner had started before.
const LINK_WITHIN: Duration = Duration::from_millis(5_500);

/// Past the end of this test, so that no heal tick takes part.
const NO_HEAL_TICK: Duration = Duration::from_mins(10);

#[test]
fn a_joiner_that_never_linked_tries_again_before_the_heal_tick() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        tuning::init(Tuning::DEFAULTS.heal_interval(NO_HEAL_TICK));
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let relays: RelayList = relay.to_string().parse().expect("a relay list");
        let config =
            MeshConfig::resolve(&[Lookup::Relay], Some(relays), &[]).expect("a relay mesh");
        let mesh = Mesh::try_new(
            fresh_seed(),
            MeshName::try_new("late").expect("a name"),
            config,
        )
        .expect("a mesh");
        let (joiner, joiner_sink) = spawn(&mesh, "joiner", CoHostPolicy::Never).await;
        time::sleep(CREATOR_LATE).await;
        let started = Instant::now();
        let (origin, _origin_sink) = spawn(&mesh, "origin", CoHostPolicy::Eager).await;

        let linked = joiner_sink
            .wait_for(&nick("origin"), Duration::from_secs(60))
            .await;
        let took = started.elapsed();
        println!("time to link from the start of the creator: {took:?}");
        let _ = joiner.leave().await;
        let _ = origin.leave().await;
        assert!(linked, "the joiner never met the creator");
        assert!(
            took < LINK_WITHIN,
            "the first link took {took:?}: no try came"
        );
    });
}
