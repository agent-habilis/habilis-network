//! A mesh that only gossips: no member sends a directed message, so no pair has a path watcher.
//! Each gossip neighbor still has a path in the topology snapshot of each member as soon as it is a
//! neighbor, and the path is the one that `peer_path` gives at the same instant. The members are
//! on this computer, so each direct path reads `local`.

#![cfg(feature = "host")]

use std::process;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, SilentSink,
    TopologySnapshot,
};
use habilis_network::iroh::EndpointId;
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{Mesh, MeshConfig, MeshName, Nickname, Seed};
use habilis_network::runtime::{CoHostPolicy, Node, SetupKind, SetupParams, setup_mesh};
use habilis_network::topology::PathPlace;
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::time;

const MEMBERS: [&str; 4] = ["ann", "ben", "cat", "dan"];
/// Long enough for four members on loopback to link each other.
const DEADLINE: Duration = Duration::from_secs(60);

/// The snapshot of one member, and what `peer_path` says for each of its peers at that instant.
struct Reading {
    snapshot: TopologySnapshot,
    paths: Vec<Value>,
}

struct Reader;

#[habilis_network::async_trait]
impl NodeApp for Reader {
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
impl NodeDriver for Reader {
    type Session = oneshot::Sender<Reading>;
    type Http = ();
    type Ipc = Value;

    async fn handle_session(
        &mut self,
        reply: Self::Session,
        state: &mut EventLoopState,
        _ctx: &HandlerCtx<'_>,
    ) -> bool {
        let snapshot = state.topology_snapshot();
        let paths: Vec<Value> = snapshot
            .peers
            .iter()
            .map(|peer| {
                let endpoint: EndpointId = peer.endpoint.parse().expect("an endpoint id");
                serde_json::to_value(state.peer_path(endpoint)).expect("a path serializes")
            })
            .collect();
        let _ = reply.send(Reading { snapshot, paths });
        false
    }
}

/// A seed that differs from run to run, so that the ladder of one run is not the ladder of another
/// run on the same host.
fn fresh_seed() -> Seed {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_nanos();
    let mut bytes = [0u8; 32];
    for (index, chunk) in bytes.chunks_mut(16).enumerate() {
        let value = nanos.rotate_left(u32::try_from(index * 17).expect("small"))
            ^ u128::from(process::id());
        chunk.copy_from_slice(&value.to_le_bytes());
    }
    Seed::new(bytes)
}

async fn spawn(mesh: &Mesh, name: &str, cohost: CoHostPolicy) -> Node<Reader> {
    let nick = Nickname::try_new(name).expect("valid nickname");
    let params = SetupParams::new(nick, SilentSink::default()).cohost(cohost);
    let kind = SetupKind::Join {
        mesh: mesh.clone(),
        password: None,
    };
    let config = setup_mesh(kind, params).await.expect("a joined mesh");
    Node::spawn(config, Reader, None)
}

/// Checks one reading, and gives the number of its neighbors.
fn neighbors_with_a_path(name: &str, reading: &Reading) -> usize {
    let mut neighbors = 0;
    let rows = reading.snapshot.peers.iter().zip(&reading.paths);
    for (peer, said) in rows {
        if !peer.neighbor {
            continue;
        }
        neighbors += 1;
        let shown = serde_json::to_value(peer.path).expect("a path serializes");
        assert!(
            shown.is_string() && shown != "unknown",
            "{name} has the neighbor {} with no path: {shown}",
            peer.endpoint
        );
        assert_eq!(
            &shown, said,
            "{name}: the snapshot and peer_path differ for {}",
            peer.endpoint
        );
        assert_eq!(
            peer.place,
            Some(PathPlace::Local),
            "{name}: the neighbor {} is on this computer: {shown}",
            peer.endpoint
        );
        let open = serde_json::to_value(&peer.paths).expect("paths serialize");
        assert!(
            open.as_array().is_some_and(|open| open.contains(&shown)),
            "{name}: the path {shown} is not one of the open paths {open}"
        );
    }
    neighbors
}

#[test]
fn each_gossip_neighbor_has_a_path_as_soon_as_it_is_a_neighbor() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
        let name = MeshName::try_new("paths").expect("a name");
        let mesh = Mesh::try_new(fresh_seed(), name, config).expect("a mesh");
        let mut nodes = vec![spawn(&mesh, MEMBERS[0], CoHostPolicy::Eager).await];
        for member in &MEMBERS[1..] {
            nodes.push(spawn(&mesh, member, CoHostPolicy::Deferred).await);
        }

        let started = Instant::now();
        loop {
            let mut linked = true;
            let members = MEMBERS.iter().zip(&nodes);
            for (member, node) in members {
                let (reply, reading) = oneshot::channel();
                node.send(reply).await.expect("the loop takes a request");
                let reading: Reading = reading.await.expect("the loop answers");
                // The rendezvous is a neighbor too, so a member has the three others at least.
                linked &= neighbors_with_a_path(member, &reading) >= MEMBERS.len() - 1;
            }
            if linked {
                break;
            }
            assert!(started.elapsed() < DEADLINE, "the members never linked");
            time::sleep(Duration::from_millis(10)).await;
        }

        for node in nodes {
            let _ = node.leave().await;
        }
    });
}
