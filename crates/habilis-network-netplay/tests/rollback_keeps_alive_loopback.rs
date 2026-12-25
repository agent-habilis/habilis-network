//! A rollback node sends its `Alive` keepalive broadcasts each 30 s while exchanging unicast
//! rollback packets.
//!
//! Two real `RollbackDriver` nodes join one loopback topic and exchange `Outbound::Rollback`
//! packets every 5 s. Because rollback packets are unicast and not undirected mesh broadcasts,
//! both nodes emit `Alive` keepalive broadcasts on their 30 s cadence.

#![cfg(feature = "host")]

use std::time::{Duration, Instant};
use std::{process, thread};

use habilis_network::embed::SilentSink;
use habilis_network::protocol::{AuthorKey, LookupOpts, Nickname};
use habilis_network::runtime::{
    EventLoopConfig, Node, SetupKind, SetupParams, SignalHandling, derive_topic_mesh_with,
    setup_mesh,
};
use habilis_network_netplay::{Config, Lobby, MeshTransport, Outbound, RollbackDriver, Tick};
use serde::{Deserialize, Serialize};
use tokio::time;

/// How long two loopback players may take to discover each other.
const MEETING_DEADLINE: Duration = Duration::from_secs(30);
/// Past one `ALIVE_INTERVAL` (30 s) so both nodes emit an `Alive` keepalive.
const OBSERVE_WINDOW: Duration = Duration::from_secs(45);
/// Shorter than `ALIVE_INTERVAL` (30 s) so rollback unicasts flow throughout the window.
const ROLLBACK_CADENCE: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
struct Input(i32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct State(i32);

#[derive(Debug)]
struct Game;

impl Config for Game {
    type Input = Input;
    type State = State;
    type Address = AuthorKey;
}

struct Player {
    node: Node<RollbackDriver<Game>>,
    transport: MeshTransport<Game>,
    lobby: Option<Lobby>,
    nickname: Nickname,
}

async fn node_config(topic: &str, name: &str) -> EventLoopConfig {
    let mesh =
        derive_topic_mesh_with(topic, LookupOpts::loopback()).expect("derive a loopback mesh");
    let author = Nickname::try_new(name).expect("valid nickname");
    setup_mesh(
        SetupKind::Topic {
            mesh,
            topic_string: topic.to_owned(),
        },
        SetupParams::new(author, SilentSink::default()).max_connections(16),
    )
    .await
    .expect("setup_mesh on a loopback mesh must not touch the network")
}

async fn spawn_player(topic: &str, name: &str) -> Player {
    let nickname = Nickname::try_new(name).expect("valid nickname");
    let config = node_config(topic, name).await;
    let (driver, pending): (RollbackDriver<Game>, _) = RollbackDriver::new();
    let node: Node<RollbackDriver<Game>> = Node::spawn(config, driver, None, SignalHandling::Leave);
    let transport = pending.connect(node.sender());
    Player {
        node,
        transport,
        lobby: None,
        nickname,
    }
}

impl Player {
    fn pump_lobby(&mut self, tick: usize) {
        if self.lobby.is_none() {
            let Some(pubkey) = self.transport.local_pubkey() else {
                return;
            };
            self.lobby = Some(Lobby::new(pubkey, self.nickname.clone()));
        }
        let lobby = self.lobby.as_mut().expect("lobby initialized above");
        for (pubkey, raw) in self.transport.drain_lobby() {
            lobby.on_message(&pubkey, &raw, Tick::new(tick as u64));
        }
        if tick.is_multiple_of(10) {
            self.transport.broadcast_lobby(&lobby.presence());
        }
    }

    fn peer_key(&self, target_name: &str) -> Option<AuthorKey> {
        self.transport
            .known_peers()
            .find(|(_, nickname)| nickname.as_str() == target_name)
            .map(|(pubkey, _)| pubkey)
    }

    fn send_rollback(&self, to: AuthorKey, token: u32) {
        let payload = format!(r#"{{"magic":7,"body":{{"SyncRequest":{{"token":{token}}}}}}}"#);
        self.node
            .sender()
            .try_send(Outbound::Rollback { to, payload })
            .expect("the outbound queue has room");
    }

    fn drain_rollback_count(&mut self) -> usize {
        use habilis_network_netplay::Transport as _;
        self.transport.receive_all().len()
    }
}

fn alive_broadcast_lines() -> usize {
    habilis_network_test_tracing::captured_logs()
        .lines()
        .filter(|line| line.contains("alive keepalive broadcast"))
        .count()
}

#[test]
fn rollback_unicasts_keep_alive_cadence() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::lifecycle=trace",
    );
    habilis_network_test_tracing::run_multi_thread(
        guard,
        thread::available_parallelism().map_or(1, usize::from),
        async {
            let topic = format!("habilis-network-netplay-alive-{}", process::id());
            let mut alice = spawn_player(&topic, "alice").await;
            let mut bob = spawn_player(&topic, "bob").await;

            let meeting = Instant::now();
            let mut tick = 0_usize;
            let (alice_key, bob_key) = loop {
                alice.pump_lobby(tick);
                bob.pump_lobby(tick);
                tick += 1;
                if let (Some(bob_key), Some(alice_key)) =
                    (alice.peer_key("bob"), bob.peer_key("alice"))
                {
                    break (alice_key, bob_key);
                }
                assert!(
                    meeting.elapsed() < MEETING_DEADLINE,
                    "alice and bob never discovered each other"
                );
                time::sleep(Duration::from_millis(20)).await;
            };

            habilis_network_test_tracing::clear_captured_logs();

            let started = Instant::now();
            let mut next_send = Instant::now();
            let mut token = 0_u32;
            let mut alice_received = 0_usize;
            let mut bob_received = 0_usize;
            while started.elapsed() < OBSERVE_WINDOW {
                if Instant::now() >= next_send {
                    token += 1;
                    alice.send_rollback(bob_key, token);
                    bob.send_rollback(alice_key, token);
                    next_send = Instant::now() + ROLLBACK_CADENCE;
                }
                alice_received += alice.drain_rollback_count();
                bob_received += bob.drain_rollback_count();
                if alive_broadcast_lines() >= 2 && alice_received > 0 && bob_received > 0 {
                    break;
                }
                time::sleep(Duration::from_millis(250)).await;
            }
            alice_received += alice.drain_rollback_count();
            bob_received += bob.drain_rollback_count();
            let alive_count = alive_broadcast_lines();

            alice.node.leave().await.expect("alice leaves cleanly");
            bob.node.leave().await.expect("bob leaves cleanly");

            assert!(
                alice_received > 0 && bob_received > 0,
                "rollback unicasts did not flow between alice and bob: alice={alice_received} bob={bob_received}"
            );
            assert!(
                alive_count >= 2,
                "a node with no undirected broadcast of its own sends its alive frames: expected >= 2 in {OBSERVE_WINDOW:?}, got {alive_count}"
            );
        },
    );
}
