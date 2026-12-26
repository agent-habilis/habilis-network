//! A member that only sends directed messages to one neighbor still broadcasts `Alive` frames
//! so non-neighbor members keep it on the live roster.
//!
//! Three native members (`alice`, `bob`, `carol`) on a local relay with `udp,webrtc` (no
//! `multihop`, no `relay` payload). `alice` and `carol` deny each other and cut IP and their
//! gossip link, leaving the chain `alice -- bob -- carol` where `carol` is not a direct gossip
//! neighbor of `alice` and therefore receives no `SliceRoot` from her. With `alive_timeout = 45 s`
//! and `sweep_interval = 1 s`, `alice` sends directed messages to `bob` every 10 s for 90 s.
//! Only own undirected live broadcasts quiet `alice`'s alive timer, so `carol` keeps `alice` live
//! and never emits `quiet` for her.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod until_known;

use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Blocking, Inbound, Inspect, Linking, Membership, Messaging, Request,
};
use habilis_network::net::{self, Bind};
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::topology::TopologySnapshot;
use habilis_network::util::tuning::{self, Tuning};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// How long mesh formation and link severance may take.
const STEP_DEADLINE: Duration = Duration::from_mins(1);
/// Longer than `ALIVE_INTERVAL + alive_timeout` (30 s + 45 s = 75 s) so `carol` relies on
/// `alice`'s `Alive` cadence across the full window.
const SEND_WINDOW: Duration = Duration::from_secs(90);
/// Shorter than `ALIVE_INTERVAL` (30 s) so directed sends flow throughout the window.
const SEND_CADENCE: Duration = Duration::from_secs(10);
/// Short enough for a fast test while leaving margin above `ALIVE_INTERVAL` (30 s).
const TEST_ALIVE_TIMEOUT: Duration = Duration::from_secs(45);

struct Member {
    membership: Membership,
    events: UnboundedReceiver<String>,
    seen_inbound: Vec<Inbound>,
    quiet_nicks: Vec<String>,
}

impl Member {
    async fn open(options: &membership::JoinOptions) -> Self {
        let (sink, events) = membership::json_sink();
        let membership = membership::join(options, sink)
            .await
            .expect("open a member");
        Self {
            membership,
            events,
            seen_inbound: Vec::new(),
            quiet_nicks: Vec::new(),
        }
    }

    async fn create(nickname: &str, relay: &RelayUrl, transports: Vec<Transport>) -> Self {
        let base: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nickname.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let options: membership::JoinOptions = base
            .transport(transports)
            .relay_urls(vec![relay.to_string()]);
        Self::open(&options).await
    }

    async fn join(nickname: &str, creator: &Self) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nickname.to_owned()))
            .mesh(Some(mesh));
        Self::open(&options).await
    }

    fn ports(&self) -> Vec<u16> {
        self.membership.node.bound_ports().to_vec()
    }

    async fn live_roster_nicks(&self) -> Vec<String> {
        let json = self
            .membership
            .request(|reply| Request::Inspect(Inspect::Peers { reply }))
            .await
            .unwrap_or_default();
        let roster: Option<serde_json::Value> = serde_json::from_str(&json).ok();
        let entries: Vec<serde_json::Value> = roster
            .and_then(|value| value["peers"].as_array().cloned())
            .unwrap_or_default();
        let live = entries
            .into_iter()
            .filter(|entry| entry["quiet"].as_bool() != Some(true));
        let mut nicks: Vec<String> = live
            .filter_map(|entry| entry["nickname"].as_str().map(str::to_owned))
            .collect();
        nicks.sort_unstable();
        nicks
    }

    async fn snapshot(&self) -> TopologySnapshot {
        self.membership
            .request(|reply| Request::Inspect(Inspect::Topology { reply }))
            .await
            .expect("the loop answers")
    }

    async fn deny_peer(&self, peer: &str) {
        until_known::until_peer_known(&self.membership, peer, |reply| {
            Request::Blocking(Blocking::DenyPeer {
                peer: peer.to_owned(),
                denied: true,
                reply,
            })
        })
        .await;
    }

    async fn block_ip_to(&self, remote_ports: Vec<u16>) {
        self.membership
            .request(|reply| {
                Request::Blocking(Blocking::BlockIpTo {
                    remote_ports,
                    reply,
                })
            })
            .await
            .expect("the loop answers");
    }

    async fn close_link(&self, peer: &str) {
        until_known::until_peer_known(&self.membership, peer, |reply| {
            Request::Linking(Linking::CloseLink {
                peer: peer.to_owned(),
                reply,
            })
        })
        .await;
    }

    async fn send_directed(&self, to: &str, text: &str) -> Result<(), String> {
        let addressee = membership::parse_to(Some(to)).expect("a valid nickname");
        let body = membership::msg_body(text).expect("fits one frame");
        self.membership
            .request(|reply| {
                Request::Messaging(Messaging::Send {
                    to: addressee,
                    body,
                    reply,
                })
            })
            .await
            .expect("the loop answers")
    }

    fn drain_inbound(&mut self) {
        while let Ok(inbound) = self.membership.inbound.try_recv() {
            self.seen_inbound.push(inbound);
        }
    }

    fn drain_events(&mut self) {
        while let Ok(line) = self.events.try_recv() {
            let parsed: Option<serde_json::Value> = serde_json::from_str(&line).ok();
            if let Some(event) = parsed
                && event["kind"].as_str() == Some("quiet")
                && let Some(nickname) = event["nick"].as_str()
            {
                self.quiet_nicks.push(nickname.to_owned());
            }
        }
    }
}

fn neighbor_nicks(snapshot: &TopologySnapshot) -> Vec<String> {
    let neighbors = snapshot.peers.iter().filter(|link| link.neighbor);
    let mut nicks: Vec<String> = neighbors.filter_map(|link| link.nickname.clone()).collect();
    nicks.sort_unstable();
    nicks
}

#[test]
fn directed_sends_to_one_neighbor_keep_sender_alive_on_a_non_neighbor() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let mut custom = Tuning::default().sweep_interval(Duration::from_secs(1));
        custom.alive_timeout = TEST_ALIVE_TIMEOUT;
        tuning::init(custom);
        let (relay, _server) = net::test_relay::spawn_plain().await.expect("local relay");
        let transports = vec![Transport::Udp, Transport::WebRtc];
        let mut bob = Member::create("bob", &relay, transports).await;
        let alice = Member::join("alice", &bob).await;
        let mut carol = Member::join("carol", &bob).await;

        let formed = Instant::now();
        loop {
            let alice_count = alice.live_roster_nicks().await.len();
            let bob_count = bob.live_roster_nicks().await.len();
            let carol_count = carol.live_roster_nicks().await.len();
            if alice_count == 2 && bob_count == 2 && carol_count == 2 {
                break;
            }
            assert!(
                formed.elapsed() < STEP_DEADLINE,
                "the three members never formed a full roster"
            );
            time::sleep(Duration::from_millis(250)).await;
        }

        // Sever the direct link between alice and carol so the gossip topology is alice -- bob -- carol.
        alice.deny_peer("carol").await;
        carol.deny_peer("alice").await;
        alice.block_ip_to(carol.ports()).await;
        carol.block_ip_to(alice.ports()).await;
        alice.close_link("carol").await;
        carol.close_link("alice").await;

        let severed = Instant::now();
        loop {
            let alice_neighbors = neighbor_nicks(&alice.snapshot().await);
            let bob_neighbors = neighbor_nicks(&bob.snapshot().await);
            let carol_neighbors = neighbor_nicks(&carol.snapshot().await);
            let alice_has_carol = alice_neighbors.iter().any(|name| name == "carol");
            let carol_has_alice = carol_neighbors.iter().any(|name| name == "alice");
            let bob_has_alice = bob_neighbors.iter().any(|name| name == "alice");
            let bob_has_carol = bob_neighbors.iter().any(|name| name == "carol");
            let chain_ready =
                !alice_has_carol && !carol_has_alice && bob_has_alice && bob_has_carol;
            if chain_ready {
                break;
            }
            assert!(
                severed.elapsed() < STEP_DEADLINE,
                "alice and carol never settled as non-neighbors through bob: alice={alice_neighbors:?} bob={bob_neighbors:?} carol={carol_neighbors:?}"
            );
            time::sleep(Duration::from_millis(250)).await;
        }

        carol.drain_events();
        carol.quiet_nicks.clear();

        let started = Instant::now();
        let mut round = 0_u32;
        let mut delivered = 0_u32;
        let mut next_send = Instant::now();
        while started.elapsed() < SEND_WINDOW {
            if Instant::now() >= next_send {
                round += 1;
                let text = format!("directed-{round}");
                let result = alice.send_directed("bob", &text).await;
                if result.is_ok() {
                    delivered += 1;
                }
                next_send = Instant::now() + SEND_CADENCE;
            }
            bob.drain_inbound();
            carol.drain_events();
            if carol.quiet_nicks.iter().any(|name| name == "alice") {
                break;
            }
            time::sleep(Duration::from_millis(250)).await;
        }
        bob.drain_inbound();
        carol.drain_events();

        let carol_neighbors = neighbor_nicks(&carol.snapshot().await);
        let carol_live = carol.live_roster_nicks().await;
        let carol_quiet = carol.quiet_nicks.clone();
        let from_alice = bob
            .seen_inbound
            .iter()
            .filter(|inbound| inbound.directed && inbound.nick == "alice");
        let bob_directed: usize = from_alice.count();

        for member in [alice, bob, carol] {
            let _ = member.membership.node.leave().await;
        }

        assert!(
            delivered >= 5 && bob_directed >= 5,
            "alice's directed sends to bob did not land: delivered={delivered} bob_directed={bob_directed}"
        );
        assert!(
            !carol_neighbors.iter().any(|name| name == "alice"),
            "carol became a direct gossip neighbor of alice during the window: {carol_neighbors:?}"
        );
        assert!(
            !carol_quiet.iter().any(|name| name == "alice"),
            "a member with no undirected broadcast of its own stays live on a non-neighbor: quiet={carol_quiet:?} live={carol_live:?}"
        );
        assert!(
            carol_live.iter().any(|name| name == "alice"),
            "carol dropped alice from her live roster: live={carol_live:?}"
        );
    });
}
