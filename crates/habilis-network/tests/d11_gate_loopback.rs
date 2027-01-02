//! End-to-end checks of decision D11 (the ceiling C of direct connections) on a local relay, with
//! real members. Each test is `#[ignore]`: it stands up several real members, so it runs alone, in
//! the host slot of the gate (`cargo test --test d11_gate_loopback -- --include-ignored
//! --test-threads=1`). `cargo task matrix` runs them too, each night, in the workflow `matrix.yml`.
//!
//! - `a_node_at_the_minimum_ceiling_delivers_every_frame_while_it_evicts`: alice holds at most
//!   8 direct connections and sends in rotation to nine peers. Every frame must arrive, and the
//!   ledger must never count more than 8 units. Eviction closes an idle connection, a send dials
//!   at once, and a busy connection is not a victim. A connection that finds no unit free and no
//!   peer to evict is an extra: it takes no unit, it counts toward twice the ceiling, and it closes
//!   after a minute with no use.
//! - `a_lane_pair_delivers_a_frame_sent_as_soon_as_the_roster_forms`: a mesh whose only transport
//!   is `webrtc` (the relay is lookup only), so every pair needs the lane. A frame in each direction,
//!   sent when the roster holds, must arrive: the node that holds the frame is the higher id in one of
//!   the two directions.
//! - `a_message_that_a_full_node_takes_is_never_lost`: more members than twice the ceiling of alice
//!   send to it at the same time, with no IP path. Alice can refuse a send. A send that ends well
//!   must arrive.
//!
//! Limit of the lane test: if the two members are already linked by other means when the frame goes,
//! the frame is plain delivery and says nothing about the held-frame path. The census line of the
//! run (`link_len`, `meshed`) and the log show which of the two ran; a passing run must show a
//! member link that came after the first frame.
//!
//! What these do not show: a slow reader. The acceptor of a real member reads at once, so the busy
//! mark with a slow reader is covered by the unit test in `transport/pool.rs`.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Inbound, Inspect, InspectTest, Membership, Messaging, Request, Routing,
};
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::util::js_number::JsUint;
use habilis_network::util::tuning::{MAX_CONNECTIONS, MIN_MAX_CONNECTIONS};
use tokio::sync::mpsc::UnboundedReceiver;

use habilis_network::net::{direct, test_relay};
use habilis_network::topology::TopologySnapshot;
use tokio::task::JoinSet;
use tokio::time;
/// The ceiling of alice in the rotation test: the minimum, so nine peers are more than it holds.
const CEILING: usize = MIN_MAX_CONNECTIONS;
/// The peers of alice in the rotation test.
const PEERS: [&str; 9] = [
    "bob", "carol", "dave", "erin", "frank", "grace", "heidi", "ivan", "judy",
];
const ROSTER_DEADLINE: Duration = Duration::from_mins(2);
const FRAME_DEADLINE: Duration = Duration::from_mins(2);
/// How long the extras of alice may last after the final send: a minute of idle, and the sweep.
const EXTRA_DEADLINE: Duration = Duration::from_secs(90);
/// How long a lane pair may take from the roster to a frame in both directions. The session is
/// offered when the frame is held, not at the next tick of the retry pass (30 s), so the wait is an
/// ICE round, a few seconds.
const LANE_DEADLINE: Duration = Duration::from_secs(15);
/// How many messages each member of the crowd sends to the full node, one each second.
const CROWD_ROUNDS: usize = 20;

struct Member {
    membership: Membership,
    _events: UnboundedReceiver<String>,
    seen: Vec<Inbound>,
}

impl Member {
    async fn open(options: &membership::JoinOptions) -> Self {
        let (sink, events) = membership::json_sink();
        let membership = membership::join(options, sink)
            .await
            .expect("open a member");
        Self {
            membership,
            _events: events,
            seen: Vec::new(),
        }
    }

    async fn create(
        nick: &str,
        relay: &RelayUrl,
        transport: Vec<Transport>,
        max_connections: usize,
    ) -> Self {
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let options = options
            .transport(transport)
            .relay_urls(vec![relay.to_string()]);
        let options = options.max_connections(max_connections);
        Self::open(&options).await
    }

    async fn join(nick: &str, creator: &Self) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .mesh(Some(mesh));
        Self::open(&options).await
    }

    async fn roster_len(&self) -> usize {
        let json = self
            .membership
            .request(|reply| Request::Inspect(Inspect::Peers { reply }))
            .await
            .unwrap_or_default();
        let roster: Option<serde_json::Value> = serde_json::from_str(&json).ok();
        roster
            .and_then(|roster| roster["peers"].as_array().map(Vec::len))
            .unwrap_or(0)
    }

    /// The rung of the selected path on this member's pooled connection to `peer`.
    async fn rung_to(&self, peer: &str) -> Option<&'static str> {
        self.membership
            .request(|reply| {
                Request::InspectTest(InspectTest::SelectedRung {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .ok()
            .flatten()
    }

    async fn direct_units(&self) -> (usize, usize) {
        self.membership
            .request(|reply| Request::Routing(Routing::DirectUnits { reply }))
            .await
            .expect("the loop answers")
    }

    async fn snapshot(&self) -> TopologySnapshot {
        self.membership
            .request(|reply| Request::Inspect(Inspect::Topology { reply }))
            .await
            .expect("the loop answers")
    }

    async fn send(&self, to: &str, text: &str) -> Result<(), String> {
        let to = membership::parse_to(Some(to)).expect("a nickname");
        let body = membership::msg_body(text).expect("fits one frame");
        self.membership
            .request(|reply| Request::Messaging(Messaging::Send { to, body, reply }))
            .await
            .expect("the loop answers")
    }

    /// The inbox keeps `INBOUND_CAP` messages and drops each later one until someone reads it.
    fn read_inbox(&mut self) {
        while let Ok(message) = self.membership.inbound.try_recv() {
            self.seen.push(message);
        }
    }

    fn saw(&mut self, text: &str) -> bool {
        self.read_inbox();
        self.seen
            .iter()
            .any(|message| message.directed && message.text == text)
    }

    async fn leave(self) {
        let _ = self.membership.node.leave().await;
    }
}

async fn rosters_hold(members: &[&Member], peers: usize, deadline: Duration) -> bool {
    let started = Instant::now();
    loop {
        let mut all = true;
        for member in members {
            all &= member.roster_len().await == peers;
        }
        if all {
            return true;
        }
        if started.elapsed() >= deadline {
            return false;
        }
        time::sleep(Duration::from_millis(500)).await;
    }
}

/// Send `text` from `from` to `to` until it is read at `to`, or the deadline ends. A refusal while
/// no path may carry the frame is an answer, so the send goes again.
async fn delivered(from: &Member, to: &mut Member, to_nick: &str, text: &str) -> bool {
    let started = Instant::now();
    loop {
        let _ = from.send(to_nick, text).await;
        if to.saw(text) {
            return true;
        }
        if started.elapsed() >= FRAME_DEADLINE {
            return false;
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

#[test]
#[ignore = "runs real members; run alone in the host slot"]
fn a_node_at_the_minimum_ceiling_delivers_every_frame_while_it_evicts() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay, vec![Transport::Udp], CEILING).await;
        let mut peers: Vec<(&str, Member)> = Vec::new();
        for nick in PEERS {
            peers.push((nick, Member::join(nick, &alice).await));
        }
        let mut everyone: Vec<&Member> = vec![&alice];
        everyone.extend(peers.iter().map(|(_, member)| member));
        assert!(
            rosters_hold(&everyone, PEERS.len(), ROSTER_DEADLINE).await,
            "the ten members never formed a mesh"
        );

        for round in 0..3 {
            for (nick, member) in &mut peers {
                let text = format!("rotation {round} to {nick}");
                assert!(
                    delivered(&alice, member, nick, &text).await,
                    "{text:?} never arrived"
                );
                let (units, over) = alice.direct_units().await;
                assert!(
                    units <= CEILING && over == 0,
                    "after {text:?}: alice counts {units} units ({over} over) at a ceiling of {CEILING}: {:?}",
                    alice.snapshot().await
                );
            }
        }

        // A connection that no unit could take is an extra, and it closes a minute after its last
        // use: alice ends with no more connections than units.
        let started = Instant::now();
        loop {
            let snapshot = alice.snapshot().await;
            let ceiling = JsUint::saturating_usize(CEILING);
            if snapshot.connected_peers <= ceiling && snapshot.direct_units <= ceiling {
                break;
            }
            assert!(
                started.elapsed() < EXTRA_DEADLINE,
                "alice still holds {} connections and {} units {EXTRA_DEADLINE:?} after the last send",
                snapshot.connected_peers,
                snapshot.direct_units
            );
            time::sleep(Duration::from_millis(500)).await;
        }

        alice.leave().await;
        for (_, member) in peers {
            member.leave().await;
        }
    });
}

#[test]
#[ignore = "runs real members; run alone in the host slot"]
fn a_lane_pair_delivers_a_frame_sent_as_soon_as_the_roster_forms() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let mut alice =
            Member::create("alice", &relay, vec![Transport::WebRtc], MAX_CONNECTIONS).await;
        let mut bob = Member::join("bob", &alice).await;
        assert!(
            rosters_hold(&[&alice, &bob], 1, ROSTER_DEADLINE).await,
            "the two members never formed a mesh"
        );

        // How long a lane pair waits for its first session after the roster formed. About the probe
        // deadline (15 s) would be a gap: a pair with no path but a session must not wait for a probe.
        let formed = Instant::now();
        let mut first_arrival = None;
        let mut first_session = None;
        // One of the two ids is the higher: the frame is held on it in one direction, and on the lower
        // id in the other.
        assert!(
            delivered(&alice, &mut bob, "bob", "lane frame alice to bob").await,
            "alice to bob never arrived"
        );
        assert!(
            delivered(&bob, &mut alice, "alice", "lane frame bob to alice").await,
            "bob to alice never arrived"
        );

        first_arrival.get_or_insert(formed.elapsed());
        assert!(
            formed.elapsed() < LANE_DEADLINE,
            "the frames of both directions took {:?} after the roster, more than {LANE_DEADLINE:?}",
            formed.elapsed()
        );
        while first_session.is_none() && formed.elapsed() < Duration::from_mins(1) {
            if alice.rung_to("bob").await == Some("webrtc") {
                first_session = Some(formed.elapsed());
            } else {
                time::sleep(Duration::from_millis(250)).await;
            }
        }
        eprintln!(
            "LANE TIMING: roster formed to the frames of both directions: {first_arrival:?}; \
         to the first webrtc rung of alice to bob: {first_session:?}"
        );

        alice.leave().await;
        bob.leave().await;
    });
}

#[test]
#[ignore = "run by cargo task matrix, each night"]
fn a_message_that_a_full_node_takes_is_never_lost() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        direct::block_udp_paths(true);
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let transports = vec![Transport::Udp, Transport::WebRtc];
        let mut alice = Member::create("alice", &relay, transports, CEILING).await;
        let crowd = 2 * CEILING + 4;
        let mut members = Vec::new();
        for number in 0..crowd {
            members.push(Member::join(&format!("m{number}"), &alice).await);
        }
        let mut everyone: Vec<&Member> = vec![&alice];
        everyone.extend(&members);
        assert!(
            rosters_hold(&everyone, crowd, ROSTER_DEADLINE).await,
            "the members never formed a mesh"
        );

        let mut senders = JoinSet::new();
        let numbered = members.into_iter().enumerate();
        for (number, member) in numbered {
            senders.spawn(async move {
                let mut taken: Vec<String> = Vec::new();
                for round in 0..CROWD_ROUNDS {
                    let text = format!("crowd {number} {round}");
                    if member.send("alice", &text).await.is_ok() {
                        taken.push(text);
                    }
                    time::sleep(Duration::from_secs(1)).await;
                }
                (member, taken)
            });
        }
        let mut senders_done = Vec::new();
        let mut taken: Vec<String> = Vec::new();
        let total_limit = JsUint::saturating_usize(2 * CEILING);
        let mut most_connected = JsUint::saturating_usize(0);
        while !senders.is_empty() {
            most_connected = most_connected.max(alice.snapshot().await.connected_peers);
            alice.read_inbox();
            let ended = time::timeout(Duration::from_millis(250), senders.join_next()).await;
            if let Ok(Some(ended)) = ended {
                let (member, texts) = ended.expect("a sender");
                senders_done.push(member);
                taken.extend(texts);
            }
        }
        assert!(
            most_connected >= total_limit,
            "alice held {most_connected} connections at most, below its total limit of {total_limit}"
        );
        assert!(!taken.is_empty(), "alice took none of the messages");

        let started = Instant::now();
        loop {
            taken.retain(|text| !alice.saw(text));
            if taken.is_empty() {
                break;
            }
            assert!(
                started.elapsed() < LANE_DEADLINE,
                "alice took these messages and never showed them: {taken:?}"
            );
            time::sleep(Duration::from_millis(250)).await;
        }

        alice.leave().await;
        for member in senders_done {
            member.leave().await;
        }
    });
}
