//! The multihop underlay gets a `WebRTC` session to a gossip neighbor that has no
//! UDP path to it, and to no other neighbor.
//!
//! Two real members on a local relay, with the transport list
//! `udp,webrtc,multihop,relay`. While UDP works between them the underlay needs no
//! session of its own: it reaches the neighbor over UDP. When both lose UDP to each
//! other, their application pair rides `WebRTC`, and the underlay opens a session
//! to the same neighbor, so that a cell can be forwarded over it.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod until_known;

use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Blocking, Inbound, Inspect, InspectHost, InspectTest, Membership, Messaging, Request,
    Routing, Rung,
};
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use tokio::sync::mpsc::UnboundedReceiver;

use habilis_network::net;
use tokio::time;
/// Long enough for an ICE round on the application pair, then for the alive tick
/// that offers the underlay session, then for a second ICE round.
const STEP_DEADLINE: Duration = Duration::from_mins(3);

/// How long a message may take over a route that is already up.
const PAYLOAD_DEADLINE: Duration = Duration::from_secs(30);

struct Member {
    membership: Membership,
    _events: UnboundedReceiver<String>,
    seen_msgs: Vec<Inbound>,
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
            seen_msgs: Vec::new(),
        }
    }

    async fn create(nick: &str, relay: &RelayUrl) -> Self {
        Self::create_with(
            nick,
            relay,
            vec![
                Transport::Udp,
                Transport::WebRtc,
                Transport::Multihop,
                Transport::Relay,
            ],
        )
        .await
    }

    async fn create_with(nick: &str, relay: &RelayUrl, transport: Vec<Transport>) -> Self {
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let options = options
            .transport(transport)
            .relay_urls(vec![relay.to_string()]);
        Self::open(&options).await
    }

    async fn join(nick: &str, creator: &Self) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
        Self::open(
            &membership::JoinOptions::default()
                .bind(Bind::Loopback)
                .nick(Some(nick.to_owned()))
                .mesh(Some(mesh)),
        )
        .await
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

    fn ports(&self) -> Vec<u16> {
        self.membership.node.bound_ports().to_vec()
    }

    /// Make iroh select again on the underlay, after a block that the test wrote for it.
    async fn reselect_underlay(&self) {
        self.membership
            .request(|reply| Request::Blocking(Blocking::ReselectUnderlay { reply }))
            .await
            .expect("the loop answers");
    }

    async fn block_udp_to(&self, ports: Vec<u16>) {
        self.membership
            .request(|reply| {
                Request::Blocking(Blocking::BlockUdpTo {
                    remote_ports: ports,
                    reply,
                })
            })
            .await
            .expect("the loop answers");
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

    async fn block_rung_to(&self, rung: Rung, peer: &str, blocked: bool) {
        until_known::until_peer_known(&self.membership, peer, |reply| {
            Request::Blocking(Blocking::BlockRungTo {
                rung,
                peer: peer.to_owned(),
                blocked,
                reply,
            })
        })
        .await;
    }

    async fn forwarded_cells(&self) -> u64 {
        self.membership
            .request(|reply| Request::Routing(Routing::ForwardedCells { reply }))
            .await
            .expect("the loop answers")
    }

    fn underlay_id(&self) -> iroh::EndpointId {
        self.membership.node.underlay_id().expect("multihop is on")
    }

    fn underlay_ports(&self) -> Vec<u16> {
        self.membership.node.underlay_ports().to_vec()
    }

    /// Whether this member's multihop topology has a route to `peer` now.
    async fn has_route(&self, peer: &str) -> bool {
        self.membership
            .request(|reply| {
                Request::InspectHost(InspectHost::HasRoute {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
    }

    /// How many `WebRTC` sessions the underlay of this member holds.
    async fn underlay_sessions(&self) -> usize {
        self.membership
            .request(|reply| Request::Routing(Routing::UnderlaySessions { reply }))
            .await
            .expect("the loop answers")
    }

    /// Send a directed message. A refusal is an answer, not a failure.
    async fn send(&self, to: &str, text: &str) -> Result<(), String> {
        let to = membership::parse_to(Some(to)).expect("a nickname");
        let body = membership::msg_body(text).expect("fits one frame");
        self.membership
            .request(|reply| Request::Messaging(Messaging::Send { to, body, reply }))
            .await
            .expect("the loop answers")
    }

    /// Whether a directed message with this text has arrived at this member.
    fn saw_msg(&mut self, text: &str) -> bool {
        while let Ok(message) = self.membership.inbound.try_recv() {
            self.seen_msgs.push(message);
        }
        self.seen_msgs
            .iter()
            .any(|message| message.directed && message.text == text)
    }

    /// Wait until the selected rung to `peer` is `expected`. A probe goes out each
    /// second, because since sessions open on demand a pair that sends nothing
    /// stays on the relay: it is traffic that makes the engine try a better path.
    async fn wait_for_rung(&self, peer: &str, expected: &str, step: &str) {
        let started = Instant::now();
        let mut seen = None;
        let mut probes = 0_u32;
        // When the topology first held a route to `peer`: a rung that stays on the
        // relay with no route is a chain that did not close (the underlay session,
        // the link-state), and one that stays on it with a route is the climb.
        let mut route_since: Option<Duration> = None;
        while started.elapsed() < STEP_DEADLINE {
            probes += 1;
            let _ = self.send(peer, &format!("probe {step} {probes}")).await;
            seen = self.rung_to(peer).await;
            if route_since.is_none() && self.has_route(peer).await {
                route_since = Some(started.elapsed());
                eprintln!(
                    "TIMING {step}: a route to {peer} after {:?}",
                    started.elapsed()
                );
            }
            if seen == Some(expected) {
                return;
            }
            time::sleep(Duration::from_secs(1)).await;
        }
        panic!(
            "{step}: expected the rung {expected}, the last rung read was {seen:?} \
             after {probes} probes; a route to {peer} first held after {route_since:?}"
        );
    }

    async fn wait_for_underlay_session(&self, peer: &str, step: &str) {
        let started = Instant::now();
        let mut probes = 0_u32;
        while started.elapsed() < STEP_DEADLINE {
            probes += 1;
            let _ = self.send(peer, &format!("probe {step} {probes}")).await;
            if self.underlay_sessions().await >= 1 {
                return;
            }
            time::sleep(Duration::from_secs(1)).await;
        }
        panic!("{step}: the underlay never opened a WebRTC session");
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

#[test]
fn the_underlay_opens_a_webrtc_session_to_a_neighbor_that_has_no_udp_path() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = net::test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
        let bob = Member::join("bob", &alice).await;
        assert!(
            rosters_hold(&[&alice, &bob], 1, Duration::from_mins(1)).await,
            "the two members never formed a mesh"
        );

        // UDP works: the underlay reaches the neighbor over UDP, so it holds no session.
        alice.wait_for_rung("bob", "udp", "nothing blocked").await;
        assert_eq!(alice.underlay_sessions().await, 0, "UDP works, no session");
        assert_eq!(bob.underlay_sessions().await, 0, "UDP works, no session");

        // Both ends lose UDP to each other: the application pair rides WebRTC, and the
        // underlay opens a session to the same neighbor.
        alice.block_udp_to(bob.ports()).await;
        bob.block_udp_to(alice.ports()).await;
        alice.wait_for_rung("bob", "webrtc", "UDP blocked").await;
        alice
            .wait_for_underlay_session("bob", "alice, UDP blocked")
            .await;
        bob.wait_for_underlay_session("alice", "bob, UDP blocked")
            .await;

        for member in [alice, bob] {
            let _ = member.membership.node.leave().await;
        }
    });
}

/// The proof of the leg of the underlay: a cell is forwarded over a `WebRTC` edge
/// of the underlay, through a third member.
///
/// Alice has `WebRTC` and no UDP to carol, on the application endpoint and on the
/// underlay. Carol and bob keep UDP. Alice and bob are cut entirely: no UDP, and no
/// `WebRTC` to each other (one remote of each, so that the other pair keeps it).
/// The list is `udp,webrtc,multihop`, with no relay for payload, so the relay
/// gate keeps cells off the relay and the only way from alice to bob is carol. The
/// edge from alice to carol is a `WebRTC` session of the underlays, which exists
/// only since the underlay has a leg of its own. Carol's count of forwarded cells
/// shows that she was a hop, and not that the pair used a direct link.
/// Three members on a local relay, with the list `udp,webrtc,multihop`: no relay
/// carries payload.
async fn three_members(relay: &RelayUrl) -> (Member, Member, Member) {
    let list = vec![Transport::Udp, Transport::WebRtc, Transport::Multihop];
    let alice = Member::create_with("alice", relay, list).await;
    let bob = Member::join("bob", &alice).await;
    let carol = Member::join("carol", &alice).await;
    assert!(
        rosters_hold(&[&alice, &bob, &carol], 2, Duration::from_mins(1)).await,
        "the three members never formed a mesh"
    );
    alice.wait_for_rung("bob", "udp", "nothing blocked").await;
    (alice, bob, carol)
}

/// UDP: alice to carol and alice to bob, on the application endpoint of each
/// member. Carol and bob keep it.
async fn cut_application_udp_from_alice(alice: &Member, bob: &Member, carol: &Member) {
    let mut blocked = bob.ports();
    blocked.extend(carol.ports());
    alice.block_udp_to(blocked).await;
    bob.block_udp_to(alice.ports()).await;
    carol.block_udp_to(alice.ports()).await;
}

/// UDP: alice to bob, and with `with_carol` alice to carol too, on the underlay of
/// each member. Carol and bob keep it to each other.
async fn cut_underlay_udp_from_alice(
    alice: &Member,
    bob: &Member,
    carol: &Member,
    with_carol: bool,
) {
    let mut from_alice = bob.underlay_ports();
    if with_carol {
        from_alice.extend(carol.underlay_ports());
        habilis_network_iroh_webrtc_transport::block_udp_to(
            carol.underlay_id(),
            alice.underlay_ports(),
        );
    }
    habilis_network_iroh_webrtc_transport::block_udp_to(alice.underlay_id(), from_alice);
    habilis_network_iroh_webrtc_transport::block_udp_to(bob.underlay_id(), alice.underlay_ports());
    for member in [alice, bob, carol] {
        member.reselect_underlay().await;
    }
}

/// `WebRTC` between alice and bob, both ways, on the application endpoints and on
/// the underlays, from the shared tables: the direct link between the two is
/// impossible, whatever the topology still holds. A session of the underlays
/// between them would be a one-hop route, correct on its own, so the test forbids it.
async fn cut_webrtc_between_alice_and_bob(alice: &Member, bob: &Member) {
    alice.block_rung_to(Rung::WebRtc, "bob", true).await;
    bob.block_rung_to(Rung::WebRtc, "alice", true).await;
    habilis_network_iroh_webrtc_transport::block_rung_to(
        alice.underlay_id(),
        Rung::WebRtc,
        bob.underlay_id(),
        true,
    );
    habilis_network_iroh_webrtc_transport::block_rung_to(
        bob.underlay_id(),
        Rung::WebRtc,
        alice.underlay_id(),
        true,
    );
    alice.reselect_underlay().await;
    bob.reselect_underlay().await;
}

/// The same mesh of three, with UDP cut on the application endpoints only: the
/// underlays keep UDP to each other. It tells a session that the cut of the
/// underlay stops from a session that three members stop.
#[test]
fn the_underlay_opens_a_session_to_carol_when_only_the_application_udp_is_cut() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = net::test_relay::spawn_plain().await.expect("local relay");
        let (alice, bob, carol) = three_members(&relay).await;
        cut_application_udp_from_alice(&alice, &bob, &carol).await;
        alice
            .wait_for_rung("carol", "webrtc", "alice to carol")
            .await;
        alice
            .wait_for_underlay_session("carol", "application UDP cut")
            .await;
        for member in [alice, bob, carol] {
            let _ = member.membership.node.leave().await;
        }
    });
}

/// Longer than the rounds of hole punching that follow a new session.
const QUIET_BEFORE_CUT: Duration = Duration::from_secs(20);

/// The WARN of the cut alice-bob pair: its target and a part of its text.
const STAYS_ON_RELAY: (&str, &str) = (
    "habilis_network_iroh_multihop_transport::underlay",
    "multihop underlay stays on the relay: this hop is not advertised as a link",
);

#[test]
fn a_cell_is_forwarded_over_a_webrtc_underlay_edge_through_a_third_member() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(STAYS_ON_RELAY.0, STAYS_ON_RELAY.1);
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = net::test_relay::spawn_plain().await.expect("local relay");
        let (alice, mut bob, carol) = three_members(&relay).await;
        let run_started = Instant::now();

        // The direct link of alice and bob is impossible from the start: no UDP between
        // their application endpoints or their underlays, and no WebRTC between them
        // on either. Alice and carol lose UDP on the application endpoints only: their
        // pair rides WebRTC, with the underlays still on UDP, so that sessions open
        // (on demand, from a send that a payload path carries; a pair with no such
        // path would never be offered one).
        cut_webrtc_between_alice_and_bob(&alice, &bob).await;
        cut_underlay_udp_from_alice(&alice, &bob, &carol, false).await;
        cut_application_udp_from_alice(&alice, &bob, &carol).await;
        alice
            .wait_for_rung("carol", "webrtc", "alice to carol")
            .await;
        eprintln!(
            "TIMING alice to carol on webrtc after {:?}",
            run_started.elapsed()
        );
        alice
            .wait_for_underlay_session("carol", "alice, UDP blocked to carol")
            .await;
        eprintln!(
            "TIMING underlay session of alice after {:?}",
            run_started.elapsed()
        );

        // Then the underlay of alice and carol loses UDP too: the edge between them is
        // the WebRTC session, and the only way from alice to bob is carol.
        // The cut comes in a quiet time, when iroh has no path event left that would
        // make it select again by chance.
        time::sleep(QUIET_BEFORE_CUT).await;
        cut_underlay_udp_from_alice(&alice, &bob, &carol, true).await;
        alice
            .wait_for_rung(
                "bob",
                "multihop",
                "UDP and WebRTC cut between alice and bob",
            )
            .await;
        eprintln!(
            "TIMING alice to bob on multihop after {:?}",
            run_started.elapsed()
        );

        // The multihop rung can be selected while the route is still stale. Traffic
        // goes on, so that cells take the route through carol.
        let started = Instant::now();
        let mut probes = 0_u32;
        while carol.forwarded_cells().await == 0 {
            assert!(
                started.elapsed() < STEP_DEADLINE,
                "alice reached bob on the multihop rung, but carol forwarded no cell \
             after {probes} probes"
            );
            probes += 1;
            let _ = alice.send("bob", &format!("forward probe {probes}")).await;
            time::sleep(Duration::from_secs(1)).await;
        }

        // A payload cell goes from alice to bob over the hop: the message arrives, and
        // carol has forwarded more cells than before it was sent.
        let before = carol.forwarded_cells().await;
        let text = "payload over the hop";
        alice
            .send("bob", text)
            .await
            .unwrap_or_else(|error| panic!("the send over the hop was refused: {error}"));
        let sent_at = Instant::now();
        while !bob.saw_msg(text) {
            assert!(
                sent_at.elapsed() < PAYLOAD_DEADLINE,
                "the message never reached bob over the hop"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
        assert!(
            carol.forwarded_cells().await > before,
            "the message reached bob, but carol forwarded no cell for it"
        );

        // The underlay logs that it stays on the relay 20 s after its first refusal of the cut
        // pair, which can be later than the payload checks end.
        let warned_after = Instant::now();
        while !habilis_network_test_tracing::saw_warn(STAYS_ON_RELAY.0, STAYS_ON_RELAY.1) {
            assert!(
                warned_after.elapsed() < Duration::from_secs(45),
                "the underlay never logged that it stays on the relay"
            );
            time::sleep(Duration::from_millis(250)).await;
        }

        for member in [alice, bob, carol] {
            let _ = member.membership.node.leave().await;
        }
    });
}
