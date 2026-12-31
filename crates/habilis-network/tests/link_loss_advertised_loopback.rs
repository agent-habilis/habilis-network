//! A hop that becomes stuck leaves the routing graph of the other members soon after.
//!
//! Three native members on a local relay, with the list `udp,webrtc,multihop`. Once the graph
//! of alice holds the link between bob and carol in both directions, bob and carol deny each
//! other (`Blocking::DenyPeer`, so no `WebRTC` session holds the pair) and lose UDP to each other.
//! Their gossip link stays up or grafts again at once, so no neighbor down takes the link away:
//! the hop of each end to the other waits for a direct path until `MULTIHOP_RELAY_STUCK` (20 s),
//! when it becomes stuck and leaves the link vector. Each end becomes stuck at its own time, as
//! its writer started at its own time.
//!
//! For each direction, the test measures the time from the moment the snapshot of its end shows
//! the hop stuck until the graph of alice holds no link in that direction, and prints both on a
//! `MEASURE` line. A member that waited for its next link-state tick (`LINKSTATE_INTERVAL`, 15 s)
//! to drop a stuck hop kept the dead link in the graph of the others for up to one more interval.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod until_known;

use std::time::{Duration, Instant};

use habilis_network::embed::TopologySnapshot;
use habilis_network::iroh::{EndpointId, RelayUrl};
use habilis_network::membership::{
    self, Blocking, Inspect, InspectTest, Membership, Messaging, Request,
};
use habilis_network::net;
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// Long enough for the mesh to form and for the graph of alice to hold every link.
const STEP_DEADLINE: Duration = Duration::from_mins(3);
/// The time a vector may take, after a hop became stuck, to leave the graph of alice: a vector
/// crosses a loopback mesh in well under a second, and an early vector waits at most one second.
const ADVERTISE_MARGIN: Duration = Duration::from_secs(5);
/// The WARN that the underlay logs for a hop that stays on the relay for longer than the stuck limit.
const STUCK_TARGET: &str = "habilis_network_iroh_multihop_transport::underlay";
const STUCK_TEXT: &str =
    "multihop underlay stays on the relay: this hop is not advertised as a link";

struct Member {
    membership: Membership,
    _events: UnboundedReceiver<String>,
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
        }
    }

    async fn create(nick: &str, relay: &RelayUrl, transport: Vec<Transport>) -> Self {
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
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .mesh(Some(mesh));
        Self::open(&options).await
    }

    async fn endpoint_id(&self) -> EndpointId {
        self.membership
            .request(|reply| Request::InspectTest(InspectTest::EndpointId { reply }))
            .await
            .expect("the loop answers")
    }

    fn ports(&self) -> Vec<u16> {
        self.membership.node.bound_ports().to_vec()
    }

    fn underlay_id(&self) -> EndpointId {
        self.membership.node.underlay_id().expect("multihop is on")
    }

    fn underlay_ports(&self) -> Vec<u16> {
        self.membership.node.underlay_ports().to_vec()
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

    /// Refuse every `WebRTC` session with `peer`, on the application endpoint and on the
    /// underlay.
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

    /// Send a directed message, so that this member's writer toward `to` starts now. A refusal is
    /// an answer, not a failure: the cut can refuse it.
    async fn send(&self, to: &str, text: &str) {
        let to = membership::parse_to(Some(to)).expect("a nickname");
        let body = membership::msg_body(text).expect("fits one frame");
        let _ = self
            .membership
            .request(|reply| Request::Messaging(Messaging::Send { to, body, reply }))
            .await;
    }

    async fn snapshot(&self) -> TopologySnapshot {
        self.membership
            .request(|reply| Request::Inspect(Inspect::Topology { reply }))
            .await
            .expect("the loop answers")
    }

    /// Whether the graph of this member holds the link from `from` to `to`.
    async fn holds_link(&self, from: EndpointId, to: EndpointId) -> bool {
        let (from, to) = (from.to_string(), to.to_string());
        let snapshot: TopologySnapshot = self.snapshot().await;
        snapshot.graph.is_some_and(|graph| {
            graph
                .edges
                .iter()
                .any(|edge| edge.from == from && edge.to == to)
        })
    }

    /// Whether this member holds its hop to `peer` stuck.
    async fn holds_stuck(&self, peer: EndpointId) -> bool {
        let peer = peer.to_string();
        let snapshot: TopologySnapshot = self.snapshot().await;
        snapshot
            .graph
            .is_some_and(|graph| graph.stuck.contains(&peer))
    }
}

/// One direction of the link between bob and carol: when its end showed the hop stuck, and when the
/// graph of alice dropped it.
#[derive(Debug, Default)]
struct Direction {
    stuck_at: Option<Instant>,
    gone_at: Option<Instant>,
    /// Whether the graph of alice held the link at the last poll before the hop was stuck.
    held_before_stuck: bool,
}

impl Direction {
    /// The time from the stuck hop to its drop in the graph of alice, once both are seen.
    fn advertised_after(&self) -> Option<Duration> {
        Some(self.gone_at?.saturating_duration_since(self.stuck_at?))
    }
}

async fn rosters_hold(members: &[&Member], peers: usize) -> bool {
    let started = Instant::now();
    loop {
        let mut all = true;
        for member in members {
            let json = member
                .membership
                .request(|reply| Request::Inspect(Inspect::Peers { reply }))
                .await
                .unwrap_or_default();
            let roster: Option<serde_json::Value> = serde_json::from_str(&json).ok();
            let len: usize = roster
                .and_then(|roster| roster["peers"].as_array().map(Vec::len))
                .unwrap_or(0);
            all &= len == peers;
        }
        if all {
            return true;
        }
        if started.elapsed() >= STEP_DEADLINE {
            return false;
        }
        time::sleep(Duration::from_millis(500)).await;
    }
}

/// `line` without its terminal colour codes (`ESC [ ... m`).
fn plain(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(next) = chars.next() {
        if next == '\u{1b}' {
            for skipped in chars.by_ref() {
                if skipped == 'm' {
                    break;
                }
            }
        } else {
            out.push(next);
        }
    }
    out
}

/// The `gossip neighbor <event>` lines since the log was cleared in which one of `first` and `second`
/// gains or loses the other. The line names the local node by its short id and the other one in full.
fn neighbor_events_between(event: &str, first: EndpointId, second: EndpointId) -> Vec<String> {
    let (first, second) = (first.to_string(), second.to_string());
    let log = habilis_network_test_tracing::captured_logs();
    let mut downs = Vec::new();
    for raw in log.lines() {
        let line = plain(raw);
        if !line.contains(&format!("gossip neighbor {event}")) {
            continue;
        }
        let first_loses_second = line.contains(&format!("local={}", &first[..10]))
            && line.contains(&format!("endpoint_id={second}"));
        let second_loses_first = line.contains(&format!("local={}", &second[..10]))
            && line.contains(&format!("endpoint_id={first}"));
        if first_loses_second || second_loses_first {
            downs.push(line);
        }
    }
    downs
}

/// UDP between the two, on the application endpoints and on the underlays, both ways.
async fn cut_udp_between(first: &Member, second: &Member) {
    first.block_udp_to(second.ports()).await;
    second.block_udp_to(first.ports()).await;
    for (from, to) in [(first, second), (second, first)] {
        habilis_network_iroh_webrtc_transport::block_udp_to(
            from.underlay_id(),
            to.underlay_ports(),
        );
    }
    first.reselect_underlay().await;
    second.reselect_underlay().await;
}

/// For each direction of the link between bob and carol, the time from the moment its end holds
/// the hop stuck until the graph of alice drops it.
///
/// `None` when the run does not measure the stuck hop: the link left the graph of alice before its hop
/// was stuck, or the gossip link of the pair went down (the gossip watcher closes a link that stays on
/// the relay after `PROBE_DEADLINE`, 15 s, before the hops are stuck at 20 s, on a slow host). The
/// caller runs the mesh again then.
async fn advertised_after_stuck() -> Option<[Duration; 2]> {
    let (relay, _server) = net::test_relay::spawn_plain().await.expect("local relay");
    let list = vec![Transport::Udp, Transport::WebRtc, Transport::Multihop];
    let alice = Member::create("alice", &relay, list).await;
    let bob = Member::join("bob", &alice).await;
    let carol = Member::join("carol", &alice).await;
    assert!(
        rosters_hold(&[&alice, &bob, &carol], 2).await,
        "the three members never formed a mesh"
    );
    let (bob_id, carol_id) = (bob.endpoint_id().await, carol.endpoint_id().await);

    let started = Instant::now();
    while !(alice.holds_link(bob_id, carol_id).await && alice.holds_link(carol_id, bob_id).await) {
        assert!(
            started.elapsed() < STEP_DEADLINE,
            "the graph of alice never held the link between bob and carol both ways: {:?}",
            alice.snapshot().await.graph
        );
        time::sleep(Duration::from_millis(250)).await;
    }

    // The log names the link of the pair as it formed: the reading below finds what it looks for.
    assert!(
        !neighbor_events_between("up", bob_id, carol_id).is_empty(),
        "the log shows no gossip neighbor up of bob and carol: the reading of the log is broken"
    );
    // From here, before the deny and the cut, the log keeps every neighbor down of the pair.
    habilis_network_test_tracing::clear_captured_logs();
    bob.deny_peer("carol").await;
    carol.deny_peer("bob").await;
    cut_udp_between(&bob, &carol).await;
    let cut_at = Instant::now();
    // Traffic each way starts the writer of each end toward the other now, so both hops wait from
    // the cut and become stuck at the deadline. Both at once: a send to a peer with no path waits
    // for its dial, and two in a row would spend most of the time before the hops are stuck.
    tokio::join!(
        bob.send("carol", "after the cut"),
        carol.send("bob", "after the cut")
    );

    let ends = [(&bob, bob_id, carol_id), (&carol, carol_id, bob_id)];
    // The graph of alice held both directions right before the deny and the cut.
    let held_at_cut = || Direction {
        held_before_stuck: true,
        ..Direction::default()
    };
    let mut directions = [held_at_cut(), held_at_cut()];
    let mut applies = true;
    while directions
        .iter()
        .any(|direction| direction.advertised_after().is_none())
    {
        assert!(
            cut_at.elapsed() < STEP_DEADLINE,
            "a direction of the link never went stuck and left the graph of alice: {directions:?}, {:?}",
            alice.snapshot().await.graph
        );
        for (direction, (end, from, to)) in directions.iter_mut().zip(ends) {
            let now = Instant::now();
            let held = alice.holds_link(from, to).await;
            if direction.stuck_at.is_none() {
                if end.holds_stuck(to).await {
                    // The link must have been in the graph at the poll before the stuck one, or a
                    // drop before the hop was stuck (a neighbor down) would read as a drop at once.
                    applies &= direction.held_before_stuck;
                    direction.stuck_at = Some(now);
                } else {
                    direction.held_before_stuck = held;
                }
            }
            // Only a drop after the hop is stuck counts; the log shows below that the gossip link of the
            // pair never went down, so the drop comes from the stuck hop.
            if direction.stuck_at.is_some() && direction.gone_at.is_none() && !held {
                direction.gone_at = Some(now);
            }
        }
        time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !alice.holds_link(bob_id, carol_id).await && !alice.holds_link(carol_id, bob_id).await,
        "the graph of alice still holds a link between bob and carol: {:?}",
        alice.snapshot().await.graph
    );
    let after: [Duration; 2] = [&directions[0], &directions[1]]
        .map(|direction| direction.advertised_after().expect("both seen"));
    for (name, direction, advertised) in [
        ("bob->carol", &directions[0], after[0]),
        ("carol->bob", &directions[1], after[1]),
    ] {
        let stuck = direction.stuck_at.expect("seen").duration_since(cut_at);
        eprintln!(
            "MEASURE direction={name} stuck_after_cut_ms={} gone_after_stuck_ms={}",
            stuck.as_millis(),
            advertised.as_millis()
        );
    }
    // The gossip link of the pair stayed up for the whole measure: a linked neighbor leaves the vector of
    // its end only when its hop is stuck, so every drop measured above came from the stuck hop, and not
    // from a neighbor down that fell between two polls.
    let downs = neighbor_events_between("down", bob_id, carol_id);
    if !downs.is_empty() {
        eprintln!("NOT APPLICABLE the gossip link of bob and carol went down: {downs:?}");
        applies = false;
    }
    if !applies {
        eprintln!("NOT APPLICABLE a link left the graph of alice before its hop was stuck");
    }
    for member in [alice, bob, carol] {
        let _ = member.membership.node.leave().await;
    }
    applies.then_some(after)
}

/// How many times the mesh runs before the test gives up on a run that measures the stuck hop.
const TRIES: usize = 3;

#[test]
fn a_stuck_hop_leaves_the_graph_of_the_others_soon_after() {
    // The log of the gossip target is kept, to read every neighbor down of the pair.
    let guard = habilis_network_test_tracing::init_capturing("habilis_network::gossip=info");
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        habilis_network_test_tracing::expect_warn(STUCK_TARGET, STUCK_TEXT);
        for _ in 0..TRIES {
            let Some(measured) = advertised_after_stuck().await else {
                continue;
            };
            for advertised in measured {
                assert!(
                    advertised <= ADVERTISE_MARGIN,
                    "a stuck hop stayed in the graph of alice for {advertised:?}, more than {ADVERTISE_MARGIN:?}"
                );
            }
            return;
        }
        panic!(
            "no run of {TRIES} measured the stuck hop: each lost the gossip link of the pair or the link early"
        );
    });
}
