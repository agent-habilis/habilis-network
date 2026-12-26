//! Two native members on one transport list each. The mesh id decides which
//! direct paths exist: a `webrtc` mesh must carry every lane over data
//! channels, and a `udp` mesh must never open one.
//!
//! The cells share one process-wide log buffer, so they run one at a time.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Blocking, Inbound, Inspect, InspectTest, Membership, Messaging, Request,
};
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use tokio::sync::mpsc::UnboundedReceiver;

use habilis_network::net::test_relay;
use tokio::{sync, time};
/// A JSEP round and a graft, with room to spare: a healthy pair is direct in
/// about 4 s. Below the 15 s heal tick on purpose, so a pair that only links
/// once a heal re-grafts it fails here instead of passing slowly.
const LINK_DEADLINE: Duration = Duration::from_secs(12);
const PAYLOAD_DEADLINE: Duration = Duration::from_secs(20);

fn serial() -> &'static sync::Mutex<()> {
    static SERIAL: OnceLock<sync::Mutex<()>> = OnceLock::new();
    SERIAL.get_or_init(|| sync::Mutex::new(()))
}

fn logs() -> String {
    habilis_network_test_tracing::captured_logs()
}

/// The engine lines that say how a link formed or why it did not.
fn link_trace() -> String {
    let text = logs();
    let lines: Vec<_> = text
        .lines()
        .filter(|line| {
            [
                "session attached",
                "refused",
                "neighbor",
                "webrtc offer",
                "webrtc answer",
                "graft",
                "beacon role",
                "start to dial",
                "connection established",
                "connection closed",
                "Neighbor(",
                "watching the selected path",
                "watcher started",
                "selected path changed",
                "racing again",
                "udp",
                "not negotiating",
            ]
            .iter()
            .any(|needle| line.contains(needle))
        })
        .collect();
    lines.join("\n")
}

async fn eventually(deadline: Duration, mut done: impl FnMut() -> bool) -> bool {
    let started = Instant::now();
    while started.elapsed() < deadline {
        if done() {
            return true;
        }
        time::sleep(Duration::from_millis(250)).await;
    }
    done()
}

struct Member {
    membership: Membership,
    events: UnboundedReceiver<String>,
    seen_events: Vec<serde_json::Value>,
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
            events,
            seen_events: Vec::new(),
            seen_msgs: Vec::new(),
        }
    }

    /// Mint a mesh over the local relay alone, with `transport` as its list.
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

    fn pump(&mut self) {
        while let Ok(json) = self.events.try_recv() {
            if let Ok(event) = serde_json::from_str(&json) {
                self.seen_events.push(event);
            }
        }
        while let Ok(message) = self.membership.inbound.try_recv() {
            self.seen_msgs.push(message);
        }
    }

    fn saw_joined(&mut self, nick: &str) -> bool {
        self.pump();
        self.seen_events.iter().any(|event| {
            event.get("kind").and_then(serde_json::Value::as_str) == Some("joined")
                && event.get("nick").and_then(serde_json::Value::as_str) == Some(nick)
        })
    }

    fn saw_msg(&mut self, text: &str, directed: bool) -> bool {
        self.pump();
        self.seen_msgs
            .iter()
            .any(|message| message.directed == directed && message.text == text)
    }

    async fn roster(&self) -> String {
        self.membership
            .request(|reply| Request::Inspect(Inspect::Peers { reply }))
            .await
            .unwrap_or_default()
    }

    async fn send(&self, to: Option<&str>, text: &str) {
        let to = membership::parse_to(to).expect("a nickname");
        let body = membership::msg_body(text).expect("fits one frame");
        self.membership
            .request(|reply| Request::Messaging(Messaging::Send { to, body, reply }))
            .await
            .expect("the loop answers")
            .expect("sent");
    }

    async fn state_merge(&self, merge: serde_json::Value) {
        self.membership
            .request(|reply| Request::Messaging(Messaging::StateMerge { merge, reply }))
            .await
            .expect("the loop answers")
            .expect("merged");
    }

    async fn endpoint_id(&self) -> iroh::EndpointId {
        self.membership
            .request(|reply| Request::InspectTest(InspectTest::EndpointId { reply }))
            .await
            .expect("the loop answers")
    }

    async fn block_udp(&self, blocked: bool) {
        self.membership
            .request(|reply| Request::Blocking(Blocking::BlockUdp { blocked, reply }))
            .await
            .expect("the loop answers");
    }

    async fn state_json(&self) -> String {
        self.membership
            .request(|reply| Request::Inspect(Inspect::StateJson { reply }))
            .await
            .unwrap_or_default()
    }
}

/// Stand up `alice` on `transport`, let her claim the beacon, join `bob`, and
/// wait until each has the other on a direct `unicast` lane.
async fn linked_pair(relay: &RelayUrl, transport: Vec<Transport>) -> (Member, Member) {
    // The waits below read the log, so a line of an earlier pair would end them at once.
    assert!(
        !logs().contains("beacon role active"),
        "the log still holds the beacon of an earlier pair"
    );
    let mut alice = Member::create("alice", relay, transport).await;
    assert!(
        eventually(Duration::from_mins(1), || logs()
            .contains("beacon role active"))
        .await,
        "alice never claimed the beacon"
    );
    let mut bob = Member::join("bob", &alice).await;
    let linked = eventually(LINK_DEADLINE, || {
        alice.saw_joined("bob") && bob.saw_joined("alice")
    })
    .await;
    assert!(linked, "the pair never linked\n{}", link_trace());
    let started = Instant::now();
    loop {
        let (alice_roster, bob_roster) = (alice.roster().await, bob.roster().await);
        if alice_roster.contains("\"transport\":\"unicast\"")
            && bob_roster.contains("\"transport\":\"unicast\"")
        {
            break;
        }
        assert!(
            started.elapsed() < LINK_DEADLINE,
            "the pair never went direct: {alice_roster} / {bob_roster}\n{}",
            link_trace()
        );
        time::sleep(Duration::from_millis(500)).await;
    }
    (alice, bob)
}

/// [`linked_pair`] again, until bob's endpoint id has the order given: the ids are random, and
/// only the lower id has a path watcher, so a test of the race names the order it is about.
async fn linked_pair_ordered(
    relay: &RelayUrl,
    transport: Vec<Transport>,
    bob_is_higher: bool,
) -> (Member, Member) {
    for _ in 0..20 {
        let (alice, bob) = linked_pair(relay, transport.clone()).await;
        if (alice.endpoint_id().await < bob.endpoint_id().await) == bob_is_higher {
            return (alice, bob);
        }
        let _ = alice.membership.node.leave().await;
        let _ = bob.membership.node.leave().await;
        habilis_network_test_tracing::clear_captured_logs();
    }
    panic!("no draw of ids gave bob the order (higher: {bob_is_higher}) in 20 tries");
}

/// How many lines of the log say `what` about a member of the pair `ids`. The rendezvous has sessions
/// of its own, so a line counts only with a member as its peer.
fn lines_of_pair(ids: &[String; 2], what: &str) -> usize {
    let logs = logs();
    let of_a_member = |line: &str| ids.iter().any(|id| line.contains(id));
    let lines = logs.lines().filter(|line| line.contains(what));
    lines.filter(|line| of_a_member(line)).count()
}

/// The line of a new path watcher.
const WATCHER: &str = "watching the selected path";

/// [`linked_pair`] again, until the pair has no path watcher when its join burst is over, and the
/// endpoint ids of the pair. The burst can open a pooled connection, whose watcher sees a loss.
async fn linked_pair_that_only_gossips(
    relay: &RelayUrl,
    transport: Vec<Transport>,
) -> (Member, Member, [String; 2]) {
    for _ in 0..5 {
        let (alice, bob) = linked_pair(relay, transport.clone()).await;
        let ids = [alice.endpoint_id().await, bob.endpoint_id().await];
        let ids = ids.map(|id| id.to_string());
        // Each card of the burst races the pair again, so the burst is over when no race of the pair
        // starts or ends for 2 s.
        let mut counts = [0; 3];
        let mut quiet_since = Instant::now();
        let settled = eventually(LINK_DEADLINE, || {
            let now = [
                "webrtc session attached",
                "udp already selected",
                "webrtc session detached",
            ];
            let now = now.map(|what| lines_of_pair(&ids, what));
            if now != counts {
                (counts, quiet_since) = (now, Instant::now());
            }
            now[1..] != [0, 0] && quiet_since.elapsed() > Duration::from_secs(2)
        });
        let settled = settled.await;
        assert!(settled, "the first race did not end:\n{}", link_trace());
        if lines_of_pair(&ids, WATCHER) == 0 {
            return (alice, bob, ids);
        }
        let _ = alice.membership.node.leave().await;
        let _ = bob.membership.node.leave().await;
        habilis_network_test_tracing::clear_captured_logs();
    }
    panic!("each of 5 pairs has a path watcher after its join burst");
}

/// Broadcast, a directed message and a state merge, each checked on the far
/// side.
async fn every_lane_carries(alice: &mut Member, bob: &mut Member) {
    alice.send(None, "hello, everyone").await;
    assert!(
        eventually(PAYLOAD_DEADLINE, || bob.saw_msg("hello, everyone", false)).await,
        "bob never got the broadcast"
    );
    bob.send(Some("alice"), "just for you").await;
    assert!(
        eventually(PAYLOAD_DEADLINE, || alice.saw_msg("just for you", true)).await,
        "alice never got the directed message"
    );
    alice
        .state_merge(serde_json::json!({ "lane": "state" }))
        .await;
    let started = Instant::now();
    while !bob.state_json().await.contains("\"lane\":\"state\"") {
        assert!(
            started.elapsed() < PAYLOAD_DEADLINE,
            "bob never got the state merge"
        );
        time::sleep(Duration::from_millis(250)).await;
    }
}

#[test]
fn a_webrtc_only_mesh_carries_every_lane_between_natives() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug,iroh_gossip::net=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let _serial = serial().lock().await;
        habilis_network_test_tracing::clear_captured_logs();

        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");

        let (mut alice, mut bob) = linked_pair(&relay, vec![Transport::WebRtc]).await;
        every_lane_carries(&mut alice, &mut bob).await;

        let logs = logs();
        let _ = alice.membership.node.leave().await;
        let _ = bob.membership.node.leave().await;
        assert_eq!(
            logs.matches("IP transports cleared").count(),
            2,
            "the creator and the joiner must both leave UDP out"
        );
        // No check for "relay-only path refused": the accept gate also refuses
        // the short-lived probe endpoints of the beacon arbitration, which is
        // not a lane. The relay may not carry payload on this mesh, so the lanes
        // above arriving at all is what proves they rode the data channel.
        assert!(logs.contains("webrtc session attached"), "no data channel");
    });
}

#[test]
fn a_udp_only_mesh_never_opens_a_webrtc_session() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug,iroh_gossip::net=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let _serial = serial().lock().await;
        habilis_network_test_tracing::clear_captured_logs();

        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");

        let (mut alice, mut bob) = linked_pair(&relay, vec![Transport::Udp]).await;
        every_lane_carries(&mut alice, &mut bob).await;

        let logs = logs();
        let _ = alice.membership.node.leave().await;
        let _ = bob.membership.node.leave().await;
        assert!(
            !logs.contains("webrtc session attached"),
            "a udp mesh opened a data channel"
        );
    });
}

#[test]
fn a_udp_and_webrtc_mesh_races_and_keeps_no_session_once_udp_wins() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug,iroh_gossip::net=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let _serial = serial().lock().await;
        habilis_network_test_tracing::clear_captured_logs();

        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");

        let (mut alice, mut bob) =
            linked_pair(&relay, vec![Transport::Udp, Transport::WebRtc]).await;
        every_lane_carries(&mut alice, &mut bob).await;
        // The race is judged by the lower id alone, which offers. Wait for its
        // round to end one way or the other.
        let raced = eventually(Duration::from_secs(30), || {
            let logs = logs();
            let offers = logs.matches("webrtc session attached (offerer)").count();
            let wins = logs
                .matches("udp won the race; webrtc session detached")
                .count();
            logs.contains("udp already selected")
                || offers == wins && logs.contains("webrtc session attached (offerer)")
        })
        .await;

        let logs = logs();
        let _ = alice.membership.node.leave().await;
        let _ = bob.membership.node.leave().await;
        assert!(
            raced,
            "no race ran, or a session outlived udp:\n{}",
            link_trace()
        );
        assert!(
            !logs.contains("both ends advertise IP"),
            "the pair skipped the race"
        );
    });
}

/// Requirements 3 and 4 in one cycle: UDP wins, UDP is taken away and the pair
/// races again onto a data channel, UDP comes back and the session is dropped.
/// Payload flows in every stage.
#[test]
fn a_pair_races_again_when_udp_drops_and_detaches_when_it_returns() {
    pair_races_again_when_udp_drops(None);
}

/// The same cycle with the order of the ids fixed: bob sends the one directed message, so only
/// bob holds a pooled connection, and the lower id has the only path watcher. With bob as the
/// higher id nobody watches, and the engine must see the loss from the admission table.
#[test]
fn a_pair_races_again_when_udp_drops_and_bob_has_the_higher_id() {
    pair_races_again_when_udp_drops(Some(true));
}

#[test]
fn a_pair_races_again_when_udp_drops_and_bob_has_the_lower_id() {
    pair_races_again_when_udp_drops(Some(false));
}

fn pair_races_again_when_udp_drops(bob_is_higher: Option<bool>) {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug,iroh_gossip::net=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let _serial = serial().lock().await;
        habilis_network_test_tracing::clear_captured_logs();

        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");

        let transport = vec![Transport::Udp, Transport::WebRtc];
        let (mut alice, mut bob) = match bob_is_higher {
            Some(higher) => linked_pair_ordered(&relay, transport, higher).await,
            None => linked_pair(&relay, transport).await,
        };
        every_lane_carries(&mut alice, &mut bob).await;
        let attached = || logs().matches("webrtc session attached (offerer)").count();
        let before = attached();

        alice.block_udp(true).await;
        let raced = eventually(Duration::from_mins(1), || {
            logs().contains("direct path lost; racing again") && attached() > before
        })
        .await;
        // The race's own check for UDP after the attach takes at most 8 s (a
        // 3 s dial, then 5 s for UDP to be selected). Waiting 9 s past the attach
        // lets it end first, so the session is kept and the watcher, not the
        // race, has to drop it once UDP is back.
        time::sleep(Duration::from_secs(9)).await;
        let carried_on_webrtc = if raced {
            alice.send(None, "over the data channel").await;
            eventually(PAYLOAD_DEADLINE, || {
                bob.saw_msg("over the data channel", false)
            })
            .await
        } else {
            false
        };

        alice.block_udp(false).await;
        let detached = eventually(Duration::from_secs(30), || {
            logs().contains("udp selected again; webrtc session detached")
        })
        .await;
        alice.send(None, "back on udp").await;
        let carried_on_udp =
            eventually(PAYLOAD_DEADLINE, || bob.saw_msg("back on udp", false)).await;

        let _ = alice.membership.node.leave().await;
        let _ = bob.membership.node.leave().await;
        assert!(raced, "no race after udp dropped:\n{}", link_trace());
        assert!(carried_on_webrtc, "no payload while udp was gone");
        assert!(
            detached,
            "the session outlived udp's return:\n{}",
            link_trace()
        );
        assert!(carried_on_udp, "no payload once udp was back");
    });
}

/// A pair that only gossips has no pooled connection, and so no path watcher. The loss of its last
/// direct path starts the race by itself, without the alive tick.
#[test]
fn a_pair_that_only_gossips_races_again_when_its_last_direct_path_goes() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug,iroh_gossip::net=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let _serial = serial().lock().await;
        habilis_network_test_tracing::clear_captured_logs();

        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let transport = vec![Transport::Udp, Transport::WebRtc];
        let (alice, bob, ids) = linked_pair_that_only_gossips(&relay, transport).await;
        let attached = || lines_of_pair(&ids, "webrtc session attached (offerer)");
        let before = attached();
        let watchers = lines_of_pair(&ids, WATCHER);

        alice.block_udp(true).await;
        let raced = eventually(Duration::from_secs(10), || attached() > before).await;
        // Both ends see the loss and can both offer. A second session would attach in this second too.
        time::sleep(Duration::from_secs(1)).await;
        let sessions = attached() - before;

        let trace = link_trace();
        alice.block_udp(false).await;
        let _ = alice.membership.node.leave().await;
        let _ = bob.membership.node.leave().await;
        assert_eq!(watchers, 0, "the pair has a path watcher:\n{trace}");
        assert!(raced, "no session 10 s after the loss:\n{trace}");
        assert_eq!(sessions, 1, "sessions of the pair for 1 loss:\n{trace}");
    });
}
