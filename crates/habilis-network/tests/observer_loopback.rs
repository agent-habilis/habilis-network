//! An observer beside members on a local relay. It is a full member for the transport: it is a
//! multihop hop, it carries broadcasts and slices to a member that reaches nobody else, and it serves
//! the rendezvous when the creator is gone. Its application writes nothing, and a write that it
//! forces out is dropped, by its author and not by who sent the frame. The tests are `#[ignore]`: each
//! stands up real members, so they run alone, in `cargo task matrix` (or `cargo test --features
//! iroh-test-utils --test observer_loopback -- --include-ignored --test-threads=1`).

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod until_known;

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use habilis_network::embed::{PathLabel, TopologySnapshot};
use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Blocking, Inbound, Inspect, InspectTest, MemberRole, Membership, Messaging,
    MessagingTest, Request, Routing,
};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::{Channel, LockedMesh, Lookup, MessageBody, Nickname, Transport};
use habilis_network::runtime::SendError;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

const DEADLINE: Duration = Duration::from_mins(2);
const PAUSE: Duration = Duration::from_millis(500);
/// Long enough for a forced frame to reach a neighbor, and for a digest round to run.
const SETTLE: Duration = Duration::from_secs(8);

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

    async fn create(nick: &str, relay: &RelayUrl, transport: Vec<Transport>) -> Self {
        let base: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let paths: membership::JoinOptions = base
            .transport(transport)
            .relay_urls(vec![relay.to_string()]);
        Self::open(&paths).await
    }

    async fn join(nick: &str, creator: &Self, role: MemberRole) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
        Self::join_id(nick, mesh, role).await
    }

    async fn join_id(nick: &str, mesh: String, role: MemberRole) -> Self {
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .mesh(Some(mesh));
        Self::open(&options.role(role)).await
    }

    /// The nickname and the role of each row of the roster.
    async fn roster(&self) -> BTreeSet<(String, Option<String>)> {
        let request = self
            .membership
            .request(|reply| Request::Inspect(Inspect::Peers { reply }));
        let json: String = request.await.unwrap_or_default();
        let roster: serde_json::Value = serde_json::from_str(&json).unwrap_or_default();
        let rows = roster["peers"].as_array().cloned().unwrap_or_default();
        rows.iter().map(row_names).collect()
    }

    async fn state(&self) -> String {
        let request = self
            .membership
            .request(|reply| Request::Inspect(Inspect::StateJson { reply }));
        request.await.expect("the loop answers")
    }

    async fn meta(&self) -> String {
        let request = self
            .membership
            .request(|reply| Request::InspectTest(InspectTest::MetaJson { reply }));
        request.await.expect("the loop answers")
    }

    async fn snapshot(&self) -> TopologySnapshot {
        let request = self
            .membership
            .request(|reply| Request::Inspect(Inspect::Topology { reply }));
        request.await.expect("the loop answers")
    }

    async fn endpoint(&self) -> String {
        let request = self
            .membership
            .request(|reply| Request::InspectTest(InspectTest::EndpointId { reply }));
        request.await.expect("the loop answers").to_string()
    }

    /// The nicknames of the gossip neighbors.
    async fn neighbors(&self) -> BTreeSet<String> {
        let snapshot: TopologySnapshot = self.snapshot().await;
        let links = snapshot.peers.iter().filter(|peer| peer.neighbor);
        links.filter_map(|peer| peer.nickname.clone()).collect()
    }

    async fn write(&self, merge: serde_json::Value) -> Result<(), SendError> {
        let request = self
            .membership
            .request(|reply| Request::Messaging(Messaging::StateMerge { merge, reply }));
        request.await.expect("the loop answers")
    }

    async fn say(&self, to: Option<&str>) -> Result<(), String> {
        let to = to.map(|nick| Nickname::try_new(nick).expect("a nickname"));
        let body = MessageBody::try_new("hello").expect("a body");
        let request = self
            .membership
            .request(|reply| Request::Messaging(Messaging::Send { to, body, reply }));
        request.await.expect("the loop answers")
    }

    /// Whether a broadcast with this text has arrived here.
    fn saw_broadcast(&mut self, text: &str) -> bool {
        while let Ok(message) = self.membership.inbound.try_recv() {
            self.seen.push(message);
        }
        self.seen
            .iter()
            .any(|message| !message.directed && message.text == text)
    }

    fn ports(&self) -> Vec<u16> {
        self.membership.node.bound_ports().to_vec()
    }

    fn underlay_ports(&self) -> Vec<u16> {
        self.membership.node.underlay_ports().to_vec()
    }

    fn underlay_id(&self) -> iroh::EndpointId {
        self.membership.node.underlay_id().expect("multihop is on")
    }

    /// Make iroh select again on the underlay, after a block that the test wrote for it.
    async fn reselect_underlay(&self) {
        self.membership
            .request(|reply| Request::Blocking(Blocking::ReselectUnderlay { reply }))
            .await
            .expect("the loop answers");
    }

    async fn block_udp_to(&self, remote_ports: Vec<u16>) {
        self.membership
            .request(|reply| {
                Request::Blocking(Blocking::BlockUdpTo {
                    remote_ports,
                    reply,
                })
            })
            .await
            .expect("the loop answers");
    }

    /// Refuse every `WebRTC` session with `peer`, on the application endpoint and the underlay.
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

    /// The rung of the selected path on the pooled connection to `peer`.
    async fn rung_to(&self, peer: &str) -> Option<&'static str> {
        let request = self.membership.request(|reply| {
            Request::InspectTest(InspectTest::SelectedRung {
                peer: peer.to_owned(),
                reply,
            })
        });
        request.await.ok().flatten()
    }

    async fn forwarded_cells(&self) -> u64 {
        let request = self
            .membership
            .request(|reply| Request::Routing(Routing::ForwardedCells { reply }));
        request.await.expect("the loop answers")
    }

    /// Whether this member bound the rendezvous, by the line that the beacon logs.
    fn took_rendezvous(&self) -> bool {
        let node = format!("node={}", self.membership.node.endpoint_id().fmt_short());
        let logs: String = habilis_network_test_tracing::captured_logs();
        let mut lines = logs.lines();
        lines.any(|line| line.contains("beacon assumed: ") && line.contains(&node))
    }

    /// Whether this member ever had a gossip link to `other`, a link that lasted a moment too.
    fn ever_linked(&self, other: &Self) -> bool {
        let local = format!("local={}", self.membership.node.endpoint_id().fmt_short());
        let remote = format!("endpoint_id={}", other.membership.node.endpoint_id());
        let logs: String = habilis_network_test_tracing::captured_logs();
        let mut ups = logs
            .lines()
            .filter(|line| line.contains("gossip neighbor up"));
        ups.any(|line| line.contains(&local) && line.contains(&remote))
    }

    async fn force(&self, channel: Channel, merge: serde_json::Value) -> Result<(), String> {
        let request = self.membership.request(|reply| {
            Request::MessagingTest(MessagingTest::ForcedMerge {
                channel,
                merge,
                reply,
            })
        });
        request.await.expect("the loop answers")
    }
}

/// The nickname and the role of one roster row.
fn row_names(row: &serde_json::Value) -> (String, Option<String>) {
    let nickname: &str = row["nickname"].as_str().unwrap_or_default();
    let role: Option<&str> = row["role"].as_str();
    (nickname.to_owned(), role.map(str::to_owned))
}

/// Whether `member` has gossip links to two others.
async fn has_two_neighbors(member: &Member) -> bool {
    member.neighbors().await.len() == 2
}

/// Waits until `done` holds, and fails with `what` after the deadline.
async fn until(what: &str, done: impl AsyncFn() -> bool) {
    let started = Instant::now();
    while !done().await {
        assert!(started.elapsed() < DEADLINE, "{what}");
        time::sleep(PAUSE).await;
    }
}

fn owned_row(row: &(&str, Option<&str>)) -> (String, Option<String>) {
    let (nickname, role) = *row;
    (nickname.to_owned(), role.map(str::to_owned))
}

fn rows(of: &[(&str, Option<&str>)]) -> BTreeSet<(String, Option<String>)> {
    of.iter().map(owned_row).collect()
}

/// It writes nothing, and a directed send still works: it opens a connection to each.
async fn refuses_writes_and_sends_directed(watch: &Member) {
    assert!(
        matches!(
            watch.write(serde_json::json!({"note": "from-watch"})).await,
            Err(SendError::Observer)
        ),
        "a state merge of an observer is refused"
    );
    let refused = watch.say(None).await.expect_err("a broadcast is refused");
    assert!(refused.contains("observer"), "another refusal: {refused}");
    for nick in ["alice", "bob", "carol"] {
        until(
            "a directed send of the observer never arrived",
            async || watch.say(Some(nick)).await.is_ok(),
        )
        .await;
    }
}

/// What a node that ignores its role would send does not reach the state of the members.
async fn forced_writes_are_dropped(watch: &Member, members: [&Member; 3]) {
    watch
        .force(Channel::State, serde_json::json!({"note": "forced-state"}))
        .await
        .expect("the forced write goes out");
    watch
        .force(Channel::Meta, serde_json::json!({"note": "forced-meta"}))
        .await
        .expect("the forced write goes out");
    time::sleep(SETTLE).await;
    members[1]
        .write(serde_json::json!({"note": "from-bob"}))
        .await
        .expect("a member writes");
    members[1]
        .force(Channel::Meta, serde_json::json!({"note": "meta-of-bob"}))
        .await
        .expect("a member writes");
    for member in members {
        until("the write of bob never arrived", async || {
            member.state().await.contains("from-bob")
        })
        .await;
        let state = member.state().await;
        assert!(
            state.contains("from-alice") && !state.contains("forced-"),
            "the observer changed the state: {state}"
        );
        until("the meta write of bob never arrived", async || {
            member.meta().await.contains("meta-of-bob")
        })
        .await;
        let meta = member.meta().await;
        assert!(
            !meta.contains("forced-"),
            "the observer changed the meta: {meta}"
        );
    }
}

/// Every member keeps its links to the other two after the observer connected to each.
async fn no_link_is_lost(members: [&Member; 3]) {
    let [alice, bob, carol] = members;
    for (member, others) in [
        (alice, ["bob", "carol"]),
        (bob, ["alice", "carol"]),
        (carol, ["alice", "bob"]),
    ] {
        let snapshot: TopologySnapshot = member.snapshot().await;
        for nick in others {
            assert!(
                snapshot
                    .peers
                    .iter()
                    .any(|peer| peer.nickname.as_deref() == Some(nick)),
                "the link to {nick} was lost: {snapshot:?}"
            );
        }
    }
}

/// The observer is a hop like any other: it advertises its links, and the members hold them.
async fn observer_is_in_the_graph(watch: &Member, members: [&Member; 3]) {
    let observer: String = watch.endpoint().await;
    for member in members {
        until("a member never held a link of the observer", async || {
            let snapshot: TopologySnapshot = member.snapshot().await;
            let graph = snapshot.graph.expect("a member has a graph");
            graph.edges.iter().any(|edge| edge.from == observer)
        })
        .await;
    }
    until(
        "the observer never held a graph with its links",
        async || {
            let snapshot: TopologySnapshot = watch.snapshot().await;
            snapshot
                .graph
                .is_some_and(|graph| graph.edges.iter().any(|edge| edge.from == observer))
        },
    )
    .await;
}

/// When the observer leaves, members with another path keep reaching each other.
async fn members_reach_each_other_without_it(members: [&mut Member; 3]) {
    let [alice, bob, carol] = members;
    alice
        .say(None)
        .await
        .expect("a member broadcasts after the observer left");
    for member in [bob, carol] {
        until_saw(member, "hello").await;
        member
            .say(Some("alice"))
            .await
            .expect("a directed send after the observer left");
    }
}

/// Waits until a broadcast with `text` has arrived at `member`.
async fn until_saw(member: &mut Member, text: &str) {
    let started = Instant::now();
    while !member.saw_broadcast(text) {
        assert!(
            started.elapsed() < DEADLINE,
            "the broadcast {text} never arrived"
        );
        time::sleep(PAUSE).await;
    }
}

/// The observer reads the key, the paths and the round trip of each member.
async fn reads_how_it_reaches_each_member(watch: &Member) {
    until(
        "the observer never read a key, a path and a round trip",
        async || {
            let snapshot: TopologySnapshot = watch.snapshot().await;
            snapshot
                .peers
                .iter()
                .filter(|peer| {
                    peer.key.is_some() && !peer.paths.is_empty() && peer.rtt_ms.is_some()
                })
                .count()
                >= 3
        },
    )
    .await;
}

#[test]
#[ignore = "run by cargo task matrix"]
fn an_observer_reads_the_mesh_and_changes_nothing() {
    let guard = init_capturing();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let list = vec![Transport::Udp, Transport::Multihop];
        let alice = Member::create("alice", &relay, list).await;
        let bob = Member::join("bob", &alice, MemberRole::Member).await;
        let carol = Member::join("carol", &alice, MemberRole::Member).await;
        until("the three members never linked", async || {
            has_two_neighbors(&alice).await
                && has_two_neighbors(&bob).await
                && has_two_neighbors(&carol).await
        })
        .await;
        alice
            .write(serde_json::json!({"note": "from-alice"}))
            .await
            .expect("a member writes");

        let watch = Member::join("watch", &alice, MemberRole::Observer).await;

        until("the members never saw the observer as one", async || {
            alice.roster().await
                == rows(&[("bob", None), ("carol", None), ("watch", Some("observer"))])
                && bob.roster().await
                    == rows(&[
                        ("alice", None),
                        ("carol", None),
                        ("watch", Some("observer")),
                    ])
                && carol.roster().await
                    == rows(&[("alice", None), ("bob", None), ("watch", Some("observer"))])
        })
        .await;
        until(
            "the observer never read the state of before its join",
            async || watch.state().await.contains("from-alice"),
        )
        .await;

        refuses_writes_and_sends_directed(&watch).await;
        forced_writes_are_dropped(&watch, [&alice, &bob, &carol]).await;
        no_link_is_lost([&alice, &bob, &carol]).await;
        reads_how_it_reaches_each_member(&watch).await;
        observer_is_in_the_graph(&watch, [&alice, &bob, &carol]).await;
        watch
            .membership
            .node
            .leave()
            .await
            .expect("the observer leaves");
        let (mut alice, mut bob, mut carol) = (alice, bob, carol);
        members_reach_each_other_without_it([&mut alice, &mut bob, &mut carol]).await;

        for member in [alice, bob, carol] {
            let _ = member.membership.node.leave().await;
        }
    });
}

/// A `WebRTC` path counts what comes back on it, so its link has a round trip too.
#[test]
#[ignore = "run by cargo task matrix"]
fn an_observer_reads_the_round_trip_of_a_webrtc_link() {
    let guard = init_capturing();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let list = vec![Transport::WebRtc, Transport::Relay];
        let alice = Member::create("alice", &relay, list).await;
        let watch = Member::join("watch", &alice, MemberRole::Observer).await;
        until(
            "the observer never read a round trip on a WebRTC link",
            async || {
                let snapshot: TopologySnapshot = watch.snapshot().await;
                snapshot
                    .peers
                    .iter()
                    .any(|peer| peer.path == Some(PathLabel::Webrtc) && peer.rtt_ms.is_some())
            },
        )
        .await;

        for member in [watch, alice] {
            let _ = member.membership.node.leave().await;
        }
    });
}

/// Two members that cannot use UDP or `WebRTC` to each other reach each other on the multihop rung,
/// and the observer is the only hop there is.
#[test]
#[ignore = "run by cargo task matrix"]
fn the_observer_is_the_multihop_hop_between_two_members() {
    let guard = init_capturing();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let list = vec![Transport::Udp, Transport::WebRtc, Transport::Multihop];
        let alice = Member::create("alice", &relay, list).await;
        let bob = Member::join("bob", &alice, MemberRole::Member).await;
        let watch = Member::join("watch", &alice, MemberRole::Observer).await;
        until("the three never linked", async || {
            has_two_neighbors(&alice).await
                && has_two_neighbors(&bob).await
                && has_two_neighbors(&watch).await
        })
        .await;

        alice.deny_peer("bob").await;
        bob.deny_peer("alice").await;
        cut_udp_between(&alice, &bob).await;

        // Traffic makes the engine try a better path, so a send goes out each turn.
        until("bob never reached alice on the multihop rung", async || {
            let _ = bob.say(Some("alice")).await;
            bob.rung_to("alice").await == Some("multihop")
        })
        .await;
        until("the observer forwarded no cell", async || {
            let _ = bob.say(Some("alice")).await;
            watch.forwarded_cells().await > 0
        })
        .await;

        for member in [watch, alice, bob] {
            let _ = member.membership.node.leave().await;
        }
    });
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

/// A joiner that reaches only the observer gets the whole state and meta of another member, and its
/// broadcasts. The frames of that author come to the joiner through the observer, so a receiver that
/// judged the sender and not the author would drop them. The list is UDP alone, so the relay carries
/// no payload. Two things hold the premise from before the joiner starts: the creator has left and the
/// observer holds the rendezvous, which would otherwise be a way from the author to the joiner; and UDP
/// between the two is cut in both directions, because one end with a direct path is enough for a link
/// that the other end dials.
#[test]
#[ignore = "run by cargo task matrix"]
fn a_joiner_that_reaches_only_the_observer_gets_state_meta_and_broadcasts() {
    let guard = init_capturing();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay, vec![Transport::Udp]).await;
        let watch = Member::join("watch", &alice, MemberRole::Observer).await;
        until("the observer never linked the creator", async || {
            alice.neighbors().await.contains("watch")
        })
        .await;
        let mesh_id = alice.membership.node.mesh_id().to_string();
        alice
            .membership
            .node
            .leave()
            .await
            .expect("the creator leaves");
        until("the observer never took the rendezvous", async || {
            watch.took_rendezvous()
        })
        .await;
        let author = Member::join_id("bob", mesh_id.clone(), MemberRole::Member).await;
        until("the author never linked the observer", async || {
            author.neighbors().await.contains("watch")
        })
        .await;
        author
            .write(serde_json::json!({"note": "state-of-bob"}))
            .await
            .expect("a member writes");
        author
            .force(Channel::Meta, serde_json::json!({"note": "meta-of-bob"}))
            .await
            .expect("a member writes");
        let locked: LockedMesh = mesh_id.parse().expect("a mesh id");
        let mesh = locked.unlock(None).expect("no password");
        let author_ports = author.ports();
        habilis_network_iroh_webrtc_transport::cut_udp_to(
            &author_ports,
            [watch.membership.node.endpoint_id(), mesh.rendezvous_id()],
        );
        // The other direction: the author takes UDP away from every port but those of the observer,
        // and so from the joiner, whatever ports it gets.
        let observer_ports = watch.ports();
        let others: Vec<u16> = (1..=u16::MAX)
            .filter(|port| !observer_ports.contains(port))
            .collect();
        author.block_udp_to(others).await;

        let mut late = Member::join_id("late", mesh_id, MemberRole::Member).await;
        until(
            "the joiner never got the state and meta of bob",
            async || {
                late.state().await.contains("state-of-bob")
                    && late.meta().await.contains("meta-of-bob")
            },
        )
        .await;
        author.say(None).await.expect("a member broadcasts");
        until_saw(&mut late, "hello").await;
        assert_eq!(
            late.neighbors().await,
            BTreeSet::from(["watch".to_owned()]),
            "the joiner has another neighbor, so the test shows nothing"
        );
        assert!(
            !late.ever_linked(&author) && !author.ever_linked(&late),
            "the joiner and the author had a link, so the test shows nothing"
        );
        assert!(
            !author.took_rendezvous() && !late.took_rendezvous(),
            "another member bound the rendezvous, so the test shows nothing"
        );
        assert!(
            late.ever_linked(&watch),
            "the log has no link to the observer, so the check of the links sees nothing"
        );

        for member in [late, author, watch] {
            let _ = member.membership.node.leave().await;
        }
        habilis_network_iroh_webrtc_transport::restore_udp_to(&author_ports);
        allow_handover_warn();
    });
}

/// The tracing guard of each test here. It keeps the log, which two tests read to see who bound the
/// rendezvous and who had a link.
fn init_capturing() -> habilis_network_test_tracing::Guard {
    habilis_network_test_tracing::init_capturing("habilis_network=info")
}

/// A handover of the rendezvous: the claim can reach the relay while it still holds the closing
/// endpoint of the holder before, and the relay says so.
fn allow_handover_warn() {
    let same_id = (
        "iroh::socket::transports::relay::actor",
        "Another endpoint connected with the same endpoint id",
    );
    if habilis_network_test_tracing::saw_warn(same_id.0, same_id.1) {
        habilis_network_test_tracing::expect_warn(same_id.0, same_id.1);
    }
}

/// The creator leaves, the observer is the one member that is left and takes the rendezvous, and a
/// joiner finds the mesh through it.
#[test]
#[ignore = "run by cargo task matrix"]
fn a_joiner_finds_the_mesh_that_only_the_observer_holds() {
    let guard = init_capturing();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay, vec![Transport::Udp]).await;
        let watch = Member::join("watch", &alice, MemberRole::Observer).await;
        until("the observer never linked the creator", async || {
            alice.neighbors().await.contains("watch")
        })
        .await;
        let mesh = alice.membership.node.mesh_id().to_string();
        alice
            .membership
            .node
            .leave()
            .await
            .expect("the creator leaves");
        // The joiner comes after the claim of the observer, so that it cannot claim a free
        // rendezvous itself and meet the observer as its holder.
        until("the observer never took the rendezvous", async || {
            watch.took_rendezvous()
        })
        .await;

        let late = Member::join_id("late", mesh, MemberRole::Member).await;
        until("the joiner never met the observer", async || {
            late.roster().await == rows(&[("watch", Some("observer"))])
        })
        .await;

        assert!(
            !late.took_rendezvous(),
            "the joiner bound the rendezvous itself, so the test shows nothing"
        );

        for member in [late, watch] {
            let _ = member.membership.node.leave().await;
        }
        allow_handover_warn();
    });
}
