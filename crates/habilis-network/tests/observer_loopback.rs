//! An observer beside three members on a local relay. The members see it as an observer, it reads
//! what they write, it writes nothing, a write that it forces out is dropped, no route goes through
//! it, and no member loses a link when it connects to each of them. The test is `#[ignore]`: it
//! stands up real members, so it runs alone, in `cargo task matrix` (or `cargo test --features
//! iroh-test-utils --test observer_loopback -- --include-ignored --test-threads=1`).

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use habilis_network::embed::TopologySnapshot;
use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Inspect, InspectTest, MemberRole, Membership, Messaging, MessagingTest, Request,
};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::{Channel, Lookup, MessageBody, Nickname, Transport};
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

    async fn create(nick: &str, relay: &RelayUrl) -> Self {
        let base: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let paths: membership::JoinOptions = base
            .transport(vec![Transport::Udp, Transport::Multihop])
            .relay_urls(vec![relay.to_string()]);
        Self::open(&paths).await
    }

    async fn join(nick: &str, creator: &Self, role: MemberRole) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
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

    /// Whether the graph of this member has vectors, and no edge from or to `endpoint`.
    async fn has_no_edge_of(&self, endpoint: &str) -> bool {
        let snapshot: TopologySnapshot = self.snapshot().await;
        let graph = snapshot.graph.expect("a member has a graph");
        let clear = graph
            .edges
            .iter()
            .all(|edge| edge.from != endpoint && edge.to != endpoint);
        !graph.edges.is_empty() && clear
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

/// Every member keeps its links to the other two, and no route goes through the observer.
async fn no_link_is_lost_and_no_route_passes(watch: &Member, members: [&Member; 3]) {
    let observer: String = watch.endpoint().await;
    let [alice, bob, carol] = members;
    for (member, others) in [
        (alice, ["bob", "carol"]),
        (bob, ["alice", "carol"]),
        (carol, ["alice", "bob"]),
    ] {
        // A vector of before the member knew the observer leaves with the next one.
        until("a member kept an edge of the observer", async || {
            member.has_no_edge_of(&observer).await
        })
        .await;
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
        assert!(
            snapshot
                .peers
                .iter()
                .all(|peer| peer.via.as_deref() != Some(observer.as_str())),
            "a route goes through the observer: {snapshot:?}"
        );
    }
}

/// The graph of the observer has each edge between the members, both ways, and none of its own.
async fn observer_reads_the_graph(watch: &Member, members: [&Member; 3]) {
    let observer: String = watch.endpoint().await;
    let mut ids: Vec<String> = Vec::new();
    for member in members {
        ids.push(member.endpoint().await);
    }
    until(
        "the observer never held every edge of the members",
        async || {
            let snapshot: TopologySnapshot = watch.snapshot().await;
            let Some(graph) = snapshot.graph else {
                return false;
            };
            let edges: BTreeSet<(String, String)> = graph
                .edges
                .into_iter()
                .map(|edge| (edge.from, edge.to))
                .collect();
            pairs(&ids).all(|pair| edges.contains(&pair))
                && edges.iter().all(|(from, _)| *from != observer)
        },
    )
    .await;
}

/// Each ordered pair of two other ids.
fn pairs(ids: &[String]) -> impl Iterator<Item = (String, String)> + '_ {
    ids.iter().flat_map(move |from| {
        let others = ids.iter().filter(move |to| *to != from);
        others.map(move |to| (from.clone(), to.clone()))
    })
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
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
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
        no_link_is_lost_and_no_route_passes(&watch, [&alice, &bob, &carol]).await;
        reads_how_it_reaches_each_member(&watch).await;
        observer_reads_the_graph(&watch, [&alice, &bob, &carol]).await;

        for member in [watch, alice, bob, carol] {
            let _ = member.membership.node.leave().await;
        }
    });
}
