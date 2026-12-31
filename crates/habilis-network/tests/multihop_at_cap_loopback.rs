//! A node at its cap of direct connections reaches a new peer through a connected peer, and it
//! evicts nobody.
//!
//! Ten native members on a local relay, with the list `udp,webrtc,multihop`. Every member has the
//! minimum cap of 8, so alice holds 8 gossip neighbors and one member is left out of her view. The
//! gossip view is random, so the test reads which 8: the member outside her view is the far one.
//! UDP, `WebRTC` and the relay are cut between alice and the far member, on the application endpoints
//! and on the underlays, and nothing else: the far member keeps its links to the 8 other members,
//! so its own view stays full and it has no reason to ask alice for a slot. A send from alice to
//! the far member has no free unit and no direct path, and the route alice > neighbor > far exists
//! through any neighbor of alice that holds the far member, so the dial must take that route and pin
//! the peer. The test reads the first hop from the snapshot of alice and does not name it before.
//!
//! The far member keeps its other links on purpose: a node with a near-empty view asks for
//! neighbors over the routes it still has, and could enter the view of alice that way, which would
//! void the try.
//!
//! The setup has up to 3 tries. A try is void in two cases. At the formation, when the view of alice
//! stays short of the cap for a minute (`SETTLE_DEADLINE`) with no unit over the ceiling: a view
//! that no full member can fill. And when the far member is a neighbor of alice at the read before
//! the send, while the frames go, or at the read of the snapshot that the asserts use, or when no
//! neighbor of alice holds the far member any more at the first two reads: the view of a node
//! changes during a run. A void try prints the views and leaves all its members, and the next try
//! builds a new mesh. The asserts run in full on the first try that held, and the eviction assert
//! reads the log of that try only, from the time alice settled. Three void tries of either kind, in
//! any mix, fail the test.
//!
//! What the run shows:
//! - both frames arrive, and the neighbors of alice forward cells for them (the sum over all of
//!   them is above 0);
//! - once alice settled, no dial for a member that is no neighbor of hers evicts a connection at
//!   her ceiling;
//! - the snapshot of alice shows dave on the multihop path, pinned, with a first hop that is a
//!   current neighbor of alice and also a neighbor of dave, and 9 connections of the 16 that twice
//!   the cap allows;
//! - alice counts 8 direct units, none over the cap, after the send. A direct dial to dave would
//!   take a ninth unit, and an eviction would take one of her neighbors.
//!
//! What it does not show: that the connection of alice to dave carries no UDP path. The unit tests
//! of the pin set and of the selectors do. This test shows that the node does not dial direct.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod until_known;

use std::time::{Duration, Instant};

use futures_util::future;

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Blocking, Inbound, Inspect, InspectHost, InspectTest, Membership, Messaging, Request,
    Routing,
};
use habilis_network::net;
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::topology::{PathLabel, PeerLink, TopologySnapshot};
use habilis_network::util::js_number::JsUint;
use habilis_network::util::tuning::{self, MIN_MAX_CONNECTIONS, ROUTER_SHUTDOWN_LOADED, Tuning};
use habilis_network_iroh_multihop_transport::MultihopCounters;
use habilis_network_iroh_webrtc_transport::Rung;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// The cap of every member: the minimum. It sets the size of the gossip view of each one, so alice
/// holds a full view when she has this many neighbors, and a mesh needs more members than the cap.
const CAP: usize = MIN_MAX_CONNECTIONS;
/// The joiners. Alice and these 9 make 10 members, one more than the cap plus the creator.
const JOINERS: [&str; 9] = [
    "bob", "carol", "dave", "erin", "frank", "grace", "heidi", "ivan", "judy",
];
/// Long enough for the cuts to take effect, for the gossip view to settle, and for the topology to
/// hold the route.
const STEP_DEADLINE: Duration = Duration::from_mins(3);
/// How long the snapshot may take to show the path of a peer after its first frame.
const LABEL_DEADLINE: Duration = Duration::from_secs(60);
/// The cause that the eviction line carries when a gossip neighbor took the unit.
const NEIGHBOR_CAUSE: &str = "cause=\"a gossip neighbor\"";
/// The line that an eviction at the ceiling logs, on the transport target.
const EVICTION_LINE: &str = "evicting a direct connection at the ceiling";
/// The line that the test logs when alice has settled: its timestamp is in the failure report.
const SETTLED_LINE: &str = "alice settled";
/// How much of the log before and after an eviction the failure report prints, in seconds.
const REPORT_BEFORE: f64 = 2.0;
const REPORT_AFTER: f64 = 0.5;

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

    async fn join(nick: &str, creator: &Self, max_connections: usize) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .mesh(Some(mesh));
        let options = options.max_connections(max_connections);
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

    fn ports(&self) -> Vec<u16> {
        self.membership.node.bound_ports().to_vec()
    }

    fn underlay_id(&self) -> iroh::EndpointId {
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

    async fn forwarded_cells(&self) -> u64 {
        self.membership
            .request(|reply| Request::Routing(Routing::ForwardedCells { reply }))
            .await
            .expect("the loop answers")
    }

    async fn counters(&self) -> MultihopCounters {
        self.membership
            .request(|reply| Request::Routing(Routing::MultihopCounters { reply }))
            .await
            .expect("the loop answers")
    }

    /// The direct units that the ceiling counts, and by how many they are over the cap.
    async fn direct_units(&self) -> (usize, usize) {
        self.membership
            .request(|reply| Request::Routing(Routing::DirectUnits { reply }))
            .await
            .expect("the loop answers")
    }

    /// The endpoint id of this member on the application endpoint.
    async fn endpoint_id(&self) -> iroh::EndpointId {
        self.membership
            .request(|reply| Request::InspectTest(InspectTest::EndpointId { reply }))
            .await
            .expect("the loop answers")
    }

    /// The short endpoint id of this member, as the eviction lines of the transport name it.
    async fn short_id(&self) -> String {
        let id = self
            .membership
            .request(|reply| Request::InspectTest(InspectTest::EndpointId { reply }))
            .await
            .expect("the loop answers");
        id.fmt_short().to_string()
    }

    /// How many dials this member made to the member `peer`, direct or through a route.
    async fn dials_to(&self, peer: &str) -> u64 {
        self.membership
            .request(|reply| {
                Request::InspectTest(InspectTest::DialsTo {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
    }

    /// The selected path of the connection that a directed send to `peer` writes on.
    async fn pooled_path(&self, peer: &str) -> Option<PathLabel> {
        self.membership
            .request(|reply| {
                Request::InspectTest(InspectTest::PooledPath {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
    }

    /// The connections of this member, the cap on them, and the multihop graph.
    async fn snapshot(&self) -> TopologySnapshot {
        self.membership
            .request(|reply| Request::Inspect(Inspect::Topology { reply }))
            .await
            .expect("the loop answers")
    }

    /// Whether this member's topology holds a multihop route to `peer`.
    async fn has_route(&self, peer: &str) -> bool {
        self.membership
            .request(|reply| {
                Request::InspectHost(InspectHost::HasRoute {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .unwrap_or(false)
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

/// The far member and each member of `others` have no direct path left: `WebRTC` refused on both
/// ends, and UDP blocked on both ends, on the application endpoints and on the underlays. The block
/// of a node REPLACES its earlier set, so each node gets one call with every port it must not
/// reach: the far member the union of the ports of all `others`, and each other member the ports
/// of the far member. The test passes alice alone: the far member keeps the rest of its view.
async fn cut_far_from(far: &Member, far_nick: &str, others: &[(&str, &Member)]) {
    let mut far_app_ports: Vec<u16> = Vec::new();
    let mut far_underlay_ports: Vec<u16> = Vec::new();
    for (other_nick, other) in others {
        other.deny_peer(far_nick).await;
        far.deny_peer(other_nick).await;
        far_app_ports.extend(other.ports());
        far_underlay_ports.extend(other.underlay_ports());
        other.block_udp_to(far.ports()).await;
        habilis_network_iroh_webrtc_transport::block_udp_to(
            other.underlay_id(),
            far.underlay_ports(),
        );
    }
    far.block_udp_to(far_app_ports).await;
    habilis_network_iroh_webrtc_transport::block_udp_to(far.underlay_id(), far_underlay_ports);
    far.reselect_underlay().await;
    for (_, other) in others {
        other.reselect_underlay().await;
    }
}

/// The relay too, both ways, on the application endpoints and on the underlays: the pair has no
/// direct path and no relay path. The far member can still enter the view of alice over a route
/// through a neighbor, and then the try is void.
async fn cut_relay_between(first: &Member, second: &Member) {
    for (from, to) in [(first, second), (second, first)] {
        habilis_network_iroh_webrtc_transport::block_rung_to(
            from.endpoint_id().await,
            Rung::Relay,
            to.endpoint_id().await,
            true,
        );
        habilis_network_iroh_webrtc_transport::block_rung_to(
            from.underlay_id(),
            Rung::Relay,
            to.underlay_id(),
            true,
        );
    }
    first.reselect_underlay().await;
    second.reselect_underlay().await;
}

/// What the members counted, for the message of a failure.
async fn counters_of(members: &[(&str, &Member)]) -> String {
    let mut parts: Vec<String> = Vec::new();
    for (nick, member) in members {
        let units = member.direct_units().await;
        let counters = member.counters().await;
        parts.push(format!("{nick} units {units:?} {counters:?}"));
    }
    parts.join("; ")
}

/// The cells that the members forwarded since the start, summed: the neighbors of alice are the
/// hops that a route from her can take.
async fn forwarded_by(members: &[(&str, Member)]) -> u64 {
    let mut total = 0_u64;
    for (_, member) in members {
        total += member.forwarded_cells().await;
    }
    total
}

/// Wait until `from` holds a multihop route to `nick`: a send that finds none dials as it always
/// did, and the test is about the send that finds one.
async fn route_known(from: &Member, nick: &str) -> bool {
    let started = Instant::now();
    while !from.has_route(nick).await {
        if started.elapsed() >= STEP_DEADLINE {
            return false;
        }
        time::sleep(Duration::from_millis(500)).await;
    }
    true
}

/// Send `text` from `from` to `to` each second until `to` reads it, or the deadline ends.
async fn delivered(from: &Member, to: &mut Member, to_nick: &str, text: &str) -> bool {
    let started = Instant::now();
    loop {
        let _ = from.send(to_nick, text).await;
        if to.saw_msg(text) {
            return true;
        }
        if started.elapsed() >= STEP_DEADLINE {
            return false;
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

/// The nicknames of the gossip neighbors in the snapshot, sorted.
fn neighbor_nicks(snapshot: &TopologySnapshot) -> Vec<&str> {
    let neighbors = snapshot.peers.iter().filter(|link| link.neighbor);
    let mut nicks: Vec<&str> = neighbors
        .filter_map(|link| link.nickname.as_deref())
        .collect();
    nicks.sort_unstable();
    nicks
}

/// The neighbors and the units of every member, one entry each. A run that fails or goes void on
/// the view of alice alone cannot tell a full mesh with two members one short from a mesh with a
/// link that only one side holds: the degrees of all members tell them apart.
async fn views_of_all(members: &[(&str, &Member)]) -> String {
    let mut entries: Vec<String> = Vec::new();
    for (nick, member) in members {
        let snapshot = member.snapshot().await;
        let names: Vec<&str> = neighbor_nicks(&snapshot);
        entries.push(format!(
            "{nick}: {} neighbors {names:?} units {} over {}",
            names.len(),
            snapshot.direct_units,
            snapshot.over_ceiling
        ));
    }
    entries.join("; ")
}

/// The nickname of the first hop of the route to `far` in the snapshot of alice, when that hop is a
/// gossip neighbor of alice. The cut takes a moment to age the direct hop between alice and the far
/// member out of the topology, so it is `None` until the route goes through a neighbor.
fn first_hop_nick<'a>(snapshot: &'a TopologySnapshot, far: &str) -> Option<&'a str> {
    let far_link = snapshot
        .peers
        .iter()
        .find(|link| link.nickname.as_deref() == Some(far))?;
    let via = far_link.via.as_deref()?;
    let hop = snapshot
        .peers
        .iter()
        .find(|link| link.endpoint == via && link.neighbor)?;
    hop.nickname.as_deref()
}

/// Whether the snapshot lists `nick` as a pinned peer.
fn is_pinned(snapshot: &TopologySnapshot, nick: &str) -> bool {
    let found = snapshot
        .peers
        .iter()
        .find(|link| link.nickname.as_deref() == Some(nick));
    found.is_some_and(|link| link.pinned)
}

/// Whether the snapshot lists `nick` on the multihop path.
fn is_on_multihop(snapshot: &TopologySnapshot, nick: &str) -> bool {
    let found = snapshot
        .peers
        .iter()
        .find(|link| link.nickname.as_deref() == Some(nick));
    found.is_some_and(|link| link.path == Some(PathLabel::Multihop))
}

/// The snapshot of alice: dave is on the multihop path, pinned, with a current neighbor of alice as
/// the first hop, and the pinned connection counts toward twice the cap and toward no direct unit.
/// Returns the nickname of the first hop.
fn assert_far_is_pinned_through_a_neighbor(snapshot: &TopologySnapshot, far: &str) -> String {
    let found = snapshot
        .peers
        .iter()
        .find(|link| link.nickname.as_deref() == Some(far));
    let dave_link =
        found.unwrap_or_else(|| panic!("the snapshot of alice has no peer {far}: {snapshot:?}"));
    assert_eq!(
        dave_link.path,
        Some(PathLabel::Multihop),
        "dave is on the multihop path: {snapshot:?}"
    );
    assert!(
        dave_link.rtt_ms.is_some(),
        "a multihop path counts what comes back, so it has a round trip: {snapshot:?}"
    );
    assert!(dave_link.pinned, "dave is pinned: {snapshot:?}");
    assert!(
        !dave_link.neighbor,
        "dave is no gossip neighbor of alice: {snapshot:?}"
    );
    let hop = first_hop_nick(snapshot, far)
        .unwrap_or_else(|| panic!("the first hop to dave is a neighbor of alice: {snapshot:?}"));
    let cap = JsUint::saturating_usize(CAP);
    assert_eq!(
        (
            snapshot.max_connections,
            snapshot.direct_units,
            snapshot.over_ceiling
        ),
        (cap, cap, JsUint::from(0)),
        "alice is at its cap and not over it: {snapshot:?}"
    );
    assert_eq!(
        (snapshot.connected_peers, snapshot.connected_cap),
        (
            JsUint::saturating_usize(CAP + 1),
            JsUint::saturating_usize(2 * CAP)
        ),
        "the pinned connection counts toward 2N: {snapshot:?}"
    );
    hop.to_owned()
}

/// How long alice may take to hold a full ceiling. A mesh of ten at a cap of 8 forms in seconds. A view
/// that is still short of the cap after this is stuck, and it stays so: when every member that is
/// not a neighbor of alice holds `CAP` links already, none of them has a slot to give, and gossip
/// asks a full member for no swap. That is how a loaded run ended in 1 of 24 (12 at once): alice at
/// 7, one member at 5, all the others at 8, for the 3 minutes of the step. The try is void then, and
/// the next try forms a new mesh.
const SETTLE_DEADLINE: Duration = Duration::from_mins(1);

/// The members that alice holds a unit of her ceiling for: every listed peer that is neither pinned
/// on a route nor held over as extra. A unit goes to a connection, a gossip neighbor or not, and the
/// gossip view may hold fewer than the cap.
fn unit_nicks(snapshot: &TopologySnapshot) -> Vec<&str> {
    let held = snapshot
        .peers
        .iter()
        .filter(|link| !link.pinned && !link.extra);
    let mut nicks: Vec<&str> = held.filter_map(|link| link.nickname.as_deref()).collect();
    nicks.sort_unstable();
    nicks
}

/// Alice holds a full ceiling: `CAP` gossip neighbors for `CAP` units. The gossip view is random, so
/// the test waits until the same neighbors stay for three reads, and the member of `nicks` that is
/// not one of them is the far one. A view that stays short of the cap for [`SETTLE_DEADLINE`], with
/// no unit over the ceiling and no more units than the cap, is the text of a void try; any other
/// view that does not settle fails the test. The far member comes with the settled unit holders of
/// alice, who are insiders of the eviction assert at the end.
async fn far_member(
    alice: &Member,
    joined: &[(&str, Member)],
    nicks: &[&str],
) -> Result<(String, Vec<String>), String> {
    let started = Instant::now();
    let mut previous: Vec<String> = Vec::new();
    let mut stable = 0_u32;
    loop {
        let snapshot = alice.snapshot().await;
        let names: Vec<&str> = unit_nicks(&snapshot);
        let neighbors: Vec<String> = names.iter().map(|nick| (*nick).to_owned()).collect();
        let settled = snapshot.direct_units == JsUint::saturating_usize(CAP)
            && snapshot.over_ceiling == JsUint::from(0)
            && neighbors.len() == CAP
            && neighbors == previous;
        stable = if settled { stable + 1 } else { 0 };
        if stable >= 3 {
            let far = nicks.iter().find(|nick| !names.contains(nick));
            let far = far.expect("nine joiners and eight unit holders leave one far");
            return Ok(((*far).to_owned(), neighbors));
        }
        if started.elapsed() >= SETTLE_DEADLINE {
            let mut members: Vec<(&str, &Member)> = vec![("alice", alice)];
            members.extend(joined.iter().map(|(nick, member)| (*nick, member)));
            let all_views = views_of_all(&members).await;
            // Only a view that is short of the cap with no unit over the ceiling and no more than
            // the cap in units is the stuck formation. A view at the cap that keeps changing, or a
            // unit over the ceiling, is the fault that this test guards, and it fails.
            let stuck_short = neighbors.len() < CAP
                && snapshot.over_ceiling == JsUint::from(0)
                && snapshot.direct_units <= JsUint::saturating_usize(CAP);
            assert!(
                stuck_short,
                "alice never settled with {CAP} unit holders ({neighbors:?}), units {} over {}. \
                 all members: {all_views}",
                snapshot.direct_units, snapshot.over_ceiling
            );
            return Err(format!(
                "premise void at the formation: alice never settled with {CAP} unit holders \
                 ({neighbors:?}). all members: {all_views}"
            ));
        }
        previous = neighbors;
        time::sleep(Duration::from_millis(500)).await;
    }
}

/// The neighbors of alice that hold `far` in their own view: the members a route from alice to the
/// far member can take as its first hop. Each of them is read from its own snapshot.
async fn holders_of<'a>(
    alice_names: &[&str],
    joined: &'a [(&'a str, Member)],
    far: &str,
) -> Vec<&'a str> {
    let mut holders: Vec<&str> = Vec::new();
    for (nick, member) in joined {
        if !alice_names.contains(nick) {
            continue;
        }
        let view = member.snapshot().await;
        if neighbor_nicks(&view).contains(&far) {
            holders.push(nick);
        }
    }
    holders
}

/// The premise at a read: the far member is no neighbor of alice, and at least one neighbor of alice
/// still holds it. `Err` names the views: the try is void, not failed.
async fn premise_holds(
    alice: &Member,
    joined: &[(&str, Member)],
    far: &str,
    when: &str,
) -> Result<(), String> {
    let alice_view = alice.snapshot().await;
    let alice_names: Vec<&str> = neighbor_nicks(&alice_view);
    let holders = holders_of(&alice_names, joined, far).await;
    if !alice_names.contains(&far) && !holders.is_empty() {
        return Ok(());
    }
    Err(format!(
        "premise void {when}: {far} must be no neighbor of alice and a neighbor of one of her \
         neighbors. alice: {alice_names:?}; neighbors of alice that hold {far}: {holders:?}"
    ))
}

/// The most tries of the setup. A try is void only when the premise read finds the far member in
/// the view of alice: the view of a node changes during a run, and a member that a hub reaches
/// can be taken into it. A void try ends its members and the next try builds a new mesh.
const TRIES: u32 = 3;

/// Every member of a try leaves.
async fn end_try(alice: Member, far: Member, joined: Vec<(&str, Member)>) {
    let mut everyone: Vec<Member> = vec![alice, far];
    everyone.extend(joined.into_iter().map(|(_, member)| member));
    // Together: each leave has its own bound, and one after the other the bounds add up.
    future::join_all(
        everyone
            .into_iter()
            .map(|member| member.membership.node.leave()),
    )
    .await;
}

/// The end of a try that never settled: nobody is far, hub or cut yet, so everyone leaves as they are.
async fn end_formation(alice: Member, joined: Vec<(&str, Member)>) {
    let mut everyone: Vec<Member> = vec![alice];
    everyone.extend(joined.into_iter().map(|(_, member)| member));
    // Together: each leave has its own bound, and one after the other the bounds add up.
    future::join_all(
        everyone
            .into_iter()
            .map(|member| member.membership.node.leave()),
    )
    .await;
}

/// A void try: the text of the premise read and the views of all ten members, read before the
/// members leave.
async fn end_void_try(
    alice: Member,
    far: (&str, Member),
    joined: Vec<(&str, Member)>,
    views: String,
) -> String {
    let mut members: Vec<(&str, &Member)> = vec![("alice", &alice), (far.0, &far.1)];
    members.extend(joined.iter().map(|(nick, member)| (*nick, member)));
    let all_views = views_of_all(&members).await;
    end_try(alice, far.1, joined).await;
    format!("{views}. all members: {all_views}")
}

/// The short ids of the members that are no neighbor of alice. A neighbor at either read, when her
/// view settled (`settled`) or at the final snapshot (`current`), is an insider: a peer that took
/// a unit as a neighbor and left her view before the snapshot is no outsider.
async fn outsiders_of(
    members: &[(&str, &Member)],
    settled: &[String],
    current: &[&str],
) -> Vec<String> {
    let mut outsiders: Vec<String> = Vec::new();
    for (nick, member) in members {
        let insider = current.contains(nick) || settled.iter().any(|name| name == nick);
        if !insider {
            outsiders.push(member.short_id().await);
        }
    }
    outsiders
}

/// Once alice settled, no dial for a member that is no neighbor of hers took a unit at her ceiling.
/// `mark` is the length of `captured` when she settled, and only the log after it is judged: while
/// the mesh forms, alice evicts as designed, and a connection that registers before the gossip link
/// of its peer carries the cause of a connection, for a member that may leave her view before she
/// settles and so count as an outsider.
///
/// After the mark, a new gossip neighbor takes the unit of a cached peer: that is the design, and the
/// ceiling takes it for whatever registers first, the gossip link or a `WebRTC` session or a
/// connection to the same peer, so such an eviction can carry the cause of a session (`outsiders` is
/// the short ids of the members that are no neighbor of alice). An eviction that a connection or a
/// session of an outsider caused is a dial that took a unit at the cap. Only alice (`alice_id`, her
/// short id) is bound by the rule: a joiner that sends to a peer with no route dials direct and
/// evicts, as a send always did.
fn assert_no_dial_evicted(
    alice_id: &str,
    captured: &str,
    mark: usize,
    settled_neighbors: &[String],
    outsiders: &[String],
) {
    let judged = &captured[mark..];
    // Each eviction line names the victim and the newcomers that took the units.
    let eviction_lines = judged.lines().filter(|line| line.contains(EVICTION_LINE));
    for line in eviction_lines {
        assert!(
            line.contains("victim=") && line.contains("newcomers="),
            "an eviction line names the victim and the newcomers: {line}"
        );
    }
    let alice_local = format!("local={alice_id}");
    let by_outsider = |line: &str| {
        let after_key = line.split("newcomers=").nth(1).unwrap_or_default();
        let newcomers = after_key.split_whitespace().next().unwrap_or_default();
        newcomers
            .split(',')
            .any(|newcomer| outsiders.iter().any(|outsider| outsider == newcomer))
    };
    let evictions = judged.lines().filter(|line| line.contains(EVICTION_LINE));
    let by_dial: Vec<&str> = evictions
        .filter(|line| {
            line.contains(&alice_local) && !line.contains(NEIGHBOR_CAUSE) && by_outsider(line)
        })
        .collect();
    let settled_at = judged.lines().find(|line| line.contains(SETTLED_LINE));
    assert!(
        by_dial.is_empty(),
        "a dial evicted a direct connection at its ceiling: {}\n\
         settled neighbors: {settled_neighbors:?}; outsiders: {outsiders:?}; {}\n\
         the transport log around it:\n{}",
        by_dial.join("\n"),
        settled_at.unwrap_or("the time alice settled is not in the log"),
        transport_lines_around(captured, &by_dial)
    );
}

/// The transport lines of `captured` from `REPORT_BEFORE` before an eviction to `REPORT_AFTER`
/// after it.
fn transport_lines_around(captured: &str, evictions: &[&str]) -> String {
    let times: Vec<f64> = evictions
        .iter()
        .filter_map(|line| seconds_of_day(line))
        .collect();
    let near = |line: &&str| {
        let Some(at) = seconds_of_day(line) else {
            return false;
        };
        times.iter().any(|eviction| {
            // The difference of two times of day, also over midnight.
            let after = (at - eviction + 43_200.0).rem_euclid(86_400.0) - 43_200.0;
            (-REPORT_BEFORE..=REPORT_AFTER).contains(&after)
        })
    };
    let transport = captured
        .lines()
        .filter(|line| line.contains("habilis_network::transport"));
    let lines: Vec<&str> = transport.filter(near).collect();
    lines.join("\n")
}

/// The time of day in the timestamp that opens a captured log line, in seconds.
fn seconds_of_day(line: &str) -> Option<f64> {
    let stamp = line.split_whitespace().next()?;
    let clock = stamp.split_once('T')?.1.strip_suffix('Z')?;
    let mut seconds = 0.0;
    for part in clock.split(':') {
        let value: f64 = part.parse().ok()?;
        seconds = seconds * 60.0 + value;
    }
    Some(seconds)
}

/// An eviction line of alice (`local=a1`) for the newcomer `e5`.
fn eviction_line(cause: &str) -> String {
    format!(
        "2026-01-01T00:00:00.000000Z  INFO habilis_network::transport: {EVICTION_LINE} \
         victim=b2 newcomers=e5 local=a1 cause=\"{cause}\""
    )
}

#[test]
#[should_panic(expected = "a dial evicted a direct connection at its ceiling")]
fn an_eviction_for_an_outsider_by_a_connection_is_red() {
    let log = eviction_line("a connection");
    assert_no_dial_evicted("a1", &log, 0, &[], &["e5".to_owned()]);
}

#[test]
fn an_eviction_for_an_outsider_by_a_gossip_neighbor_is_green() {
    let log = eviction_line("a gossip neighbor");
    assert_no_dial_evicted("a1", &log, 0, &[], &["e5".to_owned()]);
}

#[test]
fn an_eviction_for_an_insider_by_a_connection_is_green() {
    let log = eviction_line("a connection");
    assert_no_dial_evicted("a1", &log, 0, &[], &["f6".to_owned()]);
}

/// The snapshot of alice once it shows the far member pinned on the multihop path through a neighbor,
/// or after the label deadline, or at once when the far member is a neighbor of alice.
async fn snapshot_with_the_pin(alice: &Member, far_nick: &str) -> TopologySnapshot {
    // The path of a peer reaches the snapshot when its path watcher reports it, a moment after
    // the first frame arrives.
    // A frame that goes while alice holds no connection to dave dials through a neighbor and pins dave,
    // so the frames go on until the snapshot shows the pin.
    let label_since = Instant::now();
    let mut snapshot = alice.snapshot().await;
    let mut nudge = 0_u32;
    while !(is_on_multihop(&snapshot, far_nick)
        && is_pinned(&snapshot, far_nick)
        && first_hop_nick(&snapshot, far_nick).is_some())
        && label_since.elapsed() < LABEL_DEADLINE
        && !neighbor_nicks(&snapshot).contains(&far_nick)
    {
        nudge += 1;
        let text = format!("alice nudges dave {nudge}");
        let _ = alice.send(far_nick, &text).await;
        time::sleep(Duration::from_millis(500)).await;
        snapshot = alice.snapshot().await;
    }
    snapshot
}

/// Logs that alice settled and returns the length of the captured log before that line. The eviction
/// assert judges the log from there: the formation before it is free to evict, and the log of an
/// earlier void try belongs to a mesh that was thrown away.
fn mark_settled() -> usize {
    let mark = habilis_network_test_tracing::captured_logs().len();
    tracing::info!("{SETTLED_LINE}");
    mark
}

/// One try of the setup and, when the premise held at both reads, all the asserts.
async fn run_try(relay: &RelayUrl) -> Result<(), String> {
    let list = vec![Transport::Udp, Transport::WebRtc, Transport::Multihop];
    let mut alice = Member::create("alice", relay, list, CAP).await;
    let mut joined: Vec<(&str, Member)> = Vec::new();
    for nick in JOINERS {
        joined.push((nick, Member::join(nick, &alice, CAP).await));
    }
    let mut everyone: Vec<&Member> = vec![&alice];
    everyone.extend(joined.iter().map(|(_, member)| member));
    assert!(
        rosters_hold(&everyone, JOINERS.len(), Duration::from_mins(1)).await,
        "the ten members never formed a mesh"
    );
    let nicks: Vec<&str> = joined.iter().map(|(nick, _)| *nick).collect();
    let (far_nick, settled_neighbors): (String, Vec<String>) =
        match far_member(&alice, &joined, &nicks).await {
            Ok(found) => found,
            Err(views) => {
                end_formation(alice, joined).await;
                return Err(views);
            }
        };
    let mark = mark_settled();
    let far_nick: &str = &far_nick;
    let position = joined
        .iter()
        .position(|(nick, _)| *nick == far_nick)
        .expect("the far member joined");
    let (_, mut dave) = joined.remove(position);

    // The far member loses alice only: its other links stay, so its view stays full and it asks
    // nobody for a slot. The way from alice to it is alice > a neighbor that holds it > far.
    let alice_only: Vec<(&str, &Member)> = vec![("alice", &alice)];
    cut_far_from(&dave, far_nick, &alice_only).await;
    cut_relay_between(&alice, &dave).await;

    // The first frame goes while no route may be known yet: a send that finds no route
    // dials as it always did, and the test waits for a route before it counts.
    if let Err(views) = premise_holds(&alice, &joined, far_nick, "at the send").await {
        return Err(end_void_try(alice, (far_nick, dave), joined, views).await);
    }
    assert!(
        route_known(&alice, far_nick).await,
        "alice never learned a route to dave: {}",
        counters_of(&[("alice", &alice), (far_nick, &dave)]).await
    );
    assert!(
        delivered(&alice, &mut dave, far_nick, "to dave through a neighbor").await,
        "the frame of alice never reached dave: {}",
        counters_of(&[("alice", &alice), (far_nick, &dave)]).await
    );
    let after_send = alice.direct_units().await;
    assert_eq!(
        after_send,
        (CAP, 0),
        "alice took a unit or evicted a peer for dave: {}",
        counters_of(&[("alice", &alice), (far_nick, &dave)]).await
    );

    // Both ways. The cut takes a moment to remove a direct hop between alice and dave, and
    // until it does a frame goes the short way. Frames go on until a neighbor of alice has
    // forwarded cells for them.
    let before = forwarded_by(&joined).await;
    let forwarding_since = Instant::now();
    let mut round = 0_u32;
    while forwarded_by(&joined).await == before {
        // The far member in the view of alice sends the frames the short way: the same event as
        // before the send, so the try is void and not failed after the step limit.
        if let Err(views) = premise_holds(&alice, &joined, far_nick, "while the frames go").await {
            return Err(end_void_try(alice, (far_nick, dave), joined, views).await);
        }
        assert!(
            forwarding_since.elapsed() < STEP_DEADLINE,
            "no neighbor of alice forwarded a cell for the frames of alice and dave: {}",
            counters_of(&[("alice", &alice), (far_nick, &dave)]).await
        );
        round += 1;
        let reply = format!("dave answers alice {round}");
        assert!(
            delivered(&dave, &mut alice, "alice", &reply).await,
            "the answer of dave never reached alice: {}",
            counters_of(&[("alice", &alice), (far_nick, &dave)]).await
        );
        let text = format!("alice to dave {round}");
        assert!(
            delivered(&alice, &mut dave, far_nick, &text).await,
            "the frame of alice never reached dave: {}",
            counters_of(&[("alice", &alice), (far_nick, &dave)]).await
        );
        time::sleep(Duration::from_secs(1)).await;
    }
    let forwarded = forwarded_by(&joined).await - before;
    assert!(forwarded > 0, "the neighbors of alice forwarded no cell");
    let after_answer = alice.direct_units().await;
    assert_eq!(
        after_answer,
        (CAP, 0),
        "the answer of dave changed the units of alice: {}",
        counters_of(&[("alice", &alice), (far_nick, &dave)]).await
    );

    let snapshot = snapshot_with_the_pin(&alice, far_nick).await;
    // The second premise read is the snapshot that the asserts read: a far member that the
    // view of alice took in during the run makes the try void.
    let alice_names: Vec<&str> = neighbor_nicks(&snapshot);
    if alice_names.contains(&far_nick) {
        let views = format!(
            "premise void at the arrival: {far_nick} is a neighbor of alice. alice: {alice_names:?}"
        );
        return Err(end_void_try(alice, (far_nick, dave), joined, views).await);
    }
    let hop = assert_far_is_pinned_through_a_neighbor(&snapshot, far_nick);
    // The first hop is a neighbor of alice, and the far member holds it in its own view too.
    let far_view = dave.snapshot().await;
    assert!(
        neighbor_nicks(&far_view).contains(&hop.as_str()),
        "the first hop {hop} is no neighbor of {far_nick}: {far_view:?}"
    );
    assert!(
        alice.dials_to(far_nick).await >= 1,
        "a pinned connection is the result of a dial of alice, and the pool counts it"
    );

    let captured = habilis_network_test_tracing::captured_logs();
    let mut members: Vec<(&str, &Member)> = vec![(far_nick, &dave)];
    members.extend(joined.iter().map(|(nick, member)| (*nick, member)));
    let outsiders = outsiders_of(&members, &settled_neighbors, &alice_names).await;
    assert_no_dial_evicted(
        &alice.short_id().await,
        &captured,
        mark,
        &settled_neighbors,
        &outsiders,
    );

    check_the_report_then_end(alice, (far_nick, dave), joined).await;
    Ok(())
}

/// The last check of a try that passed, and then its end.
async fn check_the_report_then_end(
    mut alice: Member,
    (far_nick, mut dave): (&str, Member),
    joined: Vec<(&str, Member)>,
) {
    assert_report_follows_the_wire(&mut alice, &mut dave, far_nick).await;
    end_try(alice, dave, joined).await;
}

/// Dave holds a connection that he opened to alice, so once the direct path is back the selector of
/// alice is not held to multihop: her pinned connection sends on UDP, and her snapshot says so.
async fn assert_report_follows_the_wire(alice: &mut Member, dave: &mut Member, far_nick: &str) {
    alice.block_udp_to(Vec::new()).await;
    dave.block_udp_to(Vec::new()).await;
    let since = Instant::now();
    let mut round = 0_u32;
    loop {
        round += 1;
        let to_alice = format!("dave on a direct path {round}");
        assert!(
            delivered(dave, alice, "alice", &to_alice).await,
            "the frame of dave never reached alice"
        );
        let to_dave = format!("alice on a direct path {round}");
        assert!(
            delivered(alice, dave, far_nick, &to_dave).await,
            "the frame of alice never reached dave"
        );
        let wire = alice.pooled_path(far_nick).await;
        let snapshot = alice.snapshot().await;
        let link: &PeerLink = snapshot
            .peers
            .iter()
            .find(|link| link.nickname.as_deref() == Some(far_nick))
            .expect("alice lists dave");
        if wire == Some(PathLabel::Udp) && link.pinned && link.path == wire {
            assert_eq!(link.via, None, "a UDP path has no first hop: {link:?}");
            return;
        }
        assert!(
            since.elapsed() < STEP_DEADLINE,
            "the pinned connection of alice writes on {wire:?}, and her snapshot reads {link:?}"
        );
        time::sleep(Duration::from_secs(1)).await;
    }
}

/// The closes that ended past the 8 s production bound, from the lifecycle INFO line of
/// `OwnedEndpoints::close`: printed at the end of the test, so a close that has slowed from 8 s to
/// 60 s shows in the output of a failing run or of a run with `--nocapture`, even though the longer
/// bound of the test lets it pass.
fn report_slow_closes() {
    let logs = habilis_network_test_tracing::captured_logs();
    let slow: Vec<&str> = logs
        .lines()
        .filter(|line| line.contains("past the production bound"))
        .collect();
    println!("closes past the production bound: {}", slow.len());
    for line in slow {
        println!("{line}");
    }
}

#[test]
fn a_node_at_its_cap_reaches_a_new_peer_through_a_connected_one_and_evicts_nobody() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network::transport=info,habilis_network::lifecycle=info,multihop_at_cap_loopback=info",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        // The ten members of a try leave together, and on a loaded host the close of an endpoint
        // outlasts the 8 s of a leave (6 of 48 runs, 12 at once): see `ROUTER_SHUTDOWN_LOADED`.
        tuning::init(Tuning::default().router_shutdown(ROUTER_SHUTDOWN_LOADED));
        let (relay, _server) = net::test_relay::spawn_plain().await.expect("local relay");
        let mut voids: Vec<String> = Vec::new();
        for attempt in 1..=TRIES {
            match run_try(&relay).await {
                Ok(()) => {
                    println!("TRIES this run needed: {attempt}");
                    report_slow_closes();
                    return;
                }
                Err(views) => {
                    println!("TRY {attempt} void: {views}");
                    voids.push(views);
                }
            }
        }
        report_slow_closes();
        panic!("premise void in {TRIES} tries: {voids:?}");
    });
}
