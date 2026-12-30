use std::collections::BTreeSet;

use iroh::EndpointId;
use serde::Serialize;

use crate::util::js_number::JsUint;

#[cfg(feature = "multihop")]
use habilis_network_iroh_multihop_transport::{AppId, TopologyView};

#[cfg(feature = "multihop")]
use super::TopologyLink;
use super::{PathFacts, PathLabel, PeerLink, TopologyGraph};
use crate::daemon::state::EventLoopState;
use crate::transport::LedgerView;
use crate::transport::probe::PathKind;

/// The connections of a node, the cap on them, and the multihop link-state graph, read at one
/// instant.
///
/// ```no_run
/// use habilis_network::embed::EventLoopState;
///
/// # fn demo(state: &EventLoopState) -> u64 {
/// state.topology_snapshot().direct_units.get()
/// # }
/// ```
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct TopologySnapshot {
    /// The endpoint id of this node, in hex, or `None` while the admission table does not know it.
    pub self_id: Option<String>,
    /// The cap on the direct connections of the node.
    pub max_connections: JsUint,
    /// The units of the ceiling now: a gossip neighbor, a session and a connection to one peer
    /// are one unit.
    pub direct_units: JsUint,
    /// How many units the count is over the ceiling by.
    pub over_ceiling: JsUint,
    /// The peers that the node holds a connection, a session or a gossip link to, units and extras
    /// together.
    pub connected_peers: JsUint,
    /// The cap on the connected peers in all.
    pub connected_cap: JsUint,
    /// Every peer that the node holds a connection, a session or a gossip link to.
    pub peers: Vec<PeerLink>,
    /// The multihop link-state graph, or `None` when multihop is off.
    pub graph: Option<TopologyGraph>,
}

impl EventLoopState {
    /// The selected path of `peer` across its live connections, as the engine routes on it
    /// (`best_kind` of the selected paths, or [`PathLabel::Multihop`] when pinned). Falls back to
    /// the last watched path kind when no connection is tracked, or [`PathLabel::Unknown`] when
    /// there is no reading.
    #[must_use]
    pub fn peer_path(&self, peer: EndpointId) -> PathLabel {
        if self.webrtc_admission.is_pinned(peer) {
            return PathLabel::Multihop;
        }
        let selected: Option<PathKind> = self.webrtc_admission.selected_kind(peer);
        let watched: Option<PathKind> = self.path_kinds.get(&peer).copied();
        let kind: PathKind = selected.or(watched).unwrap_or(PathKind::None);
        PathLabel::from(kind)
    }

    /// The connections of this node, read at one instant.
    #[must_use]
    pub fn topology_snapshot(&self) -> TopologySnapshot {
        let ledger: LedgerView = self.webrtc_admission.ledger();
        let mut ids: BTreeSet<EndpointId> = BTreeSet::new();
        ids.extend(&ledger.quic_peers);
        ids.extend(&ledger.session_peers);
        ids.extend(&self.linked_endpoints);
        let peers: Vec<PeerLink> = ids
            .into_iter()
            .map(|id| self.peer_link(id, &ledger))
            .collect();
        let self_id: Option<String> = ledger.local.map(|id| id.to_string());
        TopologySnapshot {
            self_id,
            max_connections: JsUint::saturating_usize(ledger.cap),
            direct_units: JsUint::saturating_usize(ledger.units),
            over_ceiling: JsUint::saturating_usize(ledger.over_ceiling),
            connected_peers: JsUint::saturating_usize(ledger.connections),
            connected_cap: JsUint::saturating_usize(ledger.total_cap),
            peers,
            graph: self.graph(ledger.local),
        }
    }

    fn peer_link(&self, peer: EndpointId, ledger: &LedgerView) -> PeerLink {
        // A pinned peer takes multihop paths only, and a pair may have no path watcher to report one.
        let reported: PathKind = self
            .path_kinds
            .get(&peer)
            .copied()
            .unwrap_or(PathKind::None);
        let kind: PathKind = if ledger.pinned.contains(&peer) {
            PathKind::Multihop
        } else {
            reported
        };
        let via: Option<String> = if kind == PathKind::Multihop {
            self.first_hop(peer)
        } else {
            None
        };
        let neighbor: bool = self.linked_endpoints.contains(&peer);
        let facts = PathFacts::of(&self.webrtc_admission.open_paths(peer));
        let rtt_ms: Option<JsUint> = facts.rtt.map(|rtt| {
            JsUint::saturating(u64::try_from(rtt.as_micros().div_ceil(1_000)).unwrap_or(u64::MAX))
        });
        let key = self.proven_endpoints.trusted_signer(peer);
        let nickname: Option<String> = self.nickname_of_endpoint(peer);
        let pinned: bool = ledger.pinned.contains(&peer);
        let extra: bool = ledger.extras.contains(&peer);
        PeerLink {
            key,
            paths: facts.kinds,
            rtt_ms,
            endpoint: peer.to_string(),
            nickname,
            path: PathLabel::from(kind),
            via,
            neighbor,
            pinned,
            extra,
        }
    }

    /// The nickname that the roster gave the endpoint `peer`, when it did.
    fn nickname_of_endpoint(&self, peer: EndpointId) -> Option<String> {
        for (nickname, address) in &self.peer_endpoints {
            if address.id == peer {
                return Some(nickname.to_string());
            }
        }
        None
    }

    /// The next hop that this node picks now for a cell to `peer`, in hex. It is where a send would
    /// go first, not a reading of the path in use. Without multihop there is none.
    fn first_hop(&self, peer: EndpointId) -> Option<String> {
        #[cfg(feature = "multihop")]
        {
            let next = self.multihop()?.next_hop_of(AppId::new(peer))?;
            Some(next.get().to_string())
        }
        #[cfg(not(feature = "multihop"))]
        {
            let _ = (self, peer);
            None
        }
    }

    /// The multihop link-state graph of this node, or of the table that an observer keeps.
    /// Without multihop there is none.
    fn graph(&self, local: Option<EndpointId>) -> Option<TopologyGraph> {
        #[cfg(feature = "multihop")]
        {
            let Some(handle) = self.multihop() else {
                return self.observed_graph(local?);
            };
            let view: TopologyView = handle.topology_view();
            let counters = handle.counters();
            Some(TopologyGraph {
                edges: graph_edges(&view),
                self_id: view.self_id,
                turned_back: JsUint::saturating(counters.turned_back),
                no_next_hop: JsUint::saturating(counters.no_next_hop),
                hop_limit: JsUint::saturating(counters.hop_limit),
                stuck: handle.stuck_hops().map(|hop| hop.to_string()).collect(),
            })
        }
        #[cfg(not(feature = "multihop"))]
        {
            let _ = (self, local);
            None
        }
    }

    /// The graph of an observer: it forwards nothing, so it has no counter and no stuck hop.
    #[cfg(feature = "multihop")]
    fn observed_graph(&self, local: EndpointId) -> Option<TopologyGraph> {
        let view: TopologyView = self.observed_links.as_ref()?.view(AppId::new(local));
        Some(TopologyGraph {
            edges: graph_edges(&view),
            self_id: view.self_id,
            turned_back: JsUint::saturating(0),
            no_next_hop: JsUint::saturating(0),
            hop_limit: JsUint::saturating(0),
            stuck: Vec::new(),
        })
    }
}

#[cfg(feature = "multihop")]
fn graph_edges(view: &TopologyView) -> Vec<TopologyLink> {
    view.edges
        .iter()
        .map(|edge| TopologyLink {
            from: edge.from.clone(),
            to: edge.to.clone(),
            metric: edge.metric,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use iroh::EndpointAddr;

    use crate::testing::{endpoint_id, fresh_state, nick};
    use crate::topology::{PathLabel, PeerLink};
    use crate::transport::probe::PathKind;
    use crate::util::js_number::JsUint;
    use crate::util::tuning::MAX_CONNECTIONS;
    #[cfg(feature = "multihop")]
    use habilis_network_iroh_multihop_transport::{
        AppId, HandleConfig, MultihopHandle, underlay_secret,
    };
    #[cfg(feature = "multihop")]
    use iroh::endpoint::presets;
    #[cfg(feature = "multihop")]
    use iroh::{Endpoint, SecretKey};

    /// The counts of the snapshot and the counters of its graph go to `JavaScript` as plain numbers: above the largest exact
    /// integer they read as it.
    #[test]
    fn the_counts_above_the_largest_javascript_integer_serialize_as_the_bound() {
        use crate::protocol::js_number::MAX_SAFE_INTEGER;
        use crate::topology::{TopologyGraph, TopologySnapshot};

        let snapshot = TopologySnapshot {
            self_id: None,
            max_connections: JsUint::saturating_usize(usize::MAX),
            direct_units: JsUint::saturating_usize(usize::MAX),
            over_ceiling: JsUint::saturating_usize(usize::MAX),
            connected_peers: JsUint::saturating_usize(usize::MAX),
            connected_cap: JsUint::saturating_usize(usize::MAX),
            peers: Vec::new(),
            graph: Some(TopologyGraph {
                self_id: "aa".to_owned(),
                edges: Vec::new(),
                turned_back: JsUint::saturating(u64::MAX),
                no_next_hop: JsUint::saturating(u64::MAX),
                hop_limit: JsUint::saturating(u64::MAX),
                stuck: Vec::new(),
            }),
        };

        let json = serde_json::to_value(&snapshot).expect("a snapshot serializes");

        for field in [
            "max_connections",
            "direct_units",
            "over_ceiling",
            "connected_peers",
            "connected_cap",
        ] {
            assert_eq!(
                json[field],
                serde_json::json!(MAX_SAFE_INTEGER),
                "{field} saturates at the bound"
            );
        }
        for field in ["turned_back", "no_next_hop", "hop_limit"] {
            assert_eq!(
                json["graph"][field],
                serde_json::json!(MAX_SAFE_INTEGER),
                "{field} saturates at the bound"
            );
        }
    }

    /// The graph of the snapshot carries the three counters of the cells that the node dropped because its table
    /// and the tables around it do not agree, so that an operator reads them where the graph is read.
    #[cfg(feature = "multihop")]
    #[test]
    fn the_graph_of_the_snapshot_carries_the_counters_of_the_drops_of_a_next_hop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let secret = SecretKey::generate();
            let underlay: Endpoint = Endpoint::builder(presets::Minimal)
                .secret_key(underlay_secret(&secret))
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind an underlay");
            let handle =
                MultihopHandle::new(&secret, underlay, HandleConfig::default()).expect("a handle");
            let mut state = fresh_state();
            state.multihop = Some(handle.clone());

            let graph = state.topology_snapshot().graph.expect("multihop is on");
            let json: serde_json::Value = serde_json::to_value(&graph).expect("serializes");

            assert_eq!(
                (
                    graph.turned_back.get(),
                    graph.no_next_hop.get(),
                    graph.hop_limit.get()
                ),
                (0, 0, 0),
                "a node that dropped nothing"
            );
            let stranger = AppId::new(SecretKey::generate().public());
            assert!(
                !handle.originate_for_test(stranger, vec![1]),
                "no neighbor reaches a node that no vector names"
            );
            let moved = state.topology_snapshot().graph.expect("multihop is on");
            assert_eq!(
                (
                    moved.turned_back.get(),
                    moved.no_next_hop.get(),
                    moved.hop_limit.get()
                ),
                (0, 1, 0),
                "the one cell with no next hop is counted as no_next_hop in the snapshot"
            );
            for name in ["turned_back", "no_next_hop", "hop_limit"] {
                assert!(
                    json.get(name).is_some_and(serde_json::Value::is_u64),
                    "the field {name} is in the JSON of the graph"
                );
            }
            handle.close().await;
        });
    }

    /// A peer with a session and a peer with a gossip link are two peers and two units, each with
    /// the path, the nickname and the neighbor flag that the engine holds for it.
    #[test]
    fn a_session_and_a_gossip_link_are_two_peers_and_two_units() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (bob, carol) = (endpoint_id(1), endpoint_id(2));
        state.webrtc_admission.note_success(bob);
        state.link(carol);
        state.path_kinds.insert(bob, PathKind::WebRtc);
        state.path_kinds.insert(carol, PathKind::Ip);
        state.note_peer_endpoint(nick("bob"), EndpointAddr::new(bob));

        let snapshot = state.topology_snapshot();

        assert_eq!(snapshot.peers.len(), 2, "two peers: {snapshot:?}");
        assert_eq!(
            snapshot.direct_units,
            JsUint::from(2),
            "two units: {snapshot:?}"
        );
        assert_eq!(
            snapshot.max_connections,
            JsUint::saturating_usize(MAX_CONNECTIONS),
            "the cap is the default"
        );
        assert_eq!(
            snapshot.connected_cap,
            JsUint::saturating_usize(2 * MAX_CONNECTIONS),
            "the total cap is twice the cap"
        );
        assert!(snapshot.graph.is_none(), "multihop is off in this state");
        let bob_link: &PeerLink = snapshot
            .peers
            .iter()
            .find(|peer| peer.endpoint == bob.to_string())
            .expect("bob is a peer");
        assert_eq!(bob_link.path, PathLabel::Webrtc, "bob is on a session");
        assert_eq!(bob_link.nickname.as_deref(), Some("bob"), "bob is named");
        assert!(!bob_link.neighbor, "bob has no gossip link");
        let carol_link: &PeerLink = snapshot
            .peers
            .iter()
            .find(|peer| peer.endpoint == carol.to_string())
            .expect("carol is a peer");
        assert_eq!(carol_link.path, PathLabel::Ip, "carol is on an ip path");
        assert!(carol_link.neighbor, "carol is a gossip neighbor");
        assert!(carol_link.nickname.is_none(), "carol has no nickname yet");
        assert!(carol_link.via.is_none(), "an ip path has no first hop");
        assert!(!carol_link.pinned, "carol is not pinned");
        assert!(!carol_link.extra, "carol holds a unit");
    }

    /// A session that no unit could take is an extra: it counts toward the total cap and not
    /// toward the units, and the snapshot flags that peer alone.
    #[test]
    fn a_session_above_a_full_ceiling_is_flagged_as_an_extra() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        for seed in 1..=u8::try_from(MAX_CONNECTIONS).expect("a small cap") {
            state.link(endpoint_id(seed));
        }
        let extra = endpoint_id(200);
        state.webrtc_admission.note_success(extra);

        let snapshot = state.topology_snapshot();

        assert_eq!(
            snapshot.direct_units,
            JsUint::saturating_usize(MAX_CONNECTIONS),
            "the neighbors fill the ceiling: {snapshot:?}"
        );
        assert_eq!(
            snapshot.connected_peers,
            JsUint::saturating_usize(MAX_CONNECTIONS + 1),
            "the extra counts toward the total cap: {snapshot:?}"
        );
        let extras = snapshot.peers.iter().filter(|peer| peer.extra);
        let flagged: Vec<&str> = extras.map(|peer| peer.endpoint.as_str()).collect();
        assert_eq!(
            flagged,
            [extra.to_string().as_str()],
            "only the session that took no unit is an extra"
        );
    }

    #[test]
    fn a_peer_with_no_reading_has_an_unknown_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let dave = endpoint_id(3);
        state.link(dave);

        let snapshot = state.topology_snapshot();

        assert_eq!(snapshot.peers.len(), 1, "one peer: {snapshot:?}");
        assert_eq!(
            snapshot.peers[0].path,
            PathLabel::Unknown,
            "no reading is unknown"
        );
        assert_eq!(
            serde_json::to_value(snapshot.peers[0].path).expect("a label serializes"),
            "unknown",
            "the label serializes in lowercase"
        );
    }

    #[test]
    fn peer_path_reports_pinned_watched_and_unknown_labels() {
        use crate::transport::SignalAdmission;
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let bob = endpoint_id(1);
        let carol = endpoint_id(2);
        let dave = endpoint_id(3);

        assert_eq!(
            state.peer_path(bob),
            PathLabel::Unknown,
            "a peer with no connection or watched path is unknown"
        );
        assert_eq!(
            PathLabel::Unknown.as_str(),
            "unknown",
            "unknown label formats in lowercase"
        );

        state.path_kinds.insert(bob, PathKind::Ip);
        assert_eq!(
            state.peer_path(bob),
            PathLabel::Ip,
            "a peer with a watched ip path reports ip"
        );
        assert_eq!(
            PathLabel::Ip.as_str(),
            "ip",
            "ip label formats in lowercase"
        );

        // A pinned peer reports multihop even if an earlier watched kind was relay.
        state.path_kinds.insert(carol, PathKind::Relay);
        state.webrtc_admission = SignalAdmission::new(1);
        state.webrtc_admission.note_success(dave);
        state.webrtc_admission.plan_dial(carol, true);
        assert_eq!(
            state.peer_path(carol),
            PathLabel::Multihop,
            "a pinned peer reports multihop even when the watched kind was relay"
        );
        assert_eq!(
            PathLabel::Multihop.as_str(),
            "multihop",
            "multihop label formats in lowercase"
        );
    }
}
