//! The topology snapshot that a tool reads, pinned by fixture files in `wire-vectors/`.
//!
//! An agent or a shell reads this JSON to see how a node is connected, so a key that moves is a break. One row for each fixture:
//! the snapshot built from fixed inputs encodes to the text, and the text parses to the JSON that the fields of the snapshot make,
//! key by key. A row names every field of every struct, so a new field fails to compile until its vector has it, and a full match from
//! every path label to its text means a new label fails to compile until it is pinned.

use std::fs;

use serde_json::{Value, json};

use super::{
    PathLabel, PathPlace, PeerLink, PeerLinkPath, TopologyGraph, TopologyLink, TopologySnapshot,
};
use crate::protocol::AuthorKey;
use crate::util::js_number::JsUint;

/// A fixture file and the snapshot that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The snapshot, from fixed inputs.
    value: fn() -> TopologySnapshot,
}

/// The id of an endpoint, from a byte: 64 lowercase hex digits.
fn id(byte: u8) -> String {
    format!("{byte:02x}").repeat(32)
}

/// One open path, as a row holds it.
fn open_path(path: PathLabel, rtt_ms: Option<u32>, place: Option<PathPlace>) -> PeerLinkPath {
    PeerLinkPath {
        path,
        rtt_ms: rtt_ms.map(JsUint::from),
        place,
    }
}

/// The JSON that one open path is, written out from its fields.
fn expected_path(open: &PeerLinkPath) -> Value {
    let PeerLinkPath {
        path,
        rtt_ms,
        place,
    } = open;
    let mut row = json!({ "path": label_text(*path) });
    if let Some(rtt_ms) = rtt_ms {
        row["rtt_ms"] = json!(rtt_ms);
    }
    if let Some(place) = place {
        row["place"] = json!(place_text(*place));
    }
    row
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "topology-snapshot.json",
        text: include_str!("../../wire-vectors/topology-snapshot.json"),
        value: || TopologySnapshot {
            self_id: Some(id(1)),
            max_connections: JsUint::from(16),
            direct_units: JsUint::from(2),
            over_ceiling: JsUint::from(0),
            connected_peers: JsUint::from(2),
            connected_cap: JsUint::from(24),
            peers: vec![
                PeerLink {
                    endpoint: id(2),
                    nickname: Some("bob".to_owned()),
                    path: Some(PathLabel::Udp),
                    via: None,
                    neighbor: true,
                    pinned: false,
                    extra: false,
                    key: None,
                    paths: Vec::new(),
                    rtt_ms: None,
                },
                PeerLink {
                    endpoint: id(3),
                    nickname: None,
                    path: Some(PathLabel::Multihop),
                    via: Some(id(2)),
                    neighbor: false,
                    pinned: true,
                    extra: true,
                    key: None,
                    paths: Vec::new(),
                    rtt_ms: None,
                },
            ],
            graph: Some(TopologyGraph {
                self_id: id(1),
                edges: vec![TopologyLink {
                    from: id(1),
                    to: id(2),
                    metric: 12,
                }],
                turned_back: JsUint::from(1),
                no_next_hop: JsUint::from(2),
                hop_limit: JsUint::from(3),
                stuck: vec![id(3)],
            }),
        },
    },
    Row {
        file: "topology-snapshot-paths.json",
        text: include_str!("../../wire-vectors/topology-snapshot-paths.json"),
        value: || TopologySnapshot {
            self_id: Some(id(1)),
            max_connections: JsUint::from(16),
            direct_units: JsUint::from(1),
            over_ceiling: JsUint::from(0),
            connected_peers: JsUint::from(1),
            connected_cap: JsUint::from(24),
            peers: vec![PeerLink {
                endpoint: id(2),
                nickname: Some("bob".to_owned()),
                path: Some(PathLabel::Udp),
                via: None,
                neighbor: true,
                pinned: false,
                extra: false,
                key: Some(AuthorKey::from([4u8; 32])),
                paths: vec![
                    open_path(PathLabel::Udp, Some(3), Some(PathPlace::Local)),
                    open_path(PathLabel::Relay, None, Some(PathPlace::Internet)),
                ],
                rtt_ms: Some(JsUint::from(3)),
            }],
            graph: None,
        },
    },
    Row {
        file: "topology-snapshot-place.json",
        text: include_str!("../../wire-vectors/topology-snapshot-place.json"),
        value: || TopologySnapshot {
            self_id: Some(id(1)),
            max_connections: JsUint::from(16),
            direct_units: JsUint::from(1),
            over_ceiling: JsUint::from(0),
            connected_peers: JsUint::from(1),
            connected_cap: JsUint::from(24),
            peers: vec![PeerLink {
                endpoint: id(2),
                nickname: None,
                path: Some(PathLabel::Udp),
                via: None,
                neighbor: true,
                pinned: false,
                extra: false,
                key: None,
                paths: vec![open_path(PathLabel::Udp, Some(3), Some(PathPlace::Network))],
                rtt_ms: Some(JsUint::from(3)),
            }],
            graph: None,
        },
    },
    Row {
        file: "topology-snapshot-no-path.json",
        text: include_str!("../../wire-vectors/topology-snapshot-no-path.json"),
        value: || TopologySnapshot {
            self_id: Some(id(1)),
            max_connections: JsUint::from(16),
            direct_units: JsUint::from(1),
            over_ceiling: JsUint::from(0),
            connected_peers: JsUint::from(1),
            connected_cap: JsUint::from(24),
            peers: vec![PeerLink {
                endpoint: id(2),
                nickname: None,
                path: None,
                via: None,
                neighbor: true,
                pinned: false,
                extra: false,
                key: None,
                paths: Vec::new(),
                rtt_ms: None,
            }],
            graph: None,
        },
    },
    Row {
        file: "topology-snapshot-empty.json",
        text: include_str!("../../wire-vectors/topology-snapshot-empty.json"),
        value: || TopologySnapshot {
            self_id: None,
            max_connections: JsUint::from(0),
            direct_units: JsUint::from(0),
            over_ceiling: JsUint::from(0),
            connected_peers: JsUint::from(0),
            connected_cap: JsUint::from(0),
            peers: Vec::new(),
            graph: None,
        },
    },
];

/// The JSON that a snapshot is, written out from its fields and not from its `Serialize`.
fn expected(snapshot: &TopologySnapshot) -> Value {
    let TopologySnapshot {
        self_id,
        max_connections,
        direct_units,
        over_ceiling,
        connected_peers,
        connected_cap,
        peers,
        graph,
    } = snapshot;
    let mut rows: Vec<Value> = Vec::new();
    for peer in peers {
        let PeerLink {
            endpoint,
            nickname,
            path,
            via,
            neighbor,
            pinned,
            extra,
            key,
            paths,
            rtt_ms,
        } = peer;
        let mut row = json!({
            "endpoint": endpoint,
            "nickname": nickname,
            "path": path.map(label_text),
            "via": via,
            "neighbor": neighbor,
            "pinned": pinned,
            "extra": extra,
        });
        // The three keys are there only when they say something.
        if let Some(key) = key {
            row["key"] = json!(key.to_string());
        }
        if !paths.is_empty() {
            let open: Vec<Value> = paths.iter().map(expected_path).collect();
            row["paths"] = json!(open);
        }
        if let Some(rtt_ms) = rtt_ms {
            row["rtt_ms"] = json!(rtt_ms);
        }
        rows.push(row);
    }
    let graph = graph.as_ref().map(|graph| {
        let TopologyGraph {
            self_id: graph_self,
            edges,
            turned_back,
            no_next_hop,
            hop_limit,
            stuck,
        } = graph;
        let mut links: Vec<Value> = Vec::new();
        for edge in edges {
            let TopologyLink { from, to, metric } = edge;
            links.push(json!({"from": from, "to": to, "metric": metric}));
        }
        json!({
            "self_id": graph_self,
            "edges": links,
            "turned_back": turned_back,
            "no_next_hop": no_next_hop,
            "hop_limit": hop_limit,
            "stuck": stuck,
        })
    });
    json!({
        "self_id": self_id,
        "max_connections": max_connections,
        "direct_units": direct_units,
        "over_ceiling": over_ceiling,
        "connected_peers": connected_peers,
        "connected_cap": connected_cap,
        "peers": rows,
        "graph": graph,
    })
}

/// The text of a path label: a full match, so a new label has no way past this function until it is written here.
fn label_text(label: PathLabel) -> &'static str {
    match label {
        PathLabel::Udp => "udp",
        PathLabel::Webrtc => "webrtc",
        PathLabel::Multihop => "multihop",
        PathLabel::Relay => "relay",
    }
}

/// The text of a place: a full match, as for a path label.
fn place_text(place: PathPlace) -> &'static str {
    match place {
        PathPlace::Local => "local",
        PathPlace::Network => "network",
        PathPlace::Internet => "internet",
    }
}

/// Every place serializes as its text, one fixture for the three.
#[test]
fn the_places_serialize_as_their_text() {
    let _guard = ::habilis_network_test_tracing::init();
    let places = [PathPlace::Local, PathPlace::Network, PathPlace::Internet];
    let mut texts: Vec<&str> = Vec::new();
    for place in places {
        let json = serde_json::to_string(&place).expect("a place serializes");
        assert_eq!(json, format!("\"{}\"", place_text(place)), "{place:?}");
        texts.push(place_text(place));
    }
    let fixture = include_str!("../../wire-vectors/topology-path-places.json");
    let parsed: Vec<String> = serde_json::from_str(fixture).expect("the places fixture parses");
    assert_eq!(parsed, texts, "the places fixture differs from the places");
}

/// The snapshot encodes to the text of its fixture, byte for byte, closing newline apart.
#[test]
fn each_snapshot_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let text = row
            .text
            .strip_suffix('\n')
            .unwrap_or_else(|| panic!("{} ends with a newline", row.file));
        let json = serde_json::to_string(&(row.value)()).expect("a snapshot serializes");
        assert_eq!(json, text, "{} encodes to another text", row.file);
    }
}

/// The text of a fixture parses to the JSON that the fields of its snapshot make.
#[test]
fn each_fixture_parses_to_the_fields_of_its_snapshot() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let parsed: Value = serde_json::from_str(row.text)
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        assert_eq!(
            parsed,
            expected(&(row.value)()),
            "{} differs from its fields",
            row.file
        );
    }
}

/// Every path label serializes as its text, one fixture for the four.
#[test]
fn the_path_labels_serialize_as_their_text() {
    let _guard = ::habilis_network_test_tracing::init();
    let labels = [
        PathLabel::Udp,
        PathLabel::Webrtc,
        PathLabel::Multihop,
        PathLabel::Relay,
    ];
    let mut texts: Vec<&str> = Vec::new();
    for label in labels {
        let json = serde_json::to_string(&label).expect("a label serializes");
        assert_eq!(json, format!("\"{}\"", label_text(label)), "{label:?}");
        texts.push(label_text(label));
    }
    let fixture = include_str!("../../wire-vectors/topology-path-labels.json");
    let parsed: Vec<String> = serde_json::from_str(fixture).expect("the labels fixture parses");
    assert_eq!(parsed, texts, "the labels fixture differs from the labels");
}

/// Every topology fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("topology-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = vec![
        "topology-path-labels.json".to_owned(),
        "topology-path-places.json".to_owned(),
    ];
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the topology fixtures and the rows differ");
}
