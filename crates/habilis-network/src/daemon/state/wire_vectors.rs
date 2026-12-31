//! The roster that a tool reads, and the list of values that still sync, pinned by fixture files in `wire-vectors/`.
//!
//! An agent or a shell reads this JSON to see who is in the mesh and how each member is reached, so a key that moves is a break. One row for
//! each fixture: the value built from fixed inputs encodes to the text, and the text parses to the JSON that the fields of the value make, key
//! by key. A row names every field of every struct, so a new field fails to compile until its vector has it, and a full match over the two
//! enums means a new variant fails to compile until it is pinned.

use std::fs;

use serde_json::{Value, json};

use super::{Reach, RosterEntry, RosterSnapshot, Syncing};
use crate::member_role::MemberRole;
use crate::protocol::{AuthorKey, Nickname};
use crate::transport::Lane;
use crate::util::js_number::JsUint;

/// A key that tells apart from the others by its byte.
fn key(byte: u8) -> AuthorKey {
    AuthorKey::from([byte; 32])
}

/// The hex of the key of a byte: 64 lowercase digits.
fn hex(byte: u8) -> String {
    format!("{byte:02x}").repeat(32)
}

/// A roster of four peers that reaches every variant of `Reach` and of `Lane`.
fn roster() -> RosterSnapshot {
    let nickname = |text: &str| Nickname::try_new(text).expect("a nickname");
    RosterSnapshot {
        peers: vec![
            RosterEntry {
                key: key(0x0a),
                nickname: nickname("bob"),
                member: Some(key(0x0b)),
                last_seen_secs_ago: Some(JsUint::from(3)),
                quiet: false,
                reach: Reach::Direct,
                transport: Lane::Unicast,
                role: MemberRole::Member,
            },
            RosterEntry {
                key: key(0x0c),
                nickname: nickname("carol"),
                member: None,
                last_seen_secs_ago: Some(JsUint::from(95)),
                quiet: true,
                reach: Reach::Gossip,
                transport: Lane::Multihop,
                role: MemberRole::Member,
            },
            RosterEntry {
                key: key(0x0d),
                nickname: nickname("dave"),
                member: None,
                last_seen_secs_ago: None,
                quiet: false,
                reach: Reach::Gossip,
                transport: Lane::RelayOnly,
                role: MemberRole::Member,
            },
            RosterEntry {
                key: key(0x0e),
                nickname: nickname("erin"),
                member: None,
                last_seen_secs_ago: None,
                quiet: false,
                reach: Reach::Direct,
                transport: Lane::Unreachable,
                role: MemberRole::Member,
            },
        ],
        count: JsUint::from(5),
        own_member: Some(key(0x0f)),
        live: Vec::new(),
    }
}

/// The text of a reach: a full match, so a new variant has no way past this function until it is written here.
fn reach_text(reach: Reach) -> &'static str {
    match reach {
        Reach::Direct => "direct",
        Reach::Gossip => "gossip",
    }
}

/// The text of a lane: a full match, so a new variant has no way past this function until it is written here.
fn lane_text(lane: Lane) -> &'static str {
    match lane {
        Lane::Unicast => "unicast",
        Lane::Multihop => "multihop",
        Lane::RelayOnly => "relay-only",
        Lane::Unreachable => "unreachable",
    }
}

/// The text of a role in a row: a full match, so a new variant has no way past this function until it is written here.
fn role_text(role: MemberRole) -> Option<&'static str> {
    match role {
        MemberRole::Member => None,
        MemberRole::Observer => Some("observer"),
    }
}

/// A roster of one observer.
fn observer_roster() -> RosterSnapshot {
    RosterSnapshot {
        peers: vec![RosterEntry {
            key: key(0x0a),
            nickname: Nickname::try_new("watch").expect("a nickname"),
            member: None,
            last_seen_secs_ago: Some(JsUint::from(1)),
            quiet: false,
            reach: Reach::Direct,
            transport: Lane::Unicast,
            role: MemberRole::Observer,
        }],
        count: JsUint::from(2),
        own_member: None,
        live: Vec::new(),
    }
}

/// The JSON that a roster is, written out from its fields and not from its `Serialize`: the `live` list is the engine's and is not written.
fn roster_json(roster: &RosterSnapshot) -> Value {
    let RosterSnapshot {
        peers,
        count,
        own_member,
        live: _,
    } = roster;
    let mut rows: Vec<Value> = Vec::new();
    for peer in peers {
        let RosterEntry {
            key,
            nickname,
            member,
            last_seen_secs_ago,
            quiet,
            reach,
            transport,
            role,
        } = peer;
        let mut row: Value = json!({
            "key": key.to_string(),
            "nickname": nickname.as_str(),
            "member": member.as_ref().map(ToString::to_string),
            "last_seen_secs_ago": last_seen_secs_ago,
            "quiet": quiet,
            "reach": reach_text(*reach),
            "transport": lane_text(*transport),
        });
        // Only an observer says its role.
        if let Some(text) = role_text(*role) {
            row["role"] = json!(text);
        }
        rows.push(row);
    }
    json!({
        "peers": rows,
        "count": count,
        "own_member": own_member.as_ref().map(ToString::to_string),
    })
}

/// The JSON that a value that still syncs is, written out from its fields.
fn syncing_json(syncing: &Syncing) -> Value {
    let Syncing {
        key,
        root,
        have,
        of,
        refused,
    } = syncing;
    let mut object = json!({"key": key, "root": root, "have": have, "of": of});
    if let Some(reason) = refused {
        object["refused"] = json!(reason);
    }
    object
}

/// The values that sync, from fixed inputs: one that waits, and one that a peer refused.
fn syncing() -> [Syncing; 2] {
    [
        Syncing::new(hex(0x0a), hex(0x77), 1, 4),
        Syncing::new(hex(0x0a), hex(0x77), 0, 4).refused(Some("too large")),
    ]
}

const ROSTER: &str = include_str!("../../../wire-vectors/roster-snapshot.json");
const ROSTER_OBSERVER: &str = include_str!("../../../wire-vectors/roster-snapshot-observer.json");
const ROSTER_EMPTY: &str = include_str!("../../../wire-vectors/roster-snapshot-empty.json");
const SYNCING: &str = include_str!("../../../wire-vectors/roster-syncing.json");
const SYNCING_REFUSED: &str = include_str!("../../../wire-vectors/roster-syncing-refused.json");

/// The text of a fixture: the file less its one closing newline.
fn text_of(file: &'static str) -> &'static str {
    file.strip_suffix('\n')
        .expect("a fixture ends with one newline")
}

/// A roster encodes to the text of its fixture, and parses back to the JSON of its fields.
#[test]
fn each_roster_encodes_to_its_fixture_and_parses_to_its_fields() {
    let _guard = ::habilis_network_test_tracing::init();
    let empty = RosterSnapshot {
        peers: Vec::new(),
        count: JsUint::from(1),
        own_member: None,
        live: Vec::new(),
    };
    for (text, value) in [
        (ROSTER, roster()),
        (ROSTER_EMPTY, empty),
        (ROSTER_OBSERVER, observer_roster()),
    ] {
        let json = serde_json::to_string(&value).expect("a roster serializes");
        assert_eq!(json, text_of(text), "a roster encodes to another text");
        let parsed: Value = serde_json::from_str(text).expect("the fixture parses");
        assert_eq!(
            parsed,
            roster_json(&value),
            "the fixture differs from its fields"
        );
    }
}

/// A value that still syncs encodes to the text of its fixture, and the reason of a refusal is a key only when there is one.
#[test]
fn each_syncing_value_encodes_to_its_fixture_and_parses_to_its_fields() {
    let _guard = ::habilis_network_test_tracing::init();
    let [waiting, refused] = syncing();
    for (text, value) in [(SYNCING, waiting), (SYNCING_REFUSED, refused)] {
        let json = serde_json::to_string(&value).expect("a syncing value serializes");
        assert_eq!(
            json,
            text_of(text),
            "a syncing value encodes to another text"
        );
        let parsed: Value = serde_json::from_str(text).expect("the fixture parses");
        assert_eq!(
            parsed,
            syncing_json(&value),
            "the fixture differs from its fields"
        );
    }
}

/// Every roster fixture of the folder is named by this table, and every name here is a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("roster-") {
            files.push(name);
        }
    }
    files.sort();
    assert_eq!(
        files,
        [
            "roster-snapshot-empty.json",
            "roster-snapshot-observer.json",
            "roster-snapshot.json",
            "roster-syncing-refused.json",
            "roster-syncing.json",
        ],
        "the roster fixtures and the table differ"
    );
}
