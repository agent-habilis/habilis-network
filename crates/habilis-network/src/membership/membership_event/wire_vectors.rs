//! The events that a consumer outside Rust switches on, pinned by fixture files in `wire-vectors/`.
//!
//! A consumer reads these lines in `JavaScript`, Python or C, so a key, a tag or a kind that moves is a break. One fixture for each
//! variant of [`MembershipEvent`]: `fixture_of` is a full match, so a new variant fails to compile until it has a fixture, and
//! `expected` names every field of every variant, so a new field fails to compile until it is in the vector.

use std::fs;

use serde_json::{Value, json};

use super::MembershipEvent;
use crate::embed::JoinStall;
use crate::util::js_number::JsUint;

/// The events of the fixtures, one for each variant, from fixed inputs.
fn events() -> [MembershipEvent; 9] {
    let key = "ab".repeat(32);
    [
        MembershipEvent::Ready {
            mesh: "AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A".to_owned(),
            name: "chat".to_owned(),
            nick: "alice".to_owned(),
        },
        MembershipEvent::Joined {
            nick: "bob".to_owned(),
            key: key.clone(),
        },
        MembershipEvent::Left {
            nick: "bob".to_owned(),
            key: key.clone(),
        },
        MembershipEvent::Quiet {
            nick: "bob".to_owned(),
            key: key.clone(),
            last_seen_secs_ago: JsUint::from(95),
        },
        MembershipEvent::Returned {
            nick: "bob".to_owned(),
            key: key.clone(),
        },
        MembershipEvent::JoinStalled {
            cause: JoinStall::NoRelay,
            text: JoinStall::NoRelay.message(false).to_owned(),
        },
        MembershipEvent::StateChanged {
            channel: "state".to_owned(),
            author: key,
            document: json!({"zeta": 1, "alpha": {"b": 2, "a": [true, null]}}),
            is_self: false,
        },
        MembershipEvent::Info {
            text: "joined chat".to_owned(),
        },
        MembershipEvent::Error {
            text: "relay unreachable".to_owned(),
        },
    ]
}

/// The text of the fixture of an event: a full match, so a new variant has no way past this function until it has a file.
fn fixture_of(event: &MembershipEvent) -> &'static str {
    match event {
        MembershipEvent::Ready { .. } => {
            include_str!("../../../wire-vectors/membership-event-ready.json")
        }
        MembershipEvent::Joined { .. } => {
            include_str!("../../../wire-vectors/membership-event-joined.json")
        }
        MembershipEvent::Left { .. } => {
            include_str!("../../../wire-vectors/membership-event-left.json")
        }
        MembershipEvent::Quiet { .. } => {
            include_str!("../../../wire-vectors/membership-event-quiet.json")
        }
        MembershipEvent::Returned { .. } => {
            include_str!("../../../wire-vectors/membership-event-returned.json")
        }
        MembershipEvent::JoinStalled { .. } => {
            include_str!("../../../wire-vectors/membership-event-join-stalled.json")
        }
        MembershipEvent::StateChanged { .. } => {
            include_str!("../../../wire-vectors/membership-event-state-changed.json")
        }
        MembershipEvent::Info { .. } => {
            include_str!("../../../wire-vectors/membership-event-info.json")
        }
        MembershipEvent::Error { .. } => {
            include_str!("../../../wire-vectors/membership-event-error.json")
        }
    }
}

/// The JSON that an event is, written out from its fields and not from its `Serialize`: the tag is `kind`, in snake case, and every
/// field of the variant is a key of the object.
fn expected(event: &MembershipEvent) -> Value {
    match event {
        MembershipEvent::Ready { mesh, name, nick } => {
            json!({"kind": "ready", "mesh": mesh, "name": name, "nick": nick})
        }
        MembershipEvent::Joined { nick, key } => {
            json!({"kind": "joined", "nick": nick, "key": key})
        }
        MembershipEvent::Left { nick, key } => json!({"kind": "left", "nick": nick, "key": key}),
        MembershipEvent::Quiet {
            nick,
            key,
            last_seen_secs_ago,
        } => {
            json!({"kind": "quiet", "nick": nick, "key": key, "last_seen_secs_ago": last_seen_secs_ago})
        }
        MembershipEvent::Returned { nick, key } => {
            json!({"kind": "returned", "nick": nick, "key": key})
        }
        MembershipEvent::JoinStalled { cause, text } => {
            let cause = match cause {
                JoinStall::NoRelay => "no_relay",
                JoinStall::NobodyAnswered => "nobody_answered",
                JoinStall::NoPath => "no_path",
                JoinStall::HolderFull => "holder_full",
            };
            json!({"kind": "join_stalled", "cause": cause, "text": text})
        }
        MembershipEvent::StateChanged {
            channel,
            author,
            document,
            is_self,
        } => json!({
            "kind": "state_changed",
            "channel": channel,
            "author": author,
            "document": document,
            "is_self": is_self,
        }),
        MembershipEvent::Info { text } => json!({"kind": "info", "text": text}),
        MembershipEvent::Error { text } => json!({"kind": "error", "text": text}),
    }
}

/// An event encodes to the text of its fixture, byte for byte, closing newline apart.
#[test]
fn each_event_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for event in &events() {
        let fixture = fixture_of(event);
        let text = fixture
            .strip_suffix('\n')
            .unwrap_or_else(|| panic!("the fixture of {event:?} ends with a newline"));
        let json = serde_json::to_string(event).expect("an event serializes");
        assert_eq!(json, text, "{event:?} encodes to another text");
    }
}

/// The tag of each cause, pinned by its own file: the fixture of the variant holds 1 cause only.
#[test]
fn each_cause_of_a_stalled_join_keeps_its_line() {
    let _guard = ::habilis_network_test_tracing::init();
    let lines = [
        (
            JoinStall::HolderFull,
            include_str!("../../../wire-vectors/join-stall-holder-full.json"),
        ),
        (
            JoinStall::NoPath,
            include_str!("../../../wire-vectors/join-stall-no-path.json"),
        ),
        (
            JoinStall::NobodyAnswered,
            include_str!("../../../wire-vectors/join-stall-nobody-answered.json"),
        ),
    ];
    for (cause, fixture) in lines {
        let event = MembershipEvent::JoinStalled {
            cause,
            text: cause.message(false).to_owned(),
        };
        let json = serde_json::to_string(&event).expect("an event serializes");
        assert_eq!(
            Some(json.as_str()),
            fixture.strip_suffix('\n'),
            "{cause:?} encodes to another text"
        );
    }
}

/// The text of a fixture parses to the JSON that the fields of its event make, key by key.
#[test]
fn each_fixture_parses_to_the_fields_of_its_event() {
    let _guard = ::habilis_network_test_tracing::init();
    for event in &events() {
        let parsed: Value = serde_json::from_str(fixture_of(event))
            .unwrap_or_else(|error| panic!("the fixture of {event:?} does not parse: {error}"));
        assert_eq!(
            parsed,
            expected(event),
            "the fixture of {event:?} differs from its fields"
        );
    }
}

/// Every event fixture of the folder is the fixture of one event, and every event has its file.
#[test]
fn the_folder_and_the_variants_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("membership-event-") {
            files.push(name);
        }
    }
    files.sort();
    assert_eq!(
        files.len(),
        events().len(),
        "a fixture for each variant, and no other"
    );
}
