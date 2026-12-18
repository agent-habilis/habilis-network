//! The wire forms of the messages, pinned by fixture files in `wire-vectors/`.
//!
//! One row for each fixture: the message built from fixed inputs, and the text of the file. A row checks both
//! ways: the message encodes to the text, and the text decodes to the message, field by field. A change of the wire
//! form fails a row, which prints the text it got, and the author edits the file and names the change in
//! `WIRE-CHANGES.md`.

use std::{fs, mem};

use super::{Channel, Message, MessageId, MessageKind, PresenceSubtype};
use crate::digest::{DigestEntry, DigestPage, DigestRoot};
use crate::messages::CorrId;
use crate::{AuthorKey, ContentHash};

/// A fixture file and the message that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The message, from fixed inputs.
    value: fn() -> Message,
}

/// A key that tells apart from the others by its seed byte.
fn key_of_seed(seed: u8) -> AuthorKey {
    AuthorKey::from_bytes([seed; 32])
}

fn zero_hash() -> ContentHash {
    ContentHash::decode_hex(&"0".repeat(64)).expect("a hash of 64 zeros")
}

/// A presence message of `subtype`.
fn presence(subtype: PresenceSubtype) -> Message {
    Message::fixture(MessageKind::Presence { subtype }, "")
}

/// A correlation id that the fixtures share.
fn corr() -> CorrId {
    CorrId::try_new("00000000-0000-0000-0000-0000000000aa").expect("a valid correlation id")
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "message-v18-app-broadcast.json",
        text: include_str!("../../wire-vectors/message-v18-app-broadcast.json"),
        value: || {
            // The body is shaped like a real consumer's, but it belongs to no data model: the envelope is the
            // subject, and the contract of an application is its own suite's.
            let body = concat!(
                "{\"id\":\"00000000-0000-0000-0000-000000000001\",",
                "\"role\":\"sender\",\"parts\":[{\"text\":\"What is Rust?\"}],",
                "\"scope\":\"test\"}"
            );
            Message::fixture(MessageKind::app_broadcast("app_msg"), body)
        },
    },
    Row {
        file: "message-v18-app-directed-uncorrelated.json",
        text: include_str!("../../wire-vectors/message-v18-app-directed-uncorrelated.json"),
        value: || {
            let body = concat!(
                "{\"ref\":\"00000000-0000-0000-0000-000000000001\",",
                "\"scope\":\"test\",\"progress\":{\"phase\":\"running\"}}"
            );
            Message::fixture(
                MessageKind::app_to("app_status", key_of_seed(4), None),
                body,
            )
        },
    },
    Row {
        file: "message-v18-app-directed-corr-req.json",
        text: include_str!("../../wire-vectors/message-v18-app-directed-corr-req.json"),
        value: || {
            Message::fixture(
                MessageKind::app_to("app_req", key_of_seed(4), Some(corr())),
                r#"{"op":"list","args":{}}"#,
            )
        },
    },
    Row {
        file: "message-v18-app-directed-corr-resp.json",
        text: include_str!("../../wire-vectors/message-v18-app-directed-corr-resp.json"),
        value: || {
            Message::fixture(
                MessageKind::app_to("app_resp", key_of_seed(4), Some(corr())),
                r#"{"result":{"items":[]}}"#,
            )
        },
    },
    Row {
        file: "message-v18-presence-joined.json",
        text: include_str!("../../wire-vectors/message-v18-presence-joined.json"),
        value: || {
            Message::fixture(
                MessageKind::Presence {
                    subtype: PresenceSubtype::Joined,
                },
                "",
            )
        },
    },
    Row {
        file: "message-v18-state.json",
        text: include_str!("../../wire-vectors/message-v18-state.json"),
        // A shared-state change rides `State`; its body is the signed slice of its author.
        value: || Message::fixture(MessageKind::State, r#"{"version":2,"value":{"turn":"b"}}"#),
    },
    Row {
        file: "message-v18-slice-root.json",
        text: include_str!("../../wire-vectors/message-v18-slice-root.json"),
        value: || {
            let state = DigestRoot::new(zero_hash(), 1).expect("one page");
            let meta = DigestRoot::new(ContentHash::of(b"meta"), 2).expect("two pages");
            let kind = MessageKind::SliceRoot {
                to: key_of_seed(4),
                state,
                meta,
            };
            Message::fixture(kind, "{}")
        },
    },
    Row {
        file: "message-v18-slice-pull.json",
        text: include_str!("../../wire-vectors/message-v18-slice-pull.json"),
        value: || {
            let kind = MessageKind::SlicePull {
                to: key_of_seed(4),
                channel: Channel::State,
                keys: vec![key_of_seed(1), key_of_seed(2)],
            };
            Message::fixture(kind, "{}")
        },
    },
    Row {
        file: "message-v18-slice-page-request.json",
        text: include_str!("../../wire-vectors/message-v18-slice-page-request.json"),
        value: || {
            let kind = MessageKind::SlicePageRequest {
                to: key_of_seed(4),
                channel: Channel::Meta,
                index: 3,
            };
            Message::fixture(kind, "{}")
        },
    },
    Row {
        file: "message-v18-slice-page.json",
        text: include_str!("../../wire-vectors/message-v18-slice-page.json"),
        value: || {
            let entries = vec![DigestEntry::new(key_of_seed(1), 1, zero_hash())];
            let page = DigestPage::build(&entries, 1, 0, 1).expect("a page of one row");
            let kind = MessageKind::SlicePage {
                to: key_of_seed(4),
                channel: Channel::State,
                page,
            };
            Message::fixture(kind, "{}")
        },
    },
    Row {
        file: "message-v18-presence-left.json",
        text: include_str!("../../wire-vectors/message-v18-presence-left.json"),
        value: || presence(PresenceSubtype::Left),
    },
    Row {
        file: "message-v18-presence-alive.json",
        text: include_str!("../../wire-vectors/message-v18-presence-alive.json"),
        value: || presence(PresenceSubtype::Alive),
    },
    Row {
        file: "message-v18-peer-info.json",
        text: include_str!("../../wire-vectors/message-v18-peer-info.json"),
        // The envelope is the subject: the body of a peer info is the business of the engine.
        value: || Message::fixture(MessageKind::PeerInfo, "{}"),
    },
    Row {
        file: "message-v18-ping.json",
        text: include_str!("../../wire-vectors/message-v18-ping.json"),
        value: || Message::fixture(MessageKind::Ping, ""),
    },
    Row {
        file: "message-v18-pong.json",
        text: include_str!("../../wire-vectors/message-v18-pong.json"),
        value: || {
            let probe = MessageId::from("00000000-0000-0000-0000-0000000000bb");
            Message::fixture(
                MessageKind::Pong {
                    to: key_of_seed(4),
                    probe,
                },
                "",
            )
        },
    },
    Row {
        file: "message-v18-proof-request.json",
        text: include_str!("../../wire-vectors/message-v18-proof-request.json"),
        value: || {
            let kind = MessageKind::ProofRequest { to: key_of_seed(4) };
            Message::fixture(kind, "")
        },
    },
    Row {
        file: "message-v18-meta.json",
        text: include_str!("../../wire-vectors/message-v18-meta.json"),
        // A meta event has the shape of a state event: a version and a value of its author.
        value: || {
            Message::fixture(
                MessageKind::Meta,
                r#"{"version":1,"value":{"role":"scribe"}}"#,
            )
        },
    },
    Row {
        file: "message-v18-link-state.json",
        text: include_str!("../../wire-vectors/message-v18-link-state.json"),
        // The body of a link state is a link vector, a string to this layer.
        value: || Message::fixture(MessageKind::LinkState, r#"{"seq":1}"#),
    },
];

/// The text of a fixture: the file less its one closing newline.
fn text_of(row: &Row) -> &'static str {
    row.text
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("{} ends with a newline", row.file))
}

/// The message encodes to the text of its fixture, byte for byte.
#[test]
fn each_message_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let bytes = (row.value)()
            .serialize()
            .expect("the fixture message is well formed, so it serializes");
        let wire = String::from_utf8(bytes).expect("a serialized message is UTF-8 JSON");
        assert_eq!(wire, text_of(row), "{} encodes to another text", row.file);
    }
}

/// The text of a fixture decodes to the message, field by field: a new field of `Message` fails to compile here
/// until its fixtures have it.
#[test]
fn each_fixture_decodes_to_its_message() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let decoded = Message::parse(text_of(row).as_bytes())
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        let Message {
            version,
            id,
            kind,
            mesh,
            author,
            timestamp,
            body,
            signer,
            shard,
            ext,
        } = (row.value)();
        assert_eq!(decoded.version, version, "{}: version", row.file);
        assert_eq!(decoded.id, id, "{}: id", row.file);
        assert_eq!(decoded.kind, kind, "{}: kind", row.file);
        assert_eq!(decoded.mesh, mesh, "{}: mesh", row.file);
        assert_eq!(decoded.author, author, "{}: author", row.file);
        assert_eq!(decoded.timestamp, timestamp, "{}: timestamp", row.file);
        assert_eq!(decoded.body, body, "{}: body", row.file);
        assert_eq!(decoded.signer, signer, "{}: signer", row.file);
        assert_eq!(decoded.shard, shard, "{}: shard", row.file);
        assert_eq!(decoded.ext, ext, "{}: ext", row.file);
    }
}

/// Every message fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("message-") {
            files.push(name);
        }
    }
    files.sort();
    let named = ROWS.iter().map(|row| row.file.to_owned());
    let mut rows: Vec<String> = named.collect();
    rows.sort();
    assert_eq!(files, rows, "the message fixtures and the rows differ");
}

/// The fixture that stands for a kind. A match with no wildcard: a new kind fails to compile until it names its
/// fixture.
fn vector_of(kind: &MessageKind) -> &'static str {
    match kind {
        MessageKind::App { .. } => "message-v18-app-broadcast.json",
        MessageKind::Presence { subtype } => presence_vector_of(*subtype),
        MessageKind::PeerInfo => "message-v18-peer-info.json",
        MessageKind::Ping => "message-v18-ping.json",
        MessageKind::Pong { .. } => "message-v18-pong.json",
        MessageKind::ProofRequest { .. } => "message-v18-proof-request.json",
        MessageKind::SliceRoot { .. } => "message-v18-slice-root.json",
        MessageKind::SlicePull { .. } => "message-v18-slice-pull.json",
        MessageKind::SlicePageRequest { .. } => "message-v18-slice-page-request.json",
        MessageKind::SlicePage { .. } => "message-v18-slice-page.json",
        MessageKind::State => "message-v18-state.json",
        MessageKind::Meta => "message-v18-meta.json",
        MessageKind::LinkState => "message-v18-link-state.json",
    }
}

/// The fixture that stands for a presence subtype.
fn presence_vector_of(subtype: PresenceSubtype) -> &'static str {
    match subtype {
        PresenceSubtype::Joined => "message-v18-presence-joined.json",
        PresenceSubtype::Left => "message-v18-presence-left.json",
        PresenceSubtype::Alive => "message-v18-presence-alive.json",
    }
}

/// The fixture that stands for a channel: a slice kind that names it.
fn channel_vector_of(channel: Channel) -> &'static str {
    match channel {
        Channel::State => "message-v18-slice-pull.json",
        Channel::Meta => "message-v18-slice-page-request.json",
    }
}

/// Each row's kind is held by the fixture that `vector_of` names for it (the same variant, and for presence the same
/// subtype), and each fixture that a registry fn names is a row.
#[test]
fn each_kind_subtype_and_channel_has_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let kind = (row.value)().kind;
        let named = vector_of(&kind);
        let held = ROWS
            .iter()
            .find(|candidate| candidate.file == named)
            .unwrap_or_else(|| panic!("{named} names no row"));
        let held_kind = (held.value)().kind;
        assert_eq!(
            mem::discriminant(&held_kind),
            mem::discriminant(&kind),
            "{} is named for {}, which holds another kind",
            named,
            row.file
        );
        if let (
            MessageKind::Presence { subtype },
            MessageKind::Presence {
                subtype: held_subtype,
            },
        ) = (&kind, &held_kind)
        {
            assert_eq!(subtype, held_subtype, "{named} holds another subtype");
        }
    }
    for channel in [Channel::State, Channel::Meta] {
        let named = channel_vector_of(channel);
        let held = ROWS
            .iter()
            .find(|candidate| candidate.file == named)
            .unwrap_or_else(|| panic!("{named} names no row"));
        let text = text_of(held);
        assert!(
            text.contains(&format!("\"channel\":\"{}\"", channel.label())),
            "{named} does not name the {} channel",
            channel.label()
        );
    }
}
