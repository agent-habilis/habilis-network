//! The wire forms of the messages, pinned by fixture files in `wire-vectors/`.
//!
//! One row for each fixture: the message built from fixed inputs, and the text of the file. A row checks both
//! ways: the message encodes to the text, and the text decodes to the message, field by field. A change of the wire
//! form fails a row, which prints the text it got, and the author edits the file and names the change in
//! `WIRE-CHANGES.md`.

use std::{fs, mem, str};

use habilis_network_util::js_number::{JsUint, MAX_SAFE_INTEGER};
use habilis_network_util::unix_secs::UnixSecs;
use iroh_base::SecretKey;
use serde_json::json;

use super::{
    Channel, Message, MessageId, MessageKind, NameHeld, PresenceSubtype, Shard, ShardGroup,
};
use crate::digest::{DigestEntry, DigestPage, DigestRoot};
use crate::identity::{self, Identity};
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

/// The file less its one closing newline, at compile time: the tests that read a fixture as a literal use it.
pub(super) const fn without_newline(text: &'static str) -> &'static str {
    let (head, newline) = text.as_bytes().split_at(text.len() - 1);
    assert!(newline[0] == b'\n', "a fixture ends with one newline");
    match str::from_utf8(head) {
        Ok(stripped) => stripped,
        Err(_) => panic!("a fixture is UTF-8"),
    }
}

/// `message` signed with the key of the fixtures, `[7; 32]`: the signature is deterministic.
fn signed(message: Message) -> Message {
    message
        .sign(&Identity::fixed_secret([7; 32]))
        .into_message()
}

/// The group of the shards of the fixtures.
fn group() -> ShardGroup {
    ShardGroup::parse_uuid("6c0d4f2e-2b1a-4c3d-9e8f-7a6b5c4d3e2f").expect("a canonical UUID")
}

/// An app frame that is the second of three shards of a body.
fn shard_frame() -> Message {
    let mut message = Message::fixture(MessageKind::app_broadcast("app_msg"), "part two");
    message.shard = Some(Shard::new(group(), 3).index(1));
    message
}

/// An app frame whose `ext` has several keys, nested, out of order: the wire and the signed bytes sort them.
fn ext_frame() -> Message {
    let mut message = Message::fixture(MessageKind::app_broadcast("app_msg"), "with ext");
    message.ext = json!({"zeta": 1, "alpha": {"b": 2, "a": [true, null]}, "mid": "x"});
    message
}

/// The message that the golden signed fixture holds.
fn golden_app() -> Message {
    Message::fixture(MessageKind::app_broadcast("app_msg"), "hello, golden")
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
                index: JsUint::from(3),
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
        file: "message-v18-proof-request-name-held.json",
        text: include_str!("../../wire-vectors/message-v18-proof-request-name-held.json"),
        value: || {
            let kind = MessageKind::ProofRequest { to: key_of_seed(4) };
            let held = NameHeld {
                by: SecretKey::from_bytes(&[5; 32]).public(),
                silent_secs: JsUint::new(120),
            };
            let body =
                serde_json::to_string(&held).expect("a struct of a key and a number encodes");
            Message::fixture(kind, &body)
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
    Row {
        file: "message-v18-unsigned-app.json",
        text: include_str!("../../wire-vectors/message-v18-unsigned-app.json"),
        value: golden_app,
    },
    Row {
        file: "message-v18-signed-app.json",
        text: include_str!("../../wire-vectors/message-v18-signed-app.json"),
        value: || signed(golden_app()),
    },
    Row {
        file: "message-v18-signed-presence.json",
        text: include_str!("../../wire-vectors/message-v18-signed-presence.json"),
        value: || signed(presence(PresenceSubtype::Joined)),
    },
    Row {
        file: "message-v18-signed-pong.json",
        text: include_str!("../../wire-vectors/message-v18-signed-pong.json"),
        value: || {
            let probe = MessageId::from("00000000-0000-0000-0000-0000000000bb");
            let kind = MessageKind::Pong {
                to: key_of_seed(4),
                probe,
            };
            signed(Message::fixture(kind, ""))
        },
    },
    Row {
        file: "message-v18-signed-slice-pull.json",
        text: include_str!("../../wire-vectors/message-v18-signed-slice-pull.json"),
        value: || {
            let kind = MessageKind::SlicePull {
                to: key_of_seed(4),
                channel: Channel::State,
                keys: vec![key_of_seed(1), key_of_seed(2)],
            };
            signed(Message::fixture(kind, "{}"))
        },
    },
    Row {
        file: "message-v18-signed-state.json",
        text: include_str!("../../wire-vectors/message-v18-signed-state.json"),
        value: || {
            signed(Message::fixture(
                MessageKind::State,
                r#"{"version":2,"value":{"turn":"b"}}"#,
            ))
        },
    },
    Row {
        file: "message-v18-shard.json",
        text: include_str!("../../wire-vectors/message-v18-shard.json"),
        value: shard_frame,
    },
    Row {
        file: "message-v18-signed-shard.json",
        text: include_str!("../../wire-vectors/message-v18-signed-shard.json"),
        value: || signed(shard_frame()),
    },
    Row {
        file: "message-v18-signed-ext.json",
        text: include_str!("../../wire-vectors/message-v18-signed-ext.json"),
        value: || signed(ext_frame()),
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
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    for canonical in CANONICAL {
        rows.push(canonical.file.to_owned());
    }
    for hash in HASHES {
        rows.push(hash.file.to_owned());
    }
    rows.push(TIMESTAMP_ABOVE_BOUND_FILE.to_owned());
    rows.sort();
    assert_eq!(files, rows, "the message fixtures and the rows differ");
}

/// The signed bytes of a message, as hex: the bytes that a signature and a content hash cover. One for each class of
/// kind, one with a shard and one with a multi-key `ext`.
struct Canonical {
    /// The file of the hex text.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The file of the row whose message the bytes are of.
    of: &'static str,
}

const CANONICAL: &[Canonical] = &[
    Canonical {
        file: "message-canonical-v18-unsigned-app.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-unsigned-app.hex"),
        of: "message-v18-unsigned-app.json",
    },
    Canonical {
        file: "message-canonical-v18-signed-app.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-signed-app.hex"),
        of: "message-v18-signed-app.json",
    },
    Canonical {
        file: "message-canonical-v18-signed-presence.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-signed-presence.hex"),
        of: "message-v18-signed-presence.json",
    },
    Canonical {
        file: "message-canonical-v18-signed-pong.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-signed-pong.hex"),
        of: "message-v18-signed-pong.json",
    },
    Canonical {
        file: "message-canonical-v18-signed-slice-pull.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-signed-slice-pull.hex"),
        of: "message-v18-signed-slice-pull.json",
    },
    Canonical {
        file: "message-canonical-v18-signed-state.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-signed-state.hex"),
        of: "message-v18-signed-state.json",
    },
    Canonical {
        file: "message-canonical-v18-signed-shard.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-signed-shard.hex"),
        of: "message-v18-signed-shard.json",
    },
    Canonical {
        file: "message-canonical-v18-signed-ext.hex",
        text: include_str!("../../wire-vectors/message-canonical-v18-signed-ext.hex"),
        of: "message-v18-signed-ext.json",
    },
];

/// The content hash of a message: the SHA-256 of its signed bytes, as hex.
struct Hash {
    file: &'static str,
    text: &'static str,
    of: &'static str,
}

const HASHES: &[Hash] = &[
    Hash {
        file: "message-content-hash-v18-unsigned-app.txt",
        text: include_str!("../../wire-vectors/message-content-hash-v18-unsigned-app.txt"),
        of: "message-v18-unsigned-app.json",
    },
    Hash {
        file: "message-content-hash-v18-signed-app.txt",
        text: include_str!("../../wire-vectors/message-content-hash-v18-signed-app.txt"),
        of: "message-v18-signed-app.json",
    },
    Hash {
        file: "message-content-hash-v18-signed-shard.txt",
        text: include_str!("../../wire-vectors/message-content-hash-v18-signed-shard.txt"),
        of: "message-v18-signed-shard.json",
    },
    Hash {
        file: "message-content-hash-v18-signed-ext.txt",
        text: include_str!("../../wire-vectors/message-content-hash-v18-signed-ext.txt"),
        of: "message-v18-signed-ext.json",
    },
];

/// The row named `file`.
fn row_of(file: &str) -> &'static Row {
    ROWS.iter()
        .find(|row| row.file == file)
        .unwrap_or_else(|| panic!("{file} names no row"))
}

/// The message of the row named `file`.
fn message_of(file: &str) -> Message {
    (row_of(file).value)()
}

/// The signed bytes of each message are the hex of its fixture, and the bytes of the parsed wire fixture are the
/// same: what a relay recomputes from the frame is what the author signed.
#[test]
fn the_signed_bytes_of_each_message_are_pinned() {
    let _guard = ::habilis_network_test_tracing::init();
    for canonical in CANONICAL {
        let bytes = message_of(canonical.of).canonical_bytes();
        let expected = canonical
            .text
            .strip_suffix('\n')
            .unwrap_or_else(|| panic!("{} ends with a newline", canonical.file));
        assert_eq!(identity::encode_hex(&bytes), expected, "{}", canonical.file);
        let wire = text_of(row_of(canonical.of));
        let parsed = Message::parse(wire.as_bytes()).expect("the wire fixture parses");
        assert_eq!(
            parsed.canonical_bytes(),
            bytes,
            "{}: parsed bytes",
            canonical.file
        );
    }
}

/// The content hash of each message is the text of its fixture.
#[test]
fn the_content_hash_of_each_message_is_pinned() {
    let _guard = ::habilis_network_test_tracing::init();
    for hash in HASHES {
        let expected = hash
            .text
            .strip_suffix('\n')
            .unwrap_or_else(|| panic!("{} ends with a newline", hash.file));
        assert_eq!(
            message_of(hash.of).content_hash().to_string(),
            expected,
            "{}",
            hash.file
        );
    }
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
        let held_kind = message_of(named).kind;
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
        let text = text_of(row_of(named));
        assert!(
            text.contains(&format!("\"channel\":\"{}\"", channel.label())),
            "{named} does not name the {} channel",
            channel.label()
        );
    }
}

/// The file of a message whose `ts` is one above the bound.
const TIMESTAMP_ABOVE_BOUND_FILE: &str = "message-v18-timestamp-above-bound.json";

/// A message whose `ts` is one above the bound that a JSON integer holds exactly in `JavaScript` is refused by the reader, and the writer
/// refuses to make one; the bound itself, and its negative, are written and read.
#[test]
fn a_timestamp_above_the_bound_is_refused_both_ways() {
    let _guard = ::habilis_network_test_tracing::init();
    let above = without_newline(include_str!(
        "../../wire-vectors/message-v18-timestamp-above-bound.json"
    ));
    assert!(
        Message::parse(above.as_bytes()).is_err(),
        "a ts above the bound is refused"
    );
    let at_bound = above.replace("9007199254740992", "9007199254740991");
    assert!(
        Message::parse(at_bound.as_bytes()).is_ok(),
        "the same message with a ts at the bound is read, so the refusal is the ts"
    );

    let bound = i64::try_from(MAX_SAFE_INTEGER).expect("the bound is an i64");
    for (secs, written) in [
        (bound, true),
        (-bound, true),
        (bound + 1, false),
        (-bound - 1, false),
    ] {
        let mut message = Message::fixture(MessageKind::Ping, "");
        message.timestamp = UnixSecs::from(secs);
        assert_eq!(
            message.serialize().is_ok(),
            written,
            "a ts of {secs}: written or refused"
        );
    }
}

/// The index of a page request is a JSON integer that `JavaScript` holds exactly: the bound is read, one above it is refused, and a request
/// for the page at the bound is written.
#[test]
fn a_page_index_above_the_bound_is_refused() {
    let _guard = ::habilis_network_test_tracing::init();
    let request = without_newline(include_str!(
        "../../wire-vectors/message-v18-slice-page-request.json"
    ));
    let at_bound = request.replace(r#""index":3"#, r#""index":9007199254740991"#);
    let above = request.replace(r#""index":3"#, r#""index":9007199254740992"#);

    assert!(
        Message::parse(at_bound.as_bytes()).is_ok(),
        "the bound is read"
    );
    assert!(
        Message::parse(above.as_bytes()).is_err(),
        "one above the bound is refused"
    );
}
