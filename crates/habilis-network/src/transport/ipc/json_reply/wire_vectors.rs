//! The lines of the IPC socket, pinned by fixture files in `wire-vectors/`.
//!
//! An agent, a shell and a client library read these lines, so a key or a closing newline that moves is a break. One row for each
//! fixture: the reply built from fixed inputs, framed as it goes on the socket, is the text of the file, and the text is one line
//! that parses back to the same JSON.

use std::fs;

use serde_json::Value;

use super::{framed, json_ack, json_error, json_ok, json_ok_msg};
use crate::protocol::messages::Verified;
use crate::protocol::{AuthorKey, Message, MessageId, MessageKind};

/// A fixture file and the reply that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file: one line, with its closing newline.
    text: &'static str,
    /// The reply, from fixed inputs, before the framing.
    value: fn() -> String,
}

/// The id of the message that a send reply names.
fn message_id() -> MessageId {
    MessageId::try_new("00000000-0000-0000-0000-000000000042").expect("a message id")
}

/// The message that a send reply echoes: a frame of the fixtures, from the key `[7; 32]`.
fn message() -> Verified {
    let mut message = Message::fixture(MessageKind::app_broadcast("app_msg"), "hello");
    message.id = message_id();
    Verified::fixture_unchecked(message, AuthorKey::from([7; 32]))
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "ipc-reply-ack.json",
        text: include_str!("../../../../wire-vectors/ipc-reply-ack.json"),
        value: json_ack,
    },
    Row {
        file: "ipc-reply-error.json",
        text: include_str!("../../../../wire-vectors/ipc-reply-error.json"),
        value: || json_error("command too large"),
    },
    Row {
        file: "ipc-reply-ok-id.json",
        text: include_str!("../../../../wire-vectors/ipc-reply-ok-id.json"),
        value: || json_ok("00000000-0000-0000-0000-000000000042"),
    },
    Row {
        file: "ipc-reply-ok-msg.json",
        text: include_str!("../../../../wire-vectors/ipc-reply-ok-msg.json"),
        value: || json_ok_msg(&message_id(), &message()),
    },
];

/// The reply, framed as it goes on the socket, is the text of its fixture, byte for byte.
#[test]
fn each_reply_is_framed_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        assert_eq!(
            framed(&(row.value)()),
            row.text,
            "{} is another line",
            row.file
        );
    }
}

/// The text of a fixture is one line that ends at its one newline, and it parses to the JSON of the reply.
#[test]
fn each_fixture_is_one_line_that_parses_to_its_reply() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let line = row
            .text
            .strip_suffix('\n')
            .unwrap_or_else(|| panic!("{} ends with a newline", row.file));
        assert!(!line.contains('\n'), "{} is more than one line", row.file);
        let decoded: Value = serde_json::from_str(line)
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        let expected: Value =
            serde_json::from_str(&(row.value)()).expect("the reply of a row is JSON");
        assert_eq!(decoded, expected, "{} parses to another JSON", row.file);
        assert!(
            decoded.get("ok").is_some_and(Value::is_boolean),
            "{}: every reply says ok or not",
            row.file
        );
    }
}

/// Every reply fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("ipc-reply-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the reply fixtures and the rows differ");
}
