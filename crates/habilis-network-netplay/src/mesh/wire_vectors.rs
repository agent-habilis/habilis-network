//! The wire forms of the lobby and the tags that carry the session, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! A row names a fixture, holds its text, and builds the value from fixed inputs. A row that fails prints the text it got, to paste into the
//! fixture, with a line in `WIRE-CHANGES.md`.

use habilis_network::protocol::{AuthorKey, Nickname};

use super::lobby::{Epoch, LobbyMessage, SessionId, session_id_for};
use super::rollback_driver::{LOBBY_TAG, ROLLBACK_TAG};

/// One vector: the fixture file, its text, and the value that it is the wire form of, built from fixed inputs.
struct Row<Value> {
    file: &'static str,
    text: &'static str,
    value: fn() -> Value,
}

/// A fixture holds one line and a single trailing newline, and nothing else is trimmed.
fn line(text: &'static str) -> &'static str {
    text.strip_suffix('\n')
        .expect("a fixture ends with one newline")
}

fn key(byte: u8) -> AuthorKey {
    AuthorKey::from([byte; 32])
}

const MESSAGES: &[Row<LobbyMessage>] = &[
    Row {
        file: "lobby-present.json",
        text: include_str!("../../wire-vectors/lobby-present.json"),
        value: || LobbyMessage::Present {
            nick: Nickname::try_new("alice").expect("a valid nickname"),
        },
    },
    Row {
        file: "lobby-start.json",
        text: include_str!("../../wire-vectors/lobby-start.json"),
        value: || LobbyMessage::Start {
            epoch: Epoch::new(2),
            session_id: SessionId::new(12_345),
            players: vec![key(0xaa), key(0xbb)],
        },
    },
];

/// The fixture of each lobby message by a match with no wildcard: a new message fails to compile until it has a vector.
fn vector_of(message: &LobbyMessage) -> &'static str {
    match message {
        LobbyMessage::Present { .. } => "lobby-present.json",
        LobbyMessage::Start { .. } => "lobby-start.json",
    }
}

#[test]
fn a_lobby_message_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in MESSAGES {
        let fixture = line(text);
        let value = value();

        assert_eq!(
            vector_of(&value),
            *file,
            "{file}: the row is the one of its kind"
        );
        let written = serde_json::to_string(&value).expect("a lobby message serializes");
        assert_eq!(
            written, fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );

        let read: LobbyMessage =
            serde_json::from_str(fixture).expect("the fixture is a lobby message");
        assert_eq!(read, value, "{file}: the fixture reads back as the value");
    }
}

/// The tags of the two kinds of frame, and the session id that every peer derives alike for fixed players.
const CONSTANTS: &[Row<String>] = &[Row {
    file: "constants.txt",
    text: include_str!("../../wire-vectors/constants.txt"),
    value: || {
        let session = session_id_for(&[key(0xaa), key(0xbb)], &key(0xaa), Epoch::new(2));
        format!(
            "ROLLBACK_TAG\t{ROLLBACK_TAG}\nLOBBY_TAG\t{LOBBY_TAG}\nSESSION_ID\t{}",
            serde_json::to_string(&session).expect("an id serializes")
        )
    },
}];

#[test]
fn the_tags_and_the_session_id_are_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in CONSTANTS {
        assert_eq!(
            value(),
            line(text),
            "{file}: the text it is written as, to paste into the fixture"
        );
    }
}
