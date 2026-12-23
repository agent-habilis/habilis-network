//! The wire form of the session state file, pinned by fixture files in `wire-vectors/`.
//!
//! A reader of the file (a statusline, a skill, a readiness gate) parses it, so a key that moves is a break. One row for each
//! fixture: the file built from fixed inputs, with the pid and the clock passed in, and the text of the fixture. A row checks both
//! ways: the file encodes to the text, and the text decodes to the fields that the file was built from.

use std::path::PathBuf;
use std::{env, fs, process};

use serde_json::{Map, Value, json};

use super::{MeshId, MeshName, Nickname, StateFile};
use crate::protocol::AuthorKey;
use crate::util::js_number::MAX_SAFE_INTEGER;
use crate::util::unix_secs::UnixSecs;

/// A fixture file and the state file that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The state file, from fixed inputs.
    value: fn() -> StateFile,
    /// The peer count and the ready flag of the write.
    write: (usize, bool),
    /// The pid of the daemon and the time of the write.
    clock: (u32, i64),
}

/// A path that no daemon uses: a state file removes its file when it drops.
fn unused_path() -> PathBuf {
    env::temp_dir().join(format!(
        "habilis-network-wire-vector-{}.json",
        process::id()
    ))
}

/// A state file with only the keys that every daemon writes.
fn bare() -> StateFile {
    StateFile::new(
        unused_path(),
        &MeshId::from("abcd"),
        &Nickname::from("treat-empire"),
        &MeshName::try_new("cool-team").expect("a mesh name"),
        &AuthorKey::from([0xab; 32]),
    )
}

/// A state file of a topic gossip with an owner, and with fields of the application: one that the daemon owns (it must not
/// replace the key of the daemon) and two that are the application's, written out of order.
fn full() -> StateFile {
    let file = bare()
        .topic(Some("https://example.org/room?x=1"))
        .owner_pid(Some(4321));
    let mut fields = Map::new();
    fields.insert("port".into(), json!(7077));
    fields.insert("nickname".into(), json!("an impostor"));
    fields.insert("token".into(), json!("s3cret"));
    file.set_discovery(fields);
    file
}

/// A state file of a run that a newer run of its member replaced. It counts no peer, whatever the write passes.
fn superseded() -> StateFile {
    let mut file = bare();
    file.mark_superseded(1_776_720_600_000_000);
    file
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "state-file-bare.json",
        text: include_str!("../../../wire-vectors/state-file-bare.json"),
        value: bare,
        write: (1, false),
        clock: (34299, 1_776_720_604),
    },
    Row {
        file: "state-file-full.json",
        text: include_str!("../../../wire-vectors/state-file-full.json"),
        value: full,
        write: (3, true),
        clock: (34299, 1_776_720_604),
    },
    Row {
        file: "state-file-superseded.json",
        text: include_str!("../../../wire-vectors/state-file-superseded.json"),
        value: superseded,
        write: (3, true),
        clock: (34299, 1_776_720_604),
    },
];

/// The text of a fixture: the file less its one closing newline.
fn text_of(row: &Row) -> &'static str {
    row.text
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("{} ends with a newline", row.file))
}

/// The state file encodes to the text of its fixture, byte for byte, newline included.
#[test]
fn each_state_file_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let (peer_count, ready) = row.write;
        let (pid, now) = row.clock;
        let bytes = (row.value)()
            .document(peer_count, ready, pid, UnixSecs::from(now))
            .expect("the fixture state file serializes");
        let text = String::from_utf8(bytes).expect("a state file is UTF-8 JSON");
        assert_eq!(text, row.text, "{} encodes to another text", row.file);
    }
}

/// The text of a fixture decodes to the fields that the state file was built from: every key that a daemon writes, by name, and no
/// key besides the fields of the application.
#[test]
fn each_fixture_decodes_to_the_fields_it_was_built_from() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let decoded: Map<String, Value> = serde_json::from_str(text_of(row))
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        let file = (row.value)();
        let StateFile {
            path: _,
            base: _,
            mesh,
            name,
            nickname,
            pubkey,
            topic,
            owner_pid,
            discovery: _,
            write_failing: _,
            key_lock: _,
            keeps_identity: _,
            superseded_by,
        } = &file;
        let (peer_count, ready) = row.write;
        let (pid, now) = row.clock;
        assert_eq!(decoded["gossip"], json!(mesh), "{}: gossip", row.file);
        assert_eq!(decoded["name"], json!(name), "{}: name", row.file);
        assert_eq!(
            decoded["nickname"],
            json!(nickname),
            "{}: nickname",
            row.file
        );
        assert_eq!(decoded["pubkey"], json!(pubkey), "{}: pubkey", row.file);
        assert_eq!(
            decoded.get("topic"),
            topic.as_ref().map(|topic| json!(topic)).as_ref(),
            "{}: topic",
            row.file
        );
        assert_eq!(
            decoded.get("owner_pid"),
            owner_pid.map(|owner| json!(owner)).as_ref(),
            "{}: owner_pid",
            row.file
        );
        assert_eq!(decoded["pid"], json!(pid), "{}: pid", row.file);
        assert_eq!(decoded["ready"], json!(ready), "{}: ready", row.file);
        assert_eq!(
            decoded["peer_count"],
            json!(superseded_by.map_or(peer_count, |_| 0)),
            "{}: peer_count",
            row.file
        );
        assert_eq!(
            decoded.get("superseded_by"),
            superseded_by.map(|run| json!(run)).as_ref(),
            "{}: superseded_by",
            row.file
        );
        assert_eq!(
            decoded["last_updated"],
            json!(now),
            "{}: last_updated",
            row.file
        );
    }
}

/// The keys come out in sorted order, so two writes of one file are one text: the build of `serde_json` has no `preserve_order`.
#[test]
fn the_keys_of_the_document_are_sorted() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let decoded: Map<String, Value> =
            serde_json::from_str(text_of(row)).expect("a state file parses");
        let keys: Vec<&String> = decoded.keys().collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(
            keys, sorted,
            "{}: the keys of the file are not sorted",
            row.file
        );
    }
}

/// Every state file fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("state-file-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the state file fixtures and the rows differ");
}

/// The peer count goes to a status line as a JSON number: above the largest integer that `JavaScript` holds exactly it reads as that integer.
#[test]
fn a_peer_count_above_the_largest_javascript_integer_is_written_as_the_bound() {
    let _guard = ::habilis_network_test_tracing::init();
    let row = ROWS.first().expect("a row");

    let bytes = (row.value)()
        .document(usize::MAX, true, 1, UnixSecs::from(0))
        .expect("the state file serializes");

    let decoded: Map<String, Value> = serde_json::from_slice(&bytes).expect("a state file is JSON");
    assert_eq!(
        decoded["peer_count"],
        json!(MAX_SAFE_INTEGER),
        "the count saturates at the bound"
    );
}
