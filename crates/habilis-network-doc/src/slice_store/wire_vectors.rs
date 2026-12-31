//! The wire forms of a slice, pinned by fixture files in `wire-vectors/`: the body of a slice frame (a value, a
//! tombstone, a pointer to a chunked value), the value of a chunk pointer, the root of the digest of a channel,
//! and the sealed body of a passworded mesh.
//!
//! A body is built by the store from fixed inputs, and the row checks that it is the text of the file; the same
//! text, in a frame that a fixed key signed, is taken by a store, which reads the version and the value that the
//! row names. The digest root is the one of a store that holds two such frames, so it pins the frame hash, the
//! version and the page hash together. The sealed body draws a fresh nonce, so it is decode-only.

use std::fs;

use habilis_network_chunks::Root;
use habilis_network_protocol::messages::Verified;
use habilis_network_protocol::{AuthorKey, Channel, Identity, Message, SymmetricKey, base64url};
use habilis_network_util::clock::Instant;
use serde_json::{Map, Value, json};

use super::{SliceIngest, SliceLimits, SliceStore, worst_frame_overhead};
use crate::{ChunkPointer, wire};

/// A fixture file and the text that a fixed input makes of it.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The text, from fixed inputs.
    value: fn() -> String,
}

/// The identity of the author of the fixtures, by a number.
fn identity(seed: u8) -> Identity {
    Identity::from_seed(&[seed; 32])
}

fn author() -> AuthorKey {
    identity(1).author_key()
}

fn store() -> SliceStore {
    SliceStore::new(
        Channel::State,
        SliceLimits::default(),
        worst_frame_overhead(),
    )
}

/// A value whose keys are out of order in the source: the body writes them sorted.
fn value() -> Map<String, Value> {
    let Value::Object(map) = json!({"status": "busy", "load": {"b": [2, 3], "a": 1}}) else {
        panic!("an object");
    };
    map
}

/// The pointer of the fixtures.
fn pointer() -> ChunkPointer {
    ChunkPointer::new(Root::from_bytes([7; 32]), 100_000, 9)
}

fn body_of(draft: &super::LocalDraft) -> String {
    draft.body().as_str().to_owned()
}

/// The signed frame of `seed` whose body is `body`, on the state channel. The id and the time of the message are the
/// fixed ones of `Message::fixture`: a frame that draws them at random has another hash at each run, and so has the
/// digest of the store that holds it.
fn frame(seed: u8, body: &str) -> Verified {
    Message::fixture(Channel::State.event_kind(), body).sign(&identity(seed))
}

const ROWS: &[Row] = &[
    Row {
        file: "doc-slice-body-v1-value.json",
        text: include_str!("../../wire-vectors/doc-slice-body-v1-value.json"),
        value: || {
            let draft = store()
                .prepare_local(&author(), value(), Instant::now())
                .expect("the value fits");
            body_of(&draft)
        },
    },
    Row {
        file: "doc-slice-body-v1-leave.json",
        text: include_str!("../../wire-vectors/doc-slice-body-v1-leave.json"),
        // A tombstone is a slice whose value is null: the author is gone.
        value: || {
            let draft = store()
                .prepare_leave(&author(), Instant::now())
                .expect("a farewell");
            body_of(&draft)
        },
    },
    Row {
        file: "doc-slice-body-v1-pointer.json",
        text: include_str!("../../wire-vectors/doc-slice-body-v1-pointer.json"),
        value: || {
            let draft = store()
                .prepare_pointer(&author(), pointer(), Map::new(), Instant::now())
                .expect("a pointer");
            body_of(&draft)
        },
    },
    Row {
        file: "doc-chunk-pointer-v1-value.json",
        text: include_str!("../../wire-vectors/doc-chunk-pointer-v1-value.json"),
        value: || pointer().to_value().to_string(),
    },
    Row {
        file: "doc-channel-digest-v1-root.json",
        text: include_str!("../../wire-vectors/doc-channel-digest-v1-root.json"),
        // The digest of a store with two slices: each row is a key, a version and the hash of the signed frame.
        value: || {
            let mut held = store();
            for seed in [1, 2] {
                let body = format!(r#"{{"value":{{"n":{seed}}},"version":{seed}}}"#);
                let applied = held.ingest(&frame(seed, &body), true, Instant::now());
                assert!(matches!(applied, SliceIngest::Applied), "a slice is taken");
            }
            serde_json::to_string(&held.digest()).expect("a root serializes")
        },
    },
];

/// The sealed body: produced once, with the channel key of these fixtures, from a body of the store.
const SEALED: &str = include_str!("../../wire-vectors/doc-sealed-body-v2-enc.json");

/// The channel key of the sealed fixture.
fn channel_key() -> SymmetricKey {
    SymmetricKey::from([9; 32])
}

/// The text that the sealed fixture holds.
const SEALED_PLAINTEXT: &str = r#"{"value":{"n":1},"version":4}"#;

fn text_of(text: &'static str) -> &'static str {
    text.strip_suffix('\n')
        .expect("a fixture ends with a newline")
}

/// Each form is the text of its fixture, byte for byte.
#[test]
fn each_slice_form_is_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        assert_eq!(
            (row.value)(),
            text_of(row.text),
            "{} is another text",
            row.file
        );
    }
}

/// A frame that carries each body is taken by a store, which reads the version and the value that the fixture says.
#[test]
fn a_store_reads_each_body_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut held = store();
    let key = identity(1).author_key();
    let value_taken = held.ingest(&frame(1, text_of(ROWS[0].text)), true, Instant::now());
    assert!(
        matches!(value_taken, SliceIngest::Applied),
        "the value is taken"
    );
    assert_eq!(held.version(&key), Some(1), "the version of the value");
    assert_eq!(
        held.value(&key),
        Some(&Value::Object(value())),
        "the value of the slice"
    );

    let mut gone = store();
    let leave_taken = gone.ingest(&frame(1, text_of(ROWS[1].text)), true, Instant::now());
    assert!(
        matches!(leave_taken, SliceIngest::Applied),
        "the tombstone is taken"
    );
    assert_eq!(
        gone.value(&key),
        Some(&Value::Null),
        "a tombstone has no value"
    );

    let mut pointing = store();
    let pointer_taken = pointing.ingest(&frame(1, text_of(ROWS[2].text)), true, Instant::now());
    assert!(
        matches!(pointer_taken, SliceIngest::Applied),
        "the pointer is taken"
    );
    assert_eq!(
        pointing.pointer(&key),
        Some(&pointer()),
        "the pointer of the slice"
    );
    assert_eq!(
        ChunkPointer::parse(&serde_json::from_str(text_of(ROWS[3].text)).expect("JSON")),
        Some(pointer()),
        "the value of a pointer parses back"
    );
}

/// The sealed body opens with the channel key to its text, and is the envelope `{"k":"enc","d":<Base64>}` of a nonce,
/// the text and a tag; a plain body does not pass on a passworded mesh.
#[test]
fn the_sealed_body_fixture_opens_to_its_text_and_has_its_shape() {
    let _guard = ::habilis_network_test_tracing::init();
    let sealed = text_of(SEALED);

    let opened = wire::decrypt_body(sealed, Some(&channel_key()));

    assert_eq!(opened.as_deref(), Some(SEALED_PLAINTEXT), "the body opens");
    let envelope: Value = serde_json::from_str(sealed).expect("the envelope is JSON");
    let fields = envelope.as_object().expect("an object");
    let mut names: Vec<&str> = Vec::new();
    for name in fields.keys() {
        names.push(name);
    }
    assert_eq!(names, ["d", "k"], "the fields of the envelope");
    assert!(
        sealed.starts_with(r#"{"k":"enc","d":""#),
        "the order of the fields"
    );
    assert_eq!(envelope["k"], "enc", "the tag of the envelope");
    let data = base64url::decode(envelope["d"].as_str().expect("a text"));
    assert_eq!(
        data.expect("Base64").len(),
        12 + SEALED_PLAINTEXT.len() + 16,
        "the blob is a nonce, the text and a tag"
    );
    assert!(
        wire::decrypt_body(sealed, None).is_none(),
        "no key, no text"
    );
    assert!(
        wire::decrypt_body(SEALED_PLAINTEXT, Some(&channel_key())).is_none(),
        "a plain body does not pass on a passworded mesh"
    );
}

/// Every doc fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        files.push(entry.file_name().to_string_lossy().into_owned());
    }
    files.sort();
    let mut rows: Vec<String> = vec!["doc-sealed-body-v2-enc.json".to_owned()];
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the doc fixtures and the rows differ");
}
