//! The identity forms that peers must compute alike, pinned by fixture files in `wire-vectors/`: the text of a proof
//! of a session, the bytes that the identity signs, the member key of a mesh and the key that peers seal to.
//!
//! One row for each form: a value built from a fixed seed, and the text of the file. The signature of the proof is
//! deterministic, so its text is fixed too.

use std::fs;

use habilis_network_util::js_number::JsUint;

use crate::AuthorKey;
use crate::identity::{self, Identity, IdentityProof};

/// A fixture file and the text that a fixed identity makes of it.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The text, from fixed inputs.
    value: fn() -> String,
}

/// The identity of the fixtures.
fn alice() -> Identity {
    Identity::from_seed(&[1; 32])
}

/// The session key that the identity proves, the key `7` of the other fixtures.
fn session() -> AuthorKey {
    AuthorKey::from_bytes([7; 32])
}

/// The proof of the fixtures: `alice` proves the session as `alice-bot` on the mesh `test`, in run 5.
fn proof() -> IdentityProof {
    alice().prove(&session(), "alice-bot", "test", JsUint::from(5))
}

const ROWS: &[Row] = &[
    Row {
        file: "identity-proof-v2-text.txt",
        text: include_str!("../../wire-vectors/identity-proof-v2-text.txt"),
        value: || proof().encode(),
    },
    Row {
        file: "identity-proof-v2-signed-bytes.hex",
        text: include_str!("../../wire-vectors/identity-proof-v2-signed-bytes.hex"),
        value: || {
            identity::encode_hex(&identity::proof_bytes(
                &session(),
                "alice-bot",
                "test",
                JsUint::from(5),
            ))
        },
    },
    Row {
        file: "identity-public-key.hex",
        text: include_str!("../../wire-vectors/identity-public-key.hex"),
        value: || identity::encode_hex(alice().public().as_bytes()),
    },
    Row {
        file: "identity-member-key-v1-public.hex",
        text: include_str!("../../wire-vectors/identity-member-key-v1-public.hex"),
        // The key that alice shows on one mesh: derived from her seed and the id of the mesh.
        value: || identity::encode_hex(alice().for_mesh("test").public().as_bytes()),
    },
    Row {
        file: "identity-x25519-enc-v1-public.hex",
        text: include_str!("../../wire-vectors/identity-x25519-enc-v1-public.hex"),
        // The key that peers seal a directed frame to, derived from the identity seed under its own label.
        value: || identity::encode_hex(alice().seal_public().as_bytes()),
    },
];

/// The text of a fixture: the file less its one closing newline.
fn text_of(row: &Row) -> &'static str {
    row.text
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("{} ends with a newline", row.file))
}

/// Each form is the text of its fixture, byte for byte.
#[test]
fn each_identity_form_is_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        assert_eq!((row.value)(), text_of(row), "{} is another text", row.file);
    }
}

/// The text of the proof decodes to the proof, field by field, and the proof verifies for the session, the
/// nickname and the mesh that it names.
#[test]
fn the_proof_text_decodes_to_the_proof() {
    let _guard = ::habilis_network_test_tracing::init();
    let row = ROWS
        .iter()
        .find(|row| row.file == "identity-proof-v2-text.txt")
        .expect("the row of the proof");
    let decoded = IdentityProof::decode(text_of(row)).expect("the fixture text is a proof");
    let IdentityProof {
        identity,
        run,
        signature,
    } = proof();
    assert_eq!(decoded.identity, identity, "identity");
    assert_eq!(decoded.run, run, "run");
    assert_eq!(decoded.signature, signature, "signature");
    assert!(
        identity::verify_proof(&decoded, &session(), "alice-bot", "test"),
        "the proof of the fixture verifies"
    );
}

/// Every identity fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("identity-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the identity fixtures and the rows differ");
}
