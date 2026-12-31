//! The sealed forms, pinned by fixture files in `wire-vectors/`.
//!
//! A seal draws a fresh key and a fresh nonce, so the bytes of two seals of one text are never the same, and no
//! row can ask the code to encode to a fixed file. Each fixture is a sealed form that was produced once and checked
//! in: the row opens it with a fixed key to a fixed text, which pins the decoding side of the form (the label, the
//! associated data, the nonce and tag layout, the envelope fields), and asserts its shape, which pins the encoding
//! side that the code cannot reproduce.

use std::fs;

use serde_json::Value;

use super::{open_symmetric, unseal_from_body};
use crate::base64url;
use crate::crypto::SymmetricKey;
use crate::identity::{self, Identity};
use crate::messages::MessageBody;

/// The text that both fixtures hold.
const PLAINTEXT: &str = "a sealed secret";

/// The key of the symmetric fixture.
fn key() -> SymmetricKey {
    SymmetricKey::from([11; 32])
}

/// The identity that the envelope fixture is sealed to.
fn recipient() -> Identity {
    Identity::from_seed(&[2; 32])
}

/// The text of a fixture: the file less its one closing newline.
fn text_of(text: &'static str) -> &'static str {
    text.strip_suffix('\n')
        .expect("a fixture ends with a newline")
}

const ENVELOPE: &str = include_str!("../../wire-vectors/seal-envelope-v2-directed.json");
const SYMMETRIC: &str = include_str!("../../wire-vectors/seal-symmetric-v1-blob.hex");

/// The envelope of a directed body opens with the secret of its recipient to the text that was sealed, and has
/// the fields of its form: the version, the ephemeral key (32 bytes), the nonce (12) and the ciphertext (the text
/// and a tag of 16), each in URL-safe Base64 with no padding.
#[test]
fn the_envelope_fixture_opens_to_its_text_and_has_its_shape() {
    let _guard = ::habilis_network_test_tracing::init();
    let body = MessageBody::try_new(text_of(ENVELOPE)).expect("the fixture is a valid body");

    let opened = unseal_from_body(&recipient().seal_secret(), &body).expect("the fixture opens");

    assert_eq!(opened, PLAINTEXT, "the envelope opens to its text");
    let envelope: Value = serde_json::from_str(body.as_str()).expect("the envelope is JSON");
    let fields = envelope.as_object().expect("the envelope is an object");
    let mut names: Vec<&str> = Vec::new();
    for name in fields.keys() {
        names.push(name);
    }
    assert_eq!(names, ["ct", "epk", "n", "v"], "the fields of the envelope");
    let mut order: Vec<Option<usize>> = Vec::new();
    for field in ["\"v\"", "\"epk\"", "\"n\"", "\"ct\""] {
        order.push(body.as_str().find(field));
    }
    assert!(
        order.windows(2).all(|pair| pair[0] < pair[1]),
        "the fields are written in the order v, epk, n, ct: {order:?}"
    );
    let decode = |field: &str| {
        let text = envelope[field].as_str().expect("a text field");
        base64url::decode(text).expect("the field is Base64")
    };
    assert_eq!(decode("epk").len(), 32, "the ephemeral key has 32 bytes");
    assert_eq!(decode("n").len(), 12, "the nonce has 12 bytes");
    assert_eq!(
        decode("ct").len(),
        PLAINTEXT.len() + 16,
        "the ciphertext is the text and a tag of 16 bytes"
    );
    let stranger = Identity::from_seed(&[3; 32]);
    assert!(
        unseal_from_body(&stranger.seal_secret(), &body).is_err(),
        "another recipient does not open it"
    );
}

/// The blob of a body sealed with the key of a mesh opens with that key to the text that was sealed, and is the
/// nonce (12 bytes), the text and a tag (16).
#[test]
fn the_symmetric_fixture_opens_to_its_text_and_has_its_shape() {
    let _guard = ::habilis_network_test_tracing::init();
    let blob = identity::decode_hex(text_of(SYMMETRIC)).expect("the fixture is lowercase hex");

    let opened = open_symmetric(&key(), &blob).expect("the fixture opens");

    assert_eq!(opened, PLAINTEXT.as_bytes(), "the blob opens to its text");
    assert_eq!(
        blob.len(),
        12 + PLAINTEXT.len() + 16,
        "the blob is a nonce, the text and a tag"
    );
    assert!(
        open_symmetric(&SymmetricKey::from([12; 32]), &blob).is_err(),
        "another key does not open it"
    );
}

/// Every seal fixture of the folder is named here, and every name is a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("seal-") {
            files.push(name);
        }
    }
    files.sort();
    assert_eq!(
        files,
        [
            "seal-envelope-v2-directed.json",
            "seal-symmetric-v1-blob.hex"
        ],
        "the seal fixtures and the rows differ"
    );
}
