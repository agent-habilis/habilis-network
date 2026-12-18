//! The text of the invite tickets, pinned by fixture files in `wire-vectors/`.
//!
//! The first two rows are encoded and decoded from fixed fields: a ticket whose fields are bytes with no
//! meaning, and a plain invite that a fixed issuer key signed (the signature is deterministic). The third fixture is
//! a passworded invite: the root in it is sealed, a seal draws a fresh nonce, and the code cannot reproduce the
//! file, so it is decode-only: it decodes to its fields, and opens to its fixed root with its fixed password.

use std::fs;

use iroh_base::SecretKey;

use super::{InviteTicket, signing_bytes};
use crate::crypto::{Password, SymmetricKey};
use crate::meshes::LockedMesh;
use habilis_network_util::unix_secs::UnixSecs;

/// A fixture file and the invite that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The invite, from fixed inputs.
    value: fn() -> InviteTicket,
}

/// The key that issues the invites of the fixtures.
fn issuer() -> SecretKey {
    SecretKey::from_bytes(&[9; 32])
}

/// The root of the invite-only mesh of the fixtures.
fn root() -> SymmetricKey {
    SymmetricKey::from([5; 32])
}

/// The invite-only mesh that the invites of the fixtures are for: the id of the mesh-id fixture, whose issuer is
/// the public key of [`issuer`].
fn mesh() -> LockedMesh {
    let text = include_str!("../../../wire-vectors/mesh-id-v2-invite-only.txt");
    text.trim_end()
        .parse()
        .expect("the invite-only id of the fixtures parses")
}

/// The password of the passworded invite.
fn password() -> Password {
    Password::new("hunter2".to_owned())
}

const ROWS: &[Row] = &[
    Row {
        file: "invite-v2-fields.txt",
        text: include_str!("../../../wire-vectors/invite-v2-fields.txt"),
        // Fields with no meaning, so the encoding needs no key and no clock.
        value: || InviteTicket {
            mesh_hash: "fixed-mesh-hash".to_owned(),
            expiry: UnixSecs::from(1_700_000_000),
            password: true,
            signature: [5; 64],
            root_field: vec![6; 32],
        },
    },
    Row {
        file: "invite-v2-signed-plain.txt",
        text: include_str!("../../../wire-vectors/invite-v2-signed-plain.txt"),
        value: || {
            let mesh_hash = mesh().encode();
            let signature =
                issuer().sign(&signing_bytes(&mesh_hash, &root(), UnixSecs::ZERO, false));
            InviteTicket {
                mesh_hash,
                expiry: UnixSecs::ZERO,
                password: false,
                signature: signature.to_bytes(),
                root_field: root().as_bytes().to_vec(),
            }
        },
    },
];

/// The passworded invite: produced once, with the issuer key, the root and the password of these fixtures.
const PASSWORDED: &str = include_str!("../../../wire-vectors/invite-v2-signed-password.txt");

/// The text of a fixture: the file less its one closing newline.
fn text_of(text: &'static str) -> &'static str {
    text.strip_suffix('\n')
        .expect("a fixture ends with a newline")
}

/// The invite encodes to the text of its fixture, byte for byte.
#[test]
fn each_invite_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        assert_eq!(
            (row.value)().encode(),
            text_of(row.text),
            "{} encodes to another text",
            row.file
        );
    }
}

/// The text of a fixture decodes to the invite, field by field: a new field of the ticket fails to compile here
/// until its fixtures have it.
#[test]
fn each_fixture_decodes_to_its_invite() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let decoded = InviteTicket::decode(text_of(row.text))
            .unwrap_or_else(|error| panic!("{} does not decode: {error:?}", row.file));
        let InviteTicket {
            mesh_hash,
            expiry,
            password,
            signature,
            root_field,
        } = (row.value)();
        assert_eq!(decoded.mesh_hash, mesh_hash, "{}: mesh hash", row.file);
        assert_eq!(decoded.expiry, expiry, "{}: expiry", row.file);
        assert_eq!(decoded.password, password, "{}: password", row.file);
        assert_eq!(decoded.signature, signature, "{}: signature", row.file);
        assert_eq!(decoded.root_field, root_field, "{}: root", row.file);
    }
}

/// The signed plain invite redeems: its signature verifies against the issuer of the mesh that the invite names,
/// and the mesh that comes out derives from the root of the invite.
#[test]
fn the_signed_plain_invite_redeems_to_the_mesh_of_its_root() {
    let _guard = ::habilis_network_test_tracing::init();
    let ticket = InviteTicket::decode(text_of(ROWS[1].text)).expect("the fixture decodes");

    let redeemed = ticket.redeem(None).expect("the invite redeems");

    assert_eq!(
        redeemed.topic_id(),
        mesh().redeem_with(root()).topic_id(),
        "the redeemed mesh derives from the root of the invite"
    );
}

/// The passworded invite decodes to the fields that it was made with, and its root, sealed under the key that the
/// password stretches to, opens with the password to the root of the fixtures: the redeemed mesh is the mesh of
/// that root. Another password, and none, do not open it.
#[test]
fn the_passworded_invite_opens_with_its_password_to_its_root() {
    let _guard = ::habilis_network_test_tracing::init();
    let ticket = InviteTicket::decode(text_of(PASSWORDED)).expect("the fixture decodes");

    assert!(ticket.requires_password(), "the password flag is set");
    assert_eq!(ticket.mesh_hash, mesh().encode(), "the mesh hash");
    assert_eq!(ticket.expiry, UnixSecs::ZERO, "no expiry");
    assert_eq!(
        ticket.root_field.len(),
        12 + 32 + 16,
        "the sealed root is a nonce, the root and a tag"
    );
    let redeemed = ticket
        .redeem(Some(&password()))
        .expect("the password opens the invite");
    assert_eq!(
        redeemed.topic_id(),
        mesh().redeem_with(root()).topic_id(),
        "the redeemed mesh derives from the root of the invite"
    );
    let wrong = Password::new("wrong".to_owned());
    assert!(ticket.redeem(Some(&wrong)).is_err(), "another password");
    assert!(ticket.redeem(None).is_err(), "no password");
}

/// Every invite fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("invite-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = vec!["invite-v2-signed-password.txt".to_owned()];
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the invite fixtures and the rows differ");
}
