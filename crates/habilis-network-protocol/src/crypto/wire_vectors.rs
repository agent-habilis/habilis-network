//! The derivations that every peer must compute alike, pinned by fixture files in `wire-vectors/`: the seed of a
//! topic string, each labelled secret of a seed, the topic id, the rendezvous endpoint and its ports, the key that
//! a password stretches to, and the token of a passworded ticket.
//!
//! One row for each: the value from a fixed seed, secret and password, and the text of the file. A change of one
//! derivation makes peers of two builds derive another topic or another rendezvous, so they never meet.

use std::fs;

use super::{
    Keying, Password, Seed, SymmetricKey, TicketAuth, TicketSecret, derive_secret, derive_topic_id,
    door_secret, invite_wrap_key, password_verifier, rendezvous_id, rendezvous_ports,
    stretch_mesh_password, topic_seed,
};
use crate::identity;
use crate::meshes::MeshName;

/// A fixture file and the text that a derivation makes of it.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The text, from fixed inputs.
    value: fn() -> String,
}

/// The wire seed of the fixtures.
fn seed() -> Seed {
    Seed::new([7; 32])
}

/// The derivation secret of an invite-only mesh, in the fixtures.
fn root() -> SymmetricKey {
    SymmetricKey::from([5; 32])
}

fn hex(bytes: &[u8]) -> String {
    identity::encode_hex(bytes)
}

/// The labelled secret of the seed of the fixtures, as hex.
fn labelled(label: &[u8]) -> String {
    hex(derive_secret(seed().as_bytes(), label).as_slice())
}

fn name() -> MeshName {
    MeshName::try_new("test").expect("the literal \"test\" is a valid mesh name")
}

/// The ports of a ladder, comma by comma.
fn ports(ports: [u16; 8]) -> String {
    let texts = ports.map(|port| port.to_string());
    texts.join(",")
}

/// The id of the door on the relay that `url` names.
fn door_id(source: Keying<'_>, url: &str) -> String {
    let relay: iroh_base::RelayUrl = url.parse().expect("the literal is a valid relay URL");
    door_secret(source, &relay).public().to_string()
}

fn password() -> Password {
    Password::new("hunter2".to_owned())
}

const ROWS: &[Row] = &[
    Row {
        file: "crypto-topic-seed-v1-plain.hex",
        text: include_str!("../../wire-vectors/crypto-topic-seed-v1-plain.hex"),
        value: || hex(topic_seed("habilis-network").as_bytes()),
    },
    Row {
        file: "crypto-topic-seed-v1-trimmed-not-folded.hex",
        text: include_str!("../../wire-vectors/crypto-topic-seed-v1-trimmed-not-folded.hex"),
        // The string is trimmed and nothing else: its case and its slashes are part of the seed.
        value: || hex(topic_seed("  Chat/Room \n").as_bytes()),
    },
    Row {
        file: "crypto-derive-secret-v2-topic.hex",
        text: include_str!("../../wire-vectors/crypto-derive-secret-v2-topic.hex"),
        value: || labelled(b"topic"),
    },
    Row {
        file: "crypto-derive-secret-v2-rendezvous.hex",
        text: include_str!("../../wire-vectors/crypto-derive-secret-v2-rendezvous.hex"),
        value: || labelled(b"rendezvous"),
    },
    Row {
        file: "crypto-derive-secret-v2-port.hex",
        text: include_str!("../../wire-vectors/crypto-derive-secret-v2-port.hex"),
        value: || labelled(b"port"),
    },
    Row {
        file: "crypto-derive-secret-v2-state-doc.hex",
        text: include_str!("../../wire-vectors/crypto-derive-secret-v2-state-doc.hex"),
        value: || labelled(b"state-doc"),
    },
    Row {
        file: "crypto-derive-secret-v2-meta-doc.hex",
        text: include_str!("../../wire-vectors/crypto-derive-secret-v2-meta-doc.hex"),
        value: || labelled(b"meta-doc"),
    },
    Row {
        file: "crypto-derive-secret-v2-broadcast.hex",
        text: include_str!("../../wire-vectors/crypto-derive-secret-v2-broadcast.hex"),
        value: || labelled(b"broadcast"),
    },
    Row {
        file: "crypto-derive-secret-v2-password-verify.hex",
        text: include_str!("../../wire-vectors/crypto-derive-secret-v2-password-verify.hex"),
        value: || labelled(b"password-verify"),
    },
    Row {
        file: "crypto-topic-id-v2-wire-seed.hex",
        text: include_str!("../../wire-vectors/crypto-topic-id-v2-wire-seed.hex"),
        value: || {
            let topic = derive_topic_id(Keying::Wire(&seed()), &name(), b"fixed-config-bytes");
            hex(topic.as_bytes())
        },
    },
    Row {
        file: "crypto-topic-id-v2-secret-key.hex",
        text: include_str!("../../wire-vectors/crypto-topic-id-v2-secret-key.hex"),
        value: || {
            let topic = derive_topic_id(Keying::Secret(&root()), &name(), b"fixed-config-bytes");
            hex(topic.as_bytes())
        },
    },
    Row {
        file: "crypto-rendezvous-id-v2-wire-seed.hex",
        text: include_str!("../../wire-vectors/crypto-rendezvous-id-v2-wire-seed.hex"),
        value: || rendezvous_id(Keying::Wire(&seed())).to_string(),
    },
    Row {
        file: "crypto-rendezvous-id-v2-secret-key.hex",
        text: include_str!("../../wire-vectors/crypto-rendezvous-id-v2-secret-key.hex"),
        value: || rendezvous_id(Keying::Secret(&root())).to_string(),
    },
    Row {
        file: "crypto-rendezvous-ports-v2-wire-seed.txt",
        text: include_str!("../../wire-vectors/crypto-rendezvous-ports-v2-wire-seed.txt"),
        value: || ports(rendezvous_ports(Keying::Wire(&seed()))),
    },
    Row {
        file: "crypto-rendezvous-ports-v2-secret-key.txt",
        text: include_str!("../../wire-vectors/crypto-rendezvous-ports-v2-secret-key.txt"),
        value: || ports(rendezvous_ports(Keying::Secret(&root()))),
    },
    Row {
        file: "crypto-door-id-v1-wire-seed.hex",
        text: include_str!("../../wire-vectors/crypto-door-id-v1-wire-seed.hex"),
        value: || door_id(Keying::Wire(&seed()), "https://relay.example/?token=t"),
    },
    Row {
        file: "crypto-door-id-v1-secret-key.hex",
        text: include_str!("../../wire-vectors/crypto-door-id-v1-secret-key.hex"),
        value: || door_id(Keying::Secret(&root()), "http://relay.example:8080/path"),
    },
    Row {
        file: "crypto-password-v2-stretch.hex",
        text: include_str!("../../wire-vectors/crypto-password-v2-stretch.hex"),
        value: || hex(stretch_mesh_password(&password(), &seed()).as_bytes()),
    },
    Row {
        file: "crypto-password-v2-verifier.hex",
        text: include_str!("../../wire-vectors/crypto-password-v2-verifier.hex"),
        value: || {
            let key = stretch_mesh_password(&password(), &seed());
            hex(&password_verifier(&key))
        },
    },
    Row {
        file: "crypto-password-v2-invite-wrap-key.hex",
        text: include_str!("../../wire-vectors/crypto-password-v2-invite-wrap-key.hex"),
        value: || hex(invite_wrap_key(&password(), &seed()).as_bytes()),
    },
    Row {
        file: "crypto-ticket-token-v1-blob.hex",
        text: include_str!("../../wire-vectors/crypto-ticket-token-v1-blob.hex"),
        // The stretched token of a passworded blob ticket, for a fixed secret: a change breaks each passworded
        // ticket that exists outside the code.
        value: || {
            let secret = TicketSecret::from([3; 32]);
            let auth = TicketAuth::blob(&secret, Some(&password()));
            hex(auth.token.as_bytes())
        },
    },
];

/// The text of a fixture: the file less its one closing newline.
fn text_of(row: &Row) -> &'static str {
    row.text
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("{} ends with a newline", row.file))
}

/// Each derivation is the text of its fixture, byte for byte.
#[test]
fn each_derivation_is_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        assert_eq!((row.value)(), text_of(row), "{} is another text", row.file);
    }
}

/// Every derivation fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("crypto-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the derivation fixtures and the rows differ");
}
