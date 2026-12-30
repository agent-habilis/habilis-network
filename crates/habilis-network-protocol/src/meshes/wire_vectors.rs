//! The text of the mesh ids, pinned by fixture files in `wire-vectors/`.
//!
//! One row for each id: the mesh that it names, built from fixed inputs, and the text of the file. A row checks
//! both ways: the mesh encodes to the text, and the text decodes to the mesh, field by field. The id carries no
//! secret (a password only as a one-way verifier, an invite only as the public key of its issuer), so a passworded
//! row builds the mesh from a fixed password.

use std::{fs, str};

use super::{LockedMesh, LookupOpts, MeshConfig, MeshName, RelayChoice, TransportPolicy};
use crate::crypto::{Password, Seed};
use crate::meshes::Mesh;
use iroh_base::{RelayUrl, SecretKey};

/// A fixture file and the id that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The mesh that the id names, from fixed inputs.
    value: fn() -> LockedMesh,
}

fn seed() -> Seed {
    Seed::new([7; 32])
}

fn name() -> MeshName {
    MeshName::try_new("test").expect("the literal \"test\" is a valid mesh name")
}

/// A relay URL of the fixtures.
fn relay(url: &str) -> RelayUrl {
    url.parse().expect("the literal is a valid relay URL")
}

/// The id of an open mesh with `config`.
fn open(config: MeshConfig) -> LockedMesh {
    Mesh::try_new(seed(), name(), config)
        .expect("an open config forms a valid mesh")
        .locked()
}

/// A config that only has its lookups set, with the transport policy that goes with them.
fn lookups(lookups: LookupOpts) -> MeshConfig {
    let transport = MeshConfig::default_transport(&lookups);
    MeshConfig::new(lookups, None, None, transport)
}

const ROWS: &[Row] = &[
    Row {
        file: "mesh-id-v2-loopback.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-loopback.txt"),
        value: || open(MeshConfig::loopback()),
    },
    Row {
        file: "mesh-id-v2-public.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-public.txt"),
        value: || open(MeshConfig::public_preset()),
    },
    Row {
        file: "mesh-id-v2-mdns.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-mdns.txt"),
        value: || open(lookups(LookupOpts::loopback().mdns(true))),
    },
    Row {
        file: "mesh-id-v2-dht.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-dht.txt"),
        value: || open(lookups(LookupOpts::loopback().dht(true))),
    },
    Row {
        file: "mesh-id-v2-mdns-dht.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-mdns-dht.txt"),
        value: || open(lookups(LookupOpts::loopback().mdns(true).dht(true))),
    },
    Row {
        file: "mesh-id-v2-custom-ladder.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-custom-ladder.txt"),
        value: || {
            let list = RelayChoice::Custom(vec![
                relay("https://a.example").into(),
                relay("https://b.example").into(),
            ]);
            open(lookups(LookupOpts::new(list).mdns(true)))
        },
    },
    Row {
        file: "mesh-id-v2-no-relay-transport.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-no-relay-transport.txt"),
        value: || {
            let transport = TransportPolicy::default().relay_transport(false);
            open(MeshConfig::new(
                LookupOpts::public_preset(),
                None,
                None,
                transport,
            ))
        },
    },
    Row {
        file: "mesh-id-v2-passworded.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-passworded.txt"),
        value: || {
            let mut mesh = Mesh::try_new(seed(), name(), MeshConfig::public_preset())
                .expect("an open config forms a valid mesh");
            mesh.set_password(Password::new("hunter2".to_owned()));
            mesh.locked()
        },
    },
    Row {
        file: "mesh-id-v2-invite-only.txt",
        text: include_str!("../../wire-vectors/mesh-id-v2-invite-only.txt"),
        // An invite-only id carries the public key of the issuer: here the key of the secret `[9; 32]`, which signs the
        // invites of the fixtures. The mesh is built whole, as the issuer of a real mesh is drawn at random.
        value: || LockedMesh {
            name: name(),
            seed: seed(),
            config: MeshConfig::new(
                LookupOpts::public_preset(),
                None,
                Some(*SecretKey::from_bytes(&[9; 32]).public().as_bytes()),
                TransportPolicy::default(),
            ),
        },
    },
];

/// The text of a fixture: the file less its one closing newline.
fn text_of(row: &Row) -> &'static str {
    row.text
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("{} ends with a newline", row.file))
}

/// The mesh encodes to the text of its fixture, byte for byte.
#[test]
fn each_mesh_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        assert_eq!(
            (row.value)().encode(),
            text_of(row),
            "{} encodes to another text",
            row.file
        );
    }
}

/// The text of a fixture decodes to the mesh, field by field: a new field of the id fails to compile here until
/// its fixtures have it.
#[test]
fn each_fixture_decodes_to_its_mesh() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let decoded: LockedMesh = text_of(row)
            .parse()
            .unwrap_or_else(|error| panic!("{} does not parse: {error:?}", row.file));
        let LockedMesh { name, seed, config } = (row.value)();
        assert_eq!(decoded.name, name, "{}: name", row.file);
        assert_eq!(decoded.seed, seed, "{}: seed", row.file);
        let MeshConfig {
            lookups,
            password,
            issuer_pubkey,
            transport,
        } = config;
        assert_eq!(decoded.config.lookups, lookups, "{}: lookups", row.file);
        assert_eq!(decoded.config.password, password, "{}: password", row.file);
        assert_eq!(
            decoded.config.issuer_pubkey, issuer_pubkey,
            "{}: issuer",
            row.file
        );
        assert_eq!(
            decoded.config.transport, transport,
            "{}: transport",
            row.file
        );
    }
}

/// Every mesh id fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("mesh-id-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the mesh id fixtures and the rows differ");
}
