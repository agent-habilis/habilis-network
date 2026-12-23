//! The directory forms, pinned by fixture files in `wire-vectors/`: the id of the mesh of a directory (whose seed
//! is derived from its name under a domain label that every peer must share) and the body of an advertisement.

use std::fs;

use habilis_network_util::js_number::JsUint;

use super::ad::Ad;
use super::directory_mesh;
use crate::meshes::{LookupOpts, MeshId, MeshName};

/// A fixture file and the text that a fixed input makes of it.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The text, from fixed inputs.
    value: fn() -> String,
}

/// The mesh that the advertisement of the fixtures names: the public mesh id of the fixtures.
fn advertised() -> MeshId {
    let text = include_str!("../../wire-vectors/mesh-id-v2-public.txt");
    MeshId::try_new(text.trim_end()).expect("the id of the fixtures is valid")
}

const ROWS: &[Row] = &[
    Row {
        file: "directory-mesh-v1-id.txt",
        text: include_str!("../../wire-vectors/directory-mesh-v1-id.txt"),
        value: || {
            let name = MeshName::try_new("directory-chat").expect("a valid directory name");
            directory_mesh(&name, LookupOpts::public_preset()).to_string()
        },
    },
    Row {
        file: "directory-ad-v1-body.json",
        text: include_str!("../../wire-vectors/directory-ad-v1-body.json"),
        value: || {
            let ad = Ad {
                id: advertised(),
                peers: JsUint::from(3),
            };
            ad.to_body().as_str().to_owned()
        },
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
fn each_directory_form_is_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        assert_eq!((row.value)(), text_of(row), "{} is another text", row.file);
    }
}

/// The body of an advertisement reads back to the ad, field by field.
#[test]
fn the_ad_body_reads_back_to_the_ad() {
    let _guard = ::habilis_network_test_tracing::init();
    let row = &ROWS[1];
    let Ad { id, peers } = Ad::parse(text_of(row)).expect("the fixture is an ad");
    assert_eq!(id, advertised(), "id");
    assert_eq!(peers, JsUint::from(3), "peers");
}

/// Every directory fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("directory-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the directory fixtures and the rows differ");
}

/// The count of peers of an ad is a JSON integer that `JavaScript` holds exactly: the bound is read, one above it is refused.
#[test]
fn a_peer_count_above_the_bound_is_refused() {
    let _guard = ::habilis_network_test_tracing::init();
    let body = include_str!("../../wire-vectors/directory-ad-v1-body.json").trim_end();
    let at_bound = body.replace(r#""peers":3"#, r#""peers":9007199254740991"#);
    let above = body.replace(r#""peers":3"#, r#""peers":9007199254740992"#);

    assert!(Ad::parse(&at_bound).is_some(), "the bound is read");
    assert!(
        Ad::parse(&above).is_none(),
        "one above the bound is refused"
    );
}
