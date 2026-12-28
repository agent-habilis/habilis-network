//! The registry record of a daemon, pinned by fixture files in `wire-vectors/`.
//!
//! A person or a tool lists the daemons of a host by reading these lines, so a key that moves is a break. One row for each
//! fixture: the record built from fixed inputs encodes to the line, and the line decodes to the record, field by field.

use std::fs;
use std::path::PathBuf;

use super::{DaemonRecord, Departure};
use crate::protocol::js_number::MAX_SAFE_INTEGER;
use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
use crate::util::js_number::JsUint;

/// A fixture file and the record that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The record, from fixed inputs.
    value: fn() -> DaemonRecord,
}

/// The id of a real mesh, from a fixed seed.
fn mesh_id() -> MeshId {
    let name = MeshName::try_new("chat").expect("a name");
    let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
    let mesh = Mesh::try_new(Seed::new([4u8; 32]), name, config).expect("a mesh");
    MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh")
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "daemon-record.json",
        text: include_str!("../../../../wire-vectors/daemon-record.json"),
        value: || {
            DaemonRecord::new(
                34299,
                JsUint::new(1_776_720_604).expect("a start below the bound"),
                mesh_id(),
                Nickname::try_new("swift-cedar").expect("a nickname"),
                PathBuf::from("/tmp/state.json"),
            )
        },
    },
    Row {
        file: "daemon-record-escaped-path.json",
        text: include_str!("../../../../wire-vectors/daemon-record-escaped-path.json"),
        value: || {
            DaemonRecord::new(
                1,
                JsUint::new(MAX_SAFE_INTEGER).expect("the bound is a start"),
                mesh_id(),
                Nickname::try_new("a-b").expect("a nickname"),
                PathBuf::from("/tmp/a \"quoted\" dir/state\\n.json"),
            )
        },
    },
    Row {
        file: "daemon-record-ends.json",
        text: include_str!("../../../../wire-vectors/daemon-record-ends.json"),
        value: || {
            let mut record = DaemonRecord::new(
                4242,
                JsUint::new(1_776_720_604).expect("a start below the bound"),
                mesh_id(),
                Nickname::try_new("swift-cedar").expect("a nickname"),
                PathBuf::from("/tmp/state.json"),
            );
            let since = JsUint::new(86_400_000).expect("a time below the bound");
            assert!(
                record.set_departing(Some((Departure::Ends, since))),
                "a new record says no departure"
            );
            record
        },
    },
];

/// The record encodes to the line of its fixture, newline included.
#[test]
fn each_record_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let line = (row.value)()
            .to_line()
            .expect("the fixture record serializes");
        assert_eq!(line, row.text, "{} encodes to another line", row.file);
    }
}

/// The line of a fixture decodes to the record, field by field: a new field of `DaemonRecord` fails to compile here until its
/// fixtures have it.
#[test]
fn each_fixture_decodes_to_its_record() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let decoded =
            DaemonRecord::parse(row.text).unwrap_or_else(|| panic!("{} does not parse", row.file));
        let DaemonRecord {
            pid,
            start,
            mesh,
            nickname,
            state_file,
            departing,
        } = (row.value)();
        assert_eq!(decoded.pid, pid, "{}: pid", row.file);
        assert_eq!(decoded.start, start, "{}: start", row.file);
        assert_eq!(decoded.mesh, mesh, "{}: mesh", row.file);
        assert_eq!(decoded.nickname, nickname, "{}: nickname", row.file);
        assert_eq!(decoded.state_file, state_file, "{}: state_file", row.file);
        assert_eq!(decoded.departing, departing, "{}: departing", row.file);
    }
}

/// Every record fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("daemon-record") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the record fixtures and the rows differ");
}
