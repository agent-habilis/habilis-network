//! The options that a consumer hands to a stream node, pinned by fixture files in `wire-vectors/`.
//!
//! A browser tab or a C caller builds this object as plain JSON, in camel case, so a key that moves is a break. One row for each
//! fixture: the text decodes to the options, field by field (a row names every field of `StreamOpts`, so a new field fails to compile
//! until its vector has it), and a key that is not an option is refused.

use std::fs;

use habilis_network::protocol::{Lookup, Transport};

use super::StreamOpts;

/// A fixture file and the options that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The lookups.
    lookup: &'static [Lookup],
    /// The transports.
    transport: &'static [Transport],
    /// The relay ladder.
    relay_urls: &'static [&'static str],
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "stream-opts-empty.json",
        text: include_str!("../../../wire-vectors/stream-opts-empty.json"),
        lookup: &[],
        transport: &[],
        relay_urls: &[],
    },
    Row {
        file: "stream-opts-full.json",
        text: include_str!("../../../wire-vectors/stream-opts-full.json"),
        lookup: &[Lookup::Mdns, Lookup::Dht, Lookup::Relay],
        transport: &[Transport::Udp, Transport::WebRtc, Transport::Relay],
        relay_urls: &["https://relay.example.org"],
    },
];

/// The text of each fixture decodes to its options, every field of them.
#[test]
fn each_fixture_decodes_to_its_options() {
    for row in ROWS {
        let options: StreamOpts = serde_json::from_str(row.text)
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        let StreamOpts {
            lookup,
            transport,
            relay_urls,
        } = options;
        assert_eq!(lookup, row.lookup, "{}: lookup", row.file);
        assert_eq!(transport, row.transport, "{}: transport", row.file);
        assert_eq!(relay_urls, row.relay_urls, "{}: relay_urls", row.file);
    }
}

/// A key that the options do not have is an error, and so is a snake case key: the wire is camel case.
#[test]
fn an_unknown_key_and_a_snake_case_key_are_refused() {
    for text in [r#"{"nick":"alice"}"#, r#"{"relay_urls":[]}"#] {
        let parsed: serde_json::Result<StreamOpts> = serde_json::from_str(text);
        assert!(parsed.is_err(), "{text} was accepted as stream options");
    }
}

/// Every stream options fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("stream-opts-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(
        files, rows,
        "the stream options fixtures and the rows differ"
    );
}
