//! The options that a consumer hands to a join, pinned by fixture files in `wire-vectors/`.
//!
//! A browser tab or a C caller builds this object as plain JSON, so a key that moves is a break. One row for each fixture: the text
//! decodes to the options, field by field (a row names every field of `JoinOptions`, so a new field fails to compile until its vector has it),
//! and an unknown key is refused, so a typo is an error and not a loopback mesh.

use std::fs;

use super::JoinOptions;
use crate::member_role::MemberRole;
use crate::protocol::{Lookup, Transport};

/// A fixture file and the options that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The `mesh`, `topic`, `nick` and `name`.
    names: [Option<&'static str>; 4],
    /// The lookups.
    lookup: &'static [Lookup],
    /// The transports.
    transport: &'static [Transport],
    /// The relay list.
    relay_urls: &'static [&'static str],
    /// The cap on the connections.
    max_connections: u64,
    /// The role.
    role: MemberRole,
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "join-options-empty.json",
        text: include_str!("../../../wire-vectors/join-options-empty.json"),
        names: [None, None, None, None],
        lookup: &[],
        transport: &[],
        relay_urls: &[],
        max_connections: 16,
        role: MemberRole::Member,
    },
    Row {
        file: "join-options-mesh.json",
        text: include_str!("../../../wire-vectors/join-options-mesh.json"),
        names: [
            Some("AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A"),
            None,
            Some("alice"),
            None,
        ],
        lookup: &[],
        transport: &[],
        relay_urls: &[],
        max_connections: 16,
        role: MemberRole::Member,
    },
    Row {
        file: "join-options-observer.json",
        text: include_str!("../../../wire-vectors/join-options-observer.json"),
        names: [
            Some("AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A"),
            None,
            None,
            None,
        ],
        lookup: &[],
        transport: &[],
        relay_urls: &[],
        max_connections: 16,
        role: MemberRole::Observer,
    },
    Row {
        file: "join-options-topic.json",
        text: include_str!("../../../wire-vectors/join-options-topic.json"),
        names: [
            None,
            Some("https://example.org/room"),
            Some("bob"),
            Some("chat"),
        ],
        lookup: &[Lookup::Mdns, Lookup::Dht, Lookup::Relay],
        transport: &[
            Transport::Udp,
            Transport::WebRtc,
            Transport::Multihop,
            Transport::Relay,
        ],
        relay_urls: &["https://relay.example.org"],
        max_connections: 24,
        role: MemberRole::Member,
    },
];

/// The text of each fixture decodes to its options, every field of them.
#[test]
fn each_fixture_decodes_to_its_options() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let options: JoinOptions = serde_json::from_str(row.text)
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        let JoinOptions {
            mesh,
            topic,
            nick,
            name,
            lookup,
            transport,
            relay_urls,
            max_connections,
            role,
            #[cfg(feature = "iroh-test-utils")]
                bind: _,
            #[cfg(feature = "iroh-test-utils")]
                topic_lookups: _,
        } = options;
        let [want_mesh, want_topic, want_nick, want_name] = row.names;
        assert_eq!(mesh.as_deref(), want_mesh, "{}: mesh", row.file);
        assert_eq!(topic.as_deref(), want_topic, "{}: topic", row.file);
        assert_eq!(nick.as_deref(), want_nick, "{}: nick", row.file);
        assert_eq!(name.as_deref(), want_name, "{}: name", row.file);
        assert_eq!(lookup, row.lookup, "{}: lookup", row.file);
        assert_eq!(transport, row.transport, "{}: transport", row.file);
        assert_eq!(relay_urls, row.relay_urls, "{}: relay_urls", row.file);
        assert_eq!(
            max_connections.get(),
            row.max_connections,
            "{}: max_connections",
            row.file
        );
        assert_eq!(role, row.role, "{}: role", row.file);
    }
}

/// A key that the options do not have is an error, and so is a key in the snake case that the Rust fields use: the wire is camel case.
#[test]
fn an_unknown_key_and_a_snake_case_key_are_refused() {
    let _guard = ::habilis_network_test_tracing::init();
    for text in [
        r#"{"nickname":"alice"}"#,
        r#"{"max_connections":24}"#,
        r#"{"relay_urls":[]}"#,
    ] {
        let parsed: serde_json::Result<JoinOptions> = serde_json::from_str(text);
        assert!(parsed.is_err(), "{text} was accepted as join options");
    }
}

/// Every join options fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("join-options-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the join options fixtures and the rows differ");
}
