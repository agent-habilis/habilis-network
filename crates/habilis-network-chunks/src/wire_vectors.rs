//! The wire and disk forms of this crate, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! A row names a fixture, holds its text, and builds the value from fixed inputs. A row that fails prints the text it got, to paste into the
//! fixture, with a line in `WIRE-CHANGES.md`.

use crate::binds_codec::{bind_line, parse_bind_line};
use crate::chunk_map::ROOT_CONTEXT;
use crate::row_codec::{decode_map, encode_map};
use crate::{CHUNK_BYTES, CHUNK_BYTES_USIZE, ChunkMap, Coverage, FileId, Root, chunk_hash};

/// One vector: the fixture file, its text, and the value that it is the wire form of, built from fixed inputs.
struct Row<Value> {
    file: &'static str,
    text: &'static str,
    value: fn() -> Value,
}

/// A fixture holds one line and a single trailing newline, and nothing else is trimmed.
fn line(text: &'static str) -> &'static str {
    text.strip_suffix('\n')
        .expect("a fixture ends with one newline")
}

fn hex_of(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut hex = String::new();
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

fn bytes_of(hex: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    for at in (0..hex.len()).step_by(2) {
        let pair = &hex[at..at + 2];
        bytes.push(u8::from_str_radix(pair, 16).expect("a fixture is lowercase hex"));
    }
    bytes
}

/// A body of two whole chunks and a part of a third, whose bytes differ by position.
fn body() -> Vec<u8> {
    let mut bytes = Vec::new();
    for at in 0..(2 * CHUNK_BYTES_USIZE + 100) {
        bytes.push(u8::try_from(at % 251).unwrap_or(0).wrapping_mul(31));
    }
    bytes
}

/// The address of a chunk is the blake3 of its bytes.
const HASHES: &[Row<[u8; 32]>] = &[Row {
    file: "chunk-hash-hello.hex",
    text: include_str!("../wire-vectors/chunk-hash-hello.hex"),
    value: || *chunk_hash(b"hello").as_bytes(),
}];

#[test]
fn a_chunk_hash_is_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in HASHES {
        assert_eq!(
            hex_of(&value()),
            line(text),
            "{file}: the bytes it is written as, to paste into the fixture"
        );
    }
}

/// The root of a file is derived from its leaves, so every peer that hashes the same bytes names the same file.
const ROOTS: &[Row<Root>] = &[Row {
    file: "root-three-chunks.hex",
    text: include_str!("../wire-vectors/root-three-chunks.hex"),
    value: || ChunkMap::build(&body()).root(),
}];

#[test]
fn a_root_is_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in ROOTS {
        let fixture = line(text);
        let value = value();

        assert_eq!(
            value.to_hex(),
            fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );
        assert_eq!(
            Root::try_from(fixture).expect("the fixture is a root"),
            value,
            "{file}: it reads back"
        );
    }
}

/// The row that a store keeps for a file: the size, the count of leaves and the leaves.
const ROWS: &[Row<ChunkMap>] = &[Row {
    file: "row-three-chunks.hex",
    text: include_str!("../wire-vectors/row-three-chunks.hex"),
    value: || ChunkMap::build(&body()),
}];

#[test]
fn a_leaf_row_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in ROWS {
        let fixture = line(text);
        let value = value();

        assert_eq!(
            hex_of(&encode_map(&value)),
            fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );

        let read = decode_map(&bytes_of(fixture)).expect("the fixture is a row");
        assert_eq!(read.size(), value.size(), "{file}: size");
        assert_eq!(read.leaves(), value.leaves(), "{file}: leaves");
        assert_eq!(read.root(), value.root(), "{file}: root");
    }
}

/// Which chunks of a file of ten are held: the first, the fourth and the last.
const COVERAGES: &[Row<Coverage>] = &[Row {
    file: "coverage-bits.hex",
    text: include_str!("../wire-vectors/coverage-bits.hex"),
    value: || {
        let mut held = Coverage::empty(10);
        held.insert(0);
        held.insert(3);
        held.insert(9);
        held
    },
}];

#[test]
fn a_coverage_is_written_as_its_bits_and_read_back_from_them() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in COVERAGES {
        let fixture = line(text);
        let value = value();

        assert_eq!(
            hex_of(value.as_bits()),
            fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );

        let read = Coverage::decode_bits(&bytes_of(fixture), value.len())
            .expect("the fixture is a bitmap");
        assert_eq!(read, value, "{file}: it reads back");
    }
}

/// The line of the table that binds a file to its root: a key with a tab and a backslash in it, so its escapes are pinned.
const BINDS: &[Row<(FileId, Root)>] = &[Row {
    file: "binds-line.txt",
    text: include_str!("../wire-vectors/binds-line.txt"),
    value: || {
        (
            FileId::new(String::from("dir/a\tb\\c"), 123, -4),
            ChunkMap::build(&body()).root(),
        )
    },
}];

#[test]
fn a_binding_is_written_as_its_line_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in BINDS {
        let fixture = line(text);
        let (id, root) = value();

        let written = bind_line(&id.key, id.size, id.mtime, root);
        assert_eq!(
            written, fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );

        let (read, read_root) = parse_bind_line(fixture).expect("the fixture is a binding line");
        assert_eq!(read.key, id.key, "{file}: key");
        assert_eq!(read.size, id.size, "{file}: size");
        assert_eq!(read.mtime, id.mtime, "{file}: mtime");
        assert_eq!(read_root, root, "{file}: root");
    }
}

/// The constants that every peer must share: the chunk size, and the label that the root of a file is derived under.
const CONSTANTS: &[Row<String>] = &[Row {
    file: "constants.txt",
    text: include_str!("../wire-vectors/constants.txt"),
    value: || {
        format!(
            "CHUNK_BYTES\t{CHUNK_BYTES}\nROOT_CONTEXT\t{}",
            String::from_utf8_lossy(ROOT_CONTEXT)
        )
    },
}];

#[test]
fn the_constants_of_the_chunk_plane_are_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in CONSTANTS {
        assert_eq!(
            value(),
            line(text),
            "{file}: the text it is written as, to paste into the fixture"
        );
    }
}
