//! The wire form of a point in time and the file stems, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! A row names a fixture, holds its text, and builds the value from fixed inputs. A row that fails prints the text it got, to paste into the
//! fixture, with a line in `WIRE-CHANGES.md`.

use crate::file_stem::FileStem;
use crate::unix_secs::UnixSecs;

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

fn bytes_of(hex: &str) -> [u8; 8] {
    let mut bytes = [0u8; 8];
    for (at, byte) in bytes.iter_mut().enumerate() {
        let pair = &hex[at * 2..at * 2 + 2];
        *byte = u8::from_str_radix(pair, 16).expect("a fixture is lowercase hex");
    }
    bytes
}

/// A point is its count of seconds as eight little-endian bytes, and a point before the epoch is a negative count.
const POINTS: &[Row<UnixSecs>] = &[
    Row {
        file: "unix-secs-1700000000.hex",
        text: include_str!("../wire-vectors/unix-secs-1700000000.hex"),
        value: || UnixSecs::from(1_700_000_000),
    },
    Row {
        file: "unix-secs-before-the-epoch.hex",
        text: include_str!("../wire-vectors/unix-secs-before-the-epoch.hex"),
        value: || UnixSecs::from(-1),
    },
];

#[test]
fn a_point_is_written_as_its_bytes_and_read_back_from_them() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in POINTS {
        let fixture = line(text);
        let value = value();

        assert_eq!(
            hex_of(&value.to_le_bytes()),
            fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );

        assert_eq!(
            UnixSecs::from(bytes_of(fixture)),
            value,
            "{file}: the fixture reads back as the value"
        );
    }
}

/// A stem is the name of a file that another process opens, so a change of it is a wire change.
const STEMS: &[Row<String>] = &[
    Row {
        file: "file-stem-v1-mesh.txt",
        text: include_str!("../wire-vectors/file-stem-v1-mesh.txt"),
        value: || {
            FileStem::of_mesh("AgcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBHRlc3QCAAIHTLFKaA")
                .to_string()
        },
    },
    Row {
        file: "file-stem-v1-nickname-plain.txt",
        text: include_str!("../wire-vectors/file-stem-v1-nickname-plain.txt"),
        value: || FileStem::of_nickname("calm-otter").to_string(),
    },
    Row {
        file: "file-stem-v1-nickname-hashed.txt",
        text: include_str!("../wire-vectors/file-stem-v1-nickname-hashed.txt"),
        value: || FileStem::of_nickname("Alice").to_string(),
    },
    Row {
        file: "file-stem-v1-nickname-hash-only.txt",
        text: include_str!("../wire-vectors/file-stem-v1-nickname-hash-only.txt"),
        value: || FileStem::of_nickname("\u{1F600}").to_string(),
    },
];

#[test]
fn a_file_stem_is_the_one_of_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in STEMS {
        assert_eq!(
            value(),
            line(text),
            "{file}: the stem of today, to paste into the fixture"
        );
    }
}
