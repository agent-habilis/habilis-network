//! The member key file, pinned by fixture files in `wire-vectors/`.
//!
//! The file has no tag and no version, and it is the identity of a member across restarts: a byte that moves makes a member a stranger
//! to itself. One row for each fixture, as lowercase hex on one line: the file built from fixed inputs encodes to the text, and the text
//! decodes to the file, field by field.

use std::{fs, str};

use super::{KeyFile, parse_run};

/// A fixture file and the key file that it holds.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, with its one closing newline.
    text: &'static str,
    /// The seed and the last run.
    value: (u8, Option<u64>),
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "key-file-new.hex",
        text: include_str!("../../../wire-vectors/key-file-new.hex"),
        value: (0x11, None),
    },
    Row {
        file: "key-file-with-run.hex",
        text: include_str!("../../../wire-vectors/key-file-with-run.hex"),
        value: (0x22, Some(0x0007_0605_0403_0201)),
    },
];

/// The lowercase hex of `bytes`.
fn hex_of(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(text, "{byte:02x}").expect("a String takes a write");
    }
    text
}

/// The bytes of a line of lowercase hex.
fn bytes_of(text: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(text.len() / 2);
    let digits: Vec<u8> = text.bytes().collect();
    for pair in digits.chunks(2) {
        let pair = str::from_utf8(pair).expect("hex is ASCII");
        bytes.push(u8::from_str_radix(pair, 16).expect("a hex digit pair"));
    }
    bytes
}

/// The text of a fixture: the file less its one closing newline.
fn text_of(row: &Row) -> &'static str {
    row.text
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("{} ends with a newline", row.file))
}

/// The key file encodes to the hex of its fixture, byte for byte.
#[test]
fn each_key_file_encodes_to_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let (seed, last_run) = row.value;
        let seed = [seed; 32];
        let file = KeyFile {
            seed: &seed,
            last_run,
        };
        assert_eq!(
            hex_of(&file.encode()),
            text_of(row),
            "{} encodes to other bytes",
            row.file
        );
    }
}

/// The bytes of a fixture decode to the file, field by field: a new field of `KeyFile` fails to compile here until its fixtures
/// have it.
#[test]
fn each_fixture_decodes_to_its_key_file() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROWS {
        let bytes = bytes_of(text_of(row));
        let KeyFile { seed, last_run } =
            KeyFile::parse(&bytes).unwrap_or_else(|| panic!("{} does not parse", row.file));
        let (expected_seed, expected_run) = row.value;
        assert_eq!(seed, [expected_seed; 32], "{}: seed", row.file);
        assert_eq!(last_run, expected_run, "{}: last_run", row.file);
    }
}

/// A file of a release up to 0.10.2 holds the start time of an owner process between the seed and the last run. It is the
/// same member with the same run.
#[test]
fn a_file_with_an_owner_time_gives_the_same_seed_and_run() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut bytes = vec![0x33; 32];
    bytes.extend_from_slice(&1_700_000_123_u64.to_le_bytes());
    bytes.extend_from_slice(&7_u64.to_le_bytes());
    assert_eq!(
        KeyFile::parse(&bytes),
        Some(KeyFile {
            seed: &[0x33; 32],
            last_run: Some(7),
        }),
        "an old file is read as another member or another run"
    );
}

/// A file with no last run names no run. A length that no run writes is no key file.
#[test]
fn only_the_2_lengths_that_a_run_writes_are_a_key_file() {
    let _guard = ::habilis_network_test_tracing::init();
    let of_length = |length: usize| {
        let mut bytes = vec![0x33; 32];
        bytes.resize(length, 0);
        bytes
    };
    assert_eq!(
        KeyFile::parse(&of_length(40)).map(|file| file.last_run),
        Some(None),
        "40 bytes are a key file with no run"
    );
    for other in [32, 39, 41, 47, 49, 64] {
        assert_eq!(KeyFile::parse(&of_length(other)), None, "{other} bytes");
    }
    for short in [0, 31] {
        assert_eq!(KeyFile::parse(&vec![0x33; short]), None, "{short} bytes");
    }
    assert_eq!(KeyFile::parse(&[0; 40]), None, "a seed of zeros");
    assert_eq!(KeyFile::parse(&[0; 48]), None, "a seed of zeros with a run");
}

/// Releases up to 0.10.2 kept the start of an owner process between the seed and the run: on macOS in microseconds
/// since 1970. Their files are key files, with and without a run.
#[test]
fn a_key_file_of_an_earlier_release_is_a_key_file() {
    let _guard = ::habilis_network_test_tracing::init();
    let owner_start = 1_798_000_000_000_000_u64.to_le_bytes();
    let mut bytes = vec![0x33; 32];
    bytes.extend_from_slice(&owner_start);
    assert_eq!(
        KeyFile::parse(&bytes).map(|file| file.last_run),
        Some(None),
        "40 bytes"
    );
    bytes.extend_from_slice(&7_u64.to_le_bytes());
    assert_eq!(
        KeyFile::parse(&bytes).map(|file| file.last_run),
        Some(Some(7)),
        "48 bytes"
    );
}

/// A state file is no key file, at no length.
#[test]
fn a_state_file_is_no_key_file() {
    let _guard = ::habilis_network_test_tracing::init();
    let snapshot = br#"{"gossip":"AbCdEf1234","last_updated":1,"nickname":"alice","ready":true}"#;
    for length in [40, 48, snapshot.len()] {
        assert_eq!(KeyFile::parse(&snapshot[..length]), None, "{length} bytes");
    }
}

/// A run writes no number above 2^53 - 1, so a larger one is a file that no run wrote: a text file is such a file.
#[test]
fn a_number_that_no_run_writes_makes_no_key_file() {
    let _guard = ::habilis_network_test_tracing::init();
    let largest = ((1_u64 << 53) - 1).to_le_bytes();
    let above = (1_u64 << 53).to_le_bytes();
    for (unused, last_run, is_a_key_file) in [
        (largest, largest, true),
        (above, largest, false),
        (largest, above, false),
    ] {
        let mut bytes = vec![0x33; 32];
        bytes.extend_from_slice(&unused);
        bytes.extend_from_slice(&last_run);
        assert_eq!(KeyFile::parse(&bytes).is_some(), is_a_key_file, "{bytes:?}");
    }
    assert_eq!(KeyFile::parse(&[b'a'; 40]), None, "a text of 40 bytes");
    assert_eq!(parse_run(&largest), Some((1 << 53) - 1), "the largest run");
    assert_eq!(parse_run(&above), None, "above the largest run");
    assert_eq!(parse_run(b"a text!\n"), None, "a text of 8 bytes");
    assert_eq!(parse_run(&[0; 7]), None, "7 bytes are no run");
}

/// Every key file fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("key-file-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the key file fixtures and the rows differ");
}
