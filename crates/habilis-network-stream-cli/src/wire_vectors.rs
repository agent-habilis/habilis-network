//! What the stream command says on stderr, pinned by fixture files in `wire-vectors/`.
//!
//! A person reads the prose and a tool reads the JSON lines that `--robot` asks for, so a key, a word or a line that moves is a break. One row for each
//! fixture: the lines that the command says for fixed inputs are the text of the file, one line to each.

use std::fs;

use super::{Args, note_line, ready_lines};

/// A fixture file and what the command says.
struct Row {
    /// The file under `wire-vectors/`, which a table test checks against the folder.
    file: &'static str,
    /// The text of the file, one line to each thing said, each with its newline.
    text: &'static str,
    /// What the command says.
    said: fn() -> Vec<String>,
}

/// The hash of the fixtures: the text of a stream hash is opaque to the command.
const HASH: &str = "habilis-stream-fixture";

/// Arguments with `--robot` and no page address.
fn robot() -> Args {
    Args {
        robot: true,
        ..Args::default()
    }
}

/// Arguments with a page address.
fn with_page() -> Args {
    Args {
        web_url: Some("https://example.org/read".to_owned()),
        ..Args::default()
    }
}

/// The rows, in the order of the folder.
const ROWS: &[Row] = &[
    Row {
        file: "stream-cli-ready-robot.json",
        text: include_str!("../wire-vectors/stream-cli-ready-robot.json"),
        said: || ready_lines(&robot(), HASH),
    },
    Row {
        file: "stream-cli-ready-robot-page.json",
        text: include_str!("../wire-vectors/stream-cli-ready-robot-page.json"),
        said: || {
            let args = Args {
                robot: true,
                ..with_page()
            };
            ready_lines(&args, HASH)
        },
    },
    Row {
        file: "stream-cli-ready-human.txt",
        text: include_str!("../wire-vectors/stream-cli-ready-human.txt"),
        said: || ready_lines(&Args::default(), HASH),
    },
    Row {
        file: "stream-cli-ready-human-page.txt",
        text: include_str!("../wire-vectors/stream-cli-ready-human-page.txt"),
        said: || ready_lines(&with_page(), HASH),
    },
    Row {
        file: "stream-cli-note-robot.json",
        text: include_str!("../wire-vectors/stream-cli-note-robot.json"),
        said: || vec![note_line(&robot(), "a reader came")],
    },
    Row {
        file: "stream-cli-note-human.txt",
        text: include_str!("../wire-vectors/stream-cli-note-human.txt"),
        said: || vec![note_line(&Args::default(), "a reader came")],
    },
];

/// What the command says is the text of its fixture, line for line.
#[test]
fn each_thing_said_is_its_fixture() {
    for row in ROWS {
        let mut text = String::new();
        for line in (row.said)() {
            text.push_str(&line);
            text.push('\n');
        }
        assert_eq!(text, row.text, "{} says other lines", row.file);
    }
}

/// Every stream command fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        files.push(entry.file_name().to_string_lossy().into_owned());
    }
    files.sort();
    let mut rows: Vec<String> = Vec::new();
    for row in ROWS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(
        files, rows,
        "the stream command fixtures and the rows differ"
    );
}
