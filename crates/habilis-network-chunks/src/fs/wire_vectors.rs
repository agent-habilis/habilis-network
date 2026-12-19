//! The layout of a store on disk, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! A row names a fixture, holds its text, and builds the value from fixed inputs. A row that fails prints the text it got, to paste into the
//! fixture, with a line in `WIRE-CHANGES.md`.

use std::path::Path;
use std::{env, fs, process};

use super::disk_store::DiskStore;
use crate::{ChunkMap, chunk_hash};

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

/// The path of `path` under `root`, with `/` between the parts.
fn under(root: &Path, path: &Path) -> String {
    let relative = path.strip_prefix(root).expect("a path of the store");
    let mut parts: Vec<String> = Vec::new();
    for part in relative.components() {
        parts.push(part.as_os_str().to_string_lossy().into_owned());
    }
    parts.join("/")
}

/// Where a store keeps a chunk, a row and the table of bindings, under its root.
const LAYOUTS: &[Row<String>] = &[Row {
    file: "layout-paths.txt",
    text: include_str!("../../wire-vectors/layout-paths.txt"),
    value: || {
        let root = env::temp_dir().join(format!("habilis-network-chunks-layout-{}", process::id()));
        let _ = fs::remove_dir_all(&root);
        let store = DiskStore::open(&root).expect("opens");
        let chunk = under(&root, &store.chunk_path(chunk_hash(b"hello")));
        let map = under(&root, &store.map_path(ChunkMap::build(b"hello").root()));
        let _ = fs::remove_dir_all(&root);
        format!("chunk\t{chunk}\nmap\t{map}\nbinds\tbinds.tsv")
    },
}];

#[test]
fn the_layout_of_a_store_on_disk_is_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in LAYOUTS {
        assert_eq!(
            value(),
            line(text),
            "{file}: the text it is written as, to paste into the fixture"
        );
    }
}
