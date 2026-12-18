//! The wire forms of the digest, pinned by fixture files in `wire-vectors/`: a page of the digest of a channel, its
//! root, and the hash that covers the rows of a page.
//!
//! One row for each fixture: the value built from fixed keys, versions and hashes, and the text of the file. A row
//! checks both ways: the value encodes to the text, and the text decodes to the value.

use std::fs;

use super::{DigestEntry, DigestPage, DigestRoot, page_hash};
use crate::{AuthorKey, ContentHash};
use habilis_network_util::js_number::MAX_SAFE_INTEGER;

/// A key that tells apart from the others by its seed byte.
fn key(seed: u8) -> AuthorKey {
    AuthorKey::from([seed; 32])
}

/// The three rows of the fixtures, sorted by key.
fn entries() -> Vec<DigestEntry> {
    vec![
        DigestEntry::new(key(1), 1, ContentHash::of(b"one")),
        DigestEntry::new(key(2), 7, ContentHash::of(b"two")),
        DigestEntry::new(key(3), MAX_SAFE_INTEGER, ContentHash::of(b"three")),
    ]
}

/// A page of the fixtures.
fn page(rows: usize, index: usize) -> DigestPage {
    let sorted = entries();
    let total = sorted.len().div_ceil(rows);
    DigestPage::build(&sorted, rows, index, total).expect("a page the store would build")
}

/// A fixture file and the page that it holds.
struct PageRow {
    file: &'static str,
    text: &'static str,
    value: fn() -> DigestPage,
}

const PAGES: &[PageRow] = &[
    PageRow {
        file: "digest-v1-page-whole.json",
        text: include_str!("../../wire-vectors/digest-v1-page-whole.json"),
        // One page that holds every row: its range is open at the end.
        value: || page(3, 0),
    },
    PageRow {
        file: "digest-v1-page-first-of-two.json",
        text: include_str!("../../wire-vectors/digest-v1-page-first-of-two.json"),
        // The first page of two: it ends at the first key of the next.
        value: || page(2, 0),
    },
    PageRow {
        file: "digest-v1-page-last-of-two.json",
        text: include_str!("../../wire-vectors/digest-v1-page-last-of-two.json"),
        value: || page(2, 1),
    },
];

/// A fixture file and the root that it holds.
struct RootRow {
    file: &'static str,
    text: &'static str,
    value: fn() -> DigestRoot,
}

const ROOTS: &[RootRow] = &[RootRow {
    file: "digest-v1-root.json",
    text: include_str!("../../wire-vectors/digest-v1-root.json"),
    value: || DigestRoot::new(ContentHash::of(b"root"), 2).expect("a root of two pages"),
}];

/// The hash that covers the rows of a page: each row is its key, its version in 8 bytes big endian and its hash.
const PAGE_HASH_FILE: &str = "digest-v1-page-hash.hex";
const PAGE_HASH: &str = include_str!("../../wire-vectors/digest-v1-page-hash.hex");

/// The text of a fixture: the file less its one closing newline.
fn text_of(text: &'static str) -> &'static str {
    text.strip_suffix('\n')
        .expect("a fixture ends with a newline")
}

#[test]
fn each_page_encodes_to_its_fixture_and_decodes_back() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in PAGES {
        let page = (row.value)();
        assert_eq!(
            serde_json::to_string(&page).expect("a page serializes"),
            text_of(row.text),
            "{} encodes to another text",
            row.file
        );
        let decoded: DigestPage = serde_json::from_str(text_of(row.text))
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        assert_eq!(decoded, page, "{} decodes to another page", row.file);
    }
}

#[test]
fn each_root_encodes_to_its_fixture_and_decodes_back() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in ROOTS {
        let root = (row.value)();
        assert_eq!(
            serde_json::to_string(&root).expect("a root serializes"),
            text_of(row.text),
            "{} encodes to another text",
            row.file
        );
        let decoded: DigestRoot = serde_json::from_str(text_of(row.text))
            .unwrap_or_else(|error| panic!("{} does not parse: {error}", row.file));
        assert_eq!(decoded, root, "{} decodes to another root", row.file);
    }
}

#[test]
fn the_hash_of_the_rows_is_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    assert_eq!(
        page_hash(&entries()).to_string(),
        text_of(PAGE_HASH),
        "{PAGE_HASH_FILE} is another text"
    );
}

/// Every digest fixture of the folder is named by a row, and every row names a file that is there.
#[test]
fn the_folder_and_the_table_name_the_same_files() {
    let _guard = ::habilis_network_test_tracing::init();
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/wire-vectors");
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(folder).expect("the wire-vectors folder") {
        let entry = entry.expect("a directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("digest-") {
            files.push(name);
        }
    }
    files.sort();
    let mut rows: Vec<String> = vec![PAGE_HASH_FILE.to_owned()];
    for row in PAGES {
        rows.push(row.file.to_owned());
    }
    for row in ROOTS {
        rows.push(row.file.to_owned());
    }
    rows.sort();
    assert_eq!(files, rows, "the digest fixtures and the rows differ");
}

/// The text of a page of one row at `version`, with the hash of that row: the page is well formed in all else, so a refusal is the version's.
fn page_text_at(version: u64) -> String {
    let entry = DigestEntry::new(key(1), version, ContentHash::of(b"one"));
    let hash = page_hash(&[entry]);
    format!(
        r#"{{"index":0,"total":1,"first_key":"{zero}","end_key":null,"entries":[["{row}",{version},"{leaf}"]],"hash":"{hash}"}}"#,
        zero = "00".repeat(32),
        row = "01".repeat(32),
        leaf = ContentHash::of(b"one"),
    )
}

/// A version is a JS number: a row above the largest integer that one holds is refused by the reader and by the writer, so a page never
/// carries a version that `JSON.parse` would round.
#[test]
fn a_version_past_the_bound_is_refused_both_ways() {
    let _guard = ::habilis_network_test_tracing::init();
    let at_bound: Result<DigestPage, _> = serde_json::from_str(&page_text_at(MAX_SAFE_INTEGER));
    assert!(at_bound.is_ok(), "a row at 2^53 - 1 parses: {at_bound:?}");
    for version in [MAX_SAFE_INTEGER + 1, u64::MAX] {
        let past: Result<DigestPage, _> = serde_json::from_str(&page_text_at(version));
        assert!(past.is_err(), "a row at version {version} does not parse");
        let entry = DigestEntry::new(key(1), version, ContentHash::of(b"one"));
        let page = DigestPage::build(&[entry], 1, 0, 1).expect("a page of one row");
        assert!(
            serde_json::to_string(&page).is_err(),
            "a page with version {version} does not serialize"
        );
    }
}

/// A page count and a page index are JS numbers too: a value above the largest integer that one holds is a refusal of the wire, not a wrap on a
/// 32-bit target.
#[test]
fn a_count_past_the_bound_is_refused() {
    let _guard = ::habilis_network_test_tracing::init();
    let huge = MAX_SAFE_INTEGER + 1;
    let root = format!(
        r#"{{"root":"{}","total":{huge}}}"#,
        ContentHash::of(b"root")
    );
    let root_parsed: Result<DigestRoot, _> = serde_json::from_str(&root);
    assert!(root_parsed.is_err(), "a root of 2^53 pages does not parse");
    let total_text = page_text_at(1).replacen(r#""total":1"#, &format!(r#""total":{huge}"#), 1);
    let total_parsed: Result<DigestPage, _> = serde_json::from_str(&total_text);
    assert!(total_parsed.is_err(), "a page of 2^53 total does not parse");
    let index_text = page_text_at(1).replacen(r#""index":0"#, &format!(r#""index":{huge}"#), 1);
    let index_parsed: Result<DigestPage, _> = serde_json::from_str(&index_text);
    assert!(index_parsed.is_err(), "a page at index 2^53 does not parse");
}
