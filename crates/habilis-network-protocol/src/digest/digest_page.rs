use serde::{Deserialize, Serialize};

use super::{DigestEntry, DigestError};
use habilis_network_util::js_number::{JsRangeError, JsUint};

use crate::{AuthorKey, ContentHash};

/// The bytes of one page row at the longest version, `["<key hex>",9007199254740991,"<hash
/// hex>"],`. The longest version is the largest integer that a JS number holds.
///
/// A row of 156 bytes holds only because no store holds a version above that bound: a writer stops at it (`next_version` of the doc store) and a
/// reader refuses a frame or a row above it, so a row with a 20-digit version never exists. A store that held one would make rows longer than the
/// estimate, and a page of `rows_for` rows would not fit one message.
pub const PAGE_ROW: usize = 156;

/// One page of a store's digest. A page covers the keys from `first_key` up to `end_key`, not
/// included. A key of that range that the page does not list is absent at the sender.
///
/// The sync is pull-only. A peer reads the pages and pulls the keys it wants.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
#[serde(try_from = "PageWire")]
pub struct DigestPage {
    // js-int: the wire form of a page is `PageWire`, whose index and total are JsUint
    index: usize,
    // js-int: the wire form of a page is `PageWire`, whose index and total are JsUint
    total: usize,
    first_key: AuthorKey,
    end_key: Option<AuthorKey>,
    entries: Vec<DigestEntry>,
    hash: ContentHash,
}

impl DigestPage {
    /// Builds page `index` of `total` from `sorted` entries, `rows` to a page. The entries must be
    /// sorted by key and unique, as a store lists them.
    ///
    /// # Errors
    ///
    /// The refusals of the parser: no row, an index past the total, entries that are not sorted, and
    /// an entry outside the page range. A total that is not the number of pages the entries fill at
    /// `rows` to a page is refused too, so the last page never has an end key and no page is empty
    /// past the first. The parser refuses a first page that does not start at the zero key, a last
    /// page that has an end key, a page before the last with no end key, and an empty range: pages
    /// that this function never builds.
    ///
    /// # Examples
    ///
    /// ```
    /// use habilis_network_protocol::digest::{DigestEntry, DigestError, DigestPage};
    /// use habilis_network_protocol::{AuthorKey, ContentHash};
    ///
    /// let entry = DigestEntry::new(AuthorKey::from([1; 32]), 1, ContentHash::of(b"row"));
    /// let page = DigestPage::build(&[entry], 1, 0, 1).expect("a page of one row");
    /// assert_eq!(page.entries().len(), 1);
    /// assert!(matches!(DigestPage::build(&[], 0, 0, 1), Err(DigestError::NoRows)));
    /// ```
    pub fn build(
        sorted: &[DigestEntry],
        rows: usize,
        index: usize,
        total: usize,
    ) -> Result<Self, DigestError> {
        Self::build_hashed(sorted, rows, index, total, page_hash)
    }

    /// [`build`](Self::build) with the page hash as a parameter, so a proof can leave SHA-256 out.
    fn build_hashed(
        sorted: &[DigestEntry],
        rows: usize,
        index: usize,
        total: usize,
        hasher: fn(&[DigestEntry]) -> ContentHash,
    ) -> Result<Self, DigestError> {
        if rows == 0 {
            return Err(DigestError::NoRows);
        }
        if index >= total {
            return Err(DigestError::IndexPastTotal);
        }
        if total != page_count(sorted.len(), rows) {
            return Err(DigestError::BadTotal);
        }
        if sorted.windows(2).any(|pair| {
            let (below, above) = (pair[0].key(), pair[1].key());
            below.as_bytes() >= above.as_bytes()
        }) {
            return Err(DigestError::Unsorted);
        }
        let start = index.saturating_mul(rows);
        let window = sorted.iter().skip(start).take(rows);
        let entries: Vec<DigestEntry> = window.cloned().collect();
        let (first_key, end_key) = page_range(
            sorted,
            DigestEntry::key,
            rows,
            index,
            AuthorKey::from([0; 32]),
        );
        let hash = hasher(&entries);
        let page = Self {
            index,
            total,
            first_key,
            end_key,
            entries,
            hash,
        };
        if !page.entries.iter().all(|entry| page.covers(&entry.key())) {
            return Err(DigestError::OutsideRange);
        }
        Ok(page)
    }

    /// Whether `key` is in the range of the page.
    #[must_use]
    pub fn covers(&self, key: &AuthorKey) -> bool {
        in_range(
            key.as_bytes(),
            self.first_key.as_bytes(),
            self.end_key.as_ref().map(AuthorKey::as_bytes),
        )
    }

    /// The index of the page, from zero.
    #[must_use]
    pub fn index(&self) -> usize {
        self.index
    }

    /// The number of pages of the digest.
    #[must_use]
    pub fn total(&self) -> usize {
        self.total
    }

    /// The first key of the range. The first page starts at the zero key.
    #[must_use]
    pub fn first_key(&self) -> AuthorKey {
        self.first_key
    }

    /// The first key after the range, or `None` for the last page.
    #[must_use]
    pub fn end_key(&self) -> Option<AuthorKey> {
        self.end_key
    }

    /// The listed entries, sorted by key.
    #[must_use]
    pub fn entries(&self) -> &[DigestEntry] {
        &self.entries
    }

    /// The hash of the listed entries.
    #[must_use]
    pub fn hash(&self) -> ContentHash {
        self.hash
    }
}

/// The wire form of a [`DigestPage`]. A row is `[key, version, hash]` in hex.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageWire {
    index: JsUint,
    total: JsUint,
    first_key: String,
    end_key: Option<String>,
    entries: Vec<RowWire>,
    hash: String,
}

/// One digest row in its wire form: the key, the version and the hash. The version is a JS number, so it is at most 2^53 - 1.
#[derive(Debug, Serialize, Deserialize)]
struct RowWire(String, JsUint, String);

impl Serialize for DigestPage {
    /// A page that holds a number that a `JavaScript` reader cannot hold exactly (a version, an index or a total above 2^53 - 1) does
    /// not serialize: the writer refuses it as the reader does.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error as _;

        let wire = PageWire::of(self).map_err(S::Error::custom)?;
        wire.serialize(serializer)
    }
}

impl PageWire {
    /// The wire form of `page`, or the number that does not fit a `JavaScript` number.
    fn of(page: &DigestPage) -> Result<Self, JsRangeError> {
        let mut entries = Vec::with_capacity(page.entries.len());
        for entry in &page.entries {
            entries.push(row_wire(entry)?);
        }
        Ok(Self {
            index: js_count(page.index)?,
            total: js_count(page.total)?,
            first_key: hex_text(&page.first_key.hex()),
            end_key: page.end_key.map(|key| hex_text(&key.hex())),
            entries,
            hash: hex_text(&page.hash.hex()),
        })
    }
}

/// A count of pages as a `JavaScript` number, or the count that does not fit one.
pub(super) fn js_count(count: usize) -> Result<JsUint, JsRangeError> {
    JsUint::try_from(u64::try_from(count).unwrap_or(u64::MAX))
}

/// One digest row in its wire form, or the version that does not fit a `JavaScript` number.
fn row_wire(entry: &DigestEntry) -> Result<RowWire, JsRangeError> {
    let (key, hash) = (entry.key(), entry.hash());
    Ok(RowWire(
        hex_text(&key.hex()),
        JsUint::try_from(entry.version())?,
        hex_text(&hash.hex()),
    ))
}

/// The text of a hex array.
fn hex_text(bytes: &[u8; 64]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

impl TryFrom<PageWire> for DigestPage {
    type Error = DigestError;

    fn try_from(wire: PageWire) -> Result<Self, Self::Error> {
        let first_key = AuthorKey::decode_hex(&wire.first_key).ok_or(DigestError::NotKey)?;
        let end_key = match wire.end_key {
            Some(text) => Some(AuthorKey::decode_hex(&text).ok_or(DigestError::NotKey)?),
            None => None,
        };
        let mut entries = Vec::with_capacity(wire.entries.len());
        for RowWire(key, version, hash) in wire.entries {
            let key = AuthorKey::decode_hex(&key).ok_or(DigestError::NotKey)?;
            let hash = ContentHash::decode_hex(&hash).ok_or(DigestError::NotHash)?;
            entries.push(DigestEntry::new(key, version.get(), hash));
        }
        let index = usize::try_from(wire.index.get()).map_err(|_| DigestError::IndexPastTotal)?;
        // Only a total past `usize::MAX` gives `BadTotal` here, so a 64-bit build never does.
        let total = usize::try_from(wire.total.get()).map_err(|_| DigestError::BadTotal)?;
        let hash = ContentHash::decode_hex(&wire.hash).ok_or(DigestError::NotHash)?;
        if page_hash(&entries) != hash {
            return Err(DigestError::HashMismatch);
        }
        if index >= total {
            return Err(DigestError::IndexPastTotal);
        }
        // The range has a contract by place: the first page starts at the zero key, only the last
        // page runs to the end of the key space, and an end key is past the first key. A store
        // builds no other page.
        let zero = AuthorKey::from([0; 32]);
        let first_starts_wrong = index == 0 && first_key.as_bytes() != zero.as_bytes();
        let last_ends_wrong = index + 1 == total && end_key.is_some();
        let middle_is_open = index + 1 != total && end_key.is_none();
        let range_is_empty = end_key.is_some_and(|end| end.as_bytes() <= first_key.as_bytes());
        if first_starts_wrong || last_ends_wrong || middle_is_open || range_is_empty {
            return Err(DigestError::BadRange);
        }
        if entries.windows(2).any(|pair| {
            let (below, above) = (pair[0].key(), pair[1].key());
            below.as_bytes() >= above.as_bytes()
        }) {
            return Err(DigestError::Unsorted);
        }
        let page = DigestPage {
            index,
            total,
            first_key,
            end_key,
            entries,
            hash,
        };
        if !page.entries.iter().all(|entry| page.covers(&entry.key())) {
            return Err(DigestError::OutsideRange);
        }
        Ok(page)
    }
}

/// The range of page `index` over the sorted `items`, whose keys `key_of` reads, `rows` to a
/// page: from its first key (the `zero` key for the first page) up to the first key of the next
/// page, not included, or to the end of the key space for the last page. The ranges of the pages
/// of one digest are adjacent, so they partition the key space.
fn page_range<Item, Key>(
    items: &[Item],
    key_of: impl Fn(&Item) -> Key,
    rows: usize,
    index: usize,
    zero: Key,
) -> (Key, Option<Key>) {
    let start = index.saturating_mul(rows);
    let first_key = if index == 0 {
        zero
    } else {
        items.get(start).map_or(zero, &key_of)
    };
    (first_key, items.get(start.saturating_add(rows)).map(key_of))
}

/// Whether `key` is in the range from `first` up to `end`, not included; no `end` runs to the end of
/// the key space.
fn in_range<Key: Ord>(key: &Key, first: &Key, end: Option<&Key>) -> bool {
    key >= first && end.is_none_or(|end| key < end)
}

/// The number of pages that `len` entries fill at `rows` to a page: one page at least, so an empty
/// store still has a first page.
fn page_count(len: usize, rows: usize) -> usize {
    len.div_ceil(rows).max(1)
}

/// The hash of digest entries in the order given: each entry is its key, its version and its hash.
#[must_use]
pub fn page_hash(entries: &[DigestEntry]) -> ContentHash {
    let mut bytes = Vec::with_capacity(entries.len() * 72);
    for entry in entries {
        bytes.extend_from_slice(entry.key().as_bytes());
        bytes.extend_from_slice(&entry.version().to_be_bytes());
        bytes.extend_from_slice(entry.hash().as_bytes());
    }
    ContentHash::of(&bytes)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{DigestEntry, DigestError, DigestPage, PAGE_ROW, row_wire};
    use crate::{AuthorKey, ContentHash};
    use habilis_network_util::js_number::MAX_SAFE_INTEGER;
    use serde_json::{Value, json};

    fn key(byte: u8) -> AuthorKey {
        AuthorKey::from([byte; 32])
    }

    fn entry(byte: u8) -> DigestEntry {
        DigestEntry::new(key(byte), 1, ContentHash::of(&[byte]))
    }

    #[test]
    fn build_refuses_unsorted_entries() {
        let mut rows = vec![entry(1), entry(2)];
        rows.reverse();
        let built = DigestPage::build(&rows, 2, 0, 1);
        assert!(
            matches!(built, Err(DigestError::Unsorted)),
            "build must refuse entries that are not sorted by key"
        );
    }

    #[test]
    fn build_refuses_an_index_past_the_total() {
        let built = DigestPage::build(&[entry(1)], 1, 3, 1);
        assert!(
            matches!(built, Err(DigestError::IndexPastTotal)),
            "build must refuse an index past the total"
        );
    }

    #[test]
    fn build_refuses_zero_rows() {
        let built = DigestPage::build(&[entry(1)], 0, 0, 1);
        assert!(
            matches!(built, Err(DigestError::NoRows)),
            "build must refuse a page with no rows"
        );
    }

    /// A page says where it is in the digest: its place and the number of pages, which a page of the middle tells from
    /// the first and the last.
    #[test]
    fn a_page_reports_its_place_and_the_number_of_pages() {
        let rows = vec![entry(1), entry(2), entry(3), entry(4)];
        for index in 0..4 {
            let page = DigestPage::build(&rows, 1, index, 4).expect("a page of one row");
            assert_eq!(page.index(), index, "the place of page {index}");
            assert_eq!(page.total(), 4, "four pages of one row");
            assert_eq!(
                page.entries(),
                &rows[index..=index],
                "the one row of page {index}"
            );
        }
    }

    /// A page covers its first key and not its end key, nothing before the first and nothing from the end on; the last
    /// page runs to the end of the key space.
    #[test]
    fn a_page_covers_from_its_first_key_up_to_its_end_key() {
        let rows = vec![entry(1), entry(2), entry(3)];
        let middle = DigestPage::build(&rows, 1, 1, 3).expect("the middle page");
        assert!(!middle.covers(&key(1)), "before the first key");
        assert!(middle.covers(&key(2)), "the first key");
        assert!(!middle.covers(&key(3)), "the end key is the next page's");

        let last = DigestPage::build(&rows, 1, 2, 3).expect("the last page");
        assert!(last.covers(&key(3)), "the first key of the last page");
        assert!(last.covers(&key(255)), "the last page has no end");
    }

    /// The end key is the first key of the next page, and the last page has none.
    #[test]
    fn a_page_ends_at_the_first_key_of_the_next_page() {
        let _guard = ::habilis_network_test_tracing::init();
        let rows = vec![entry(1), entry(2)];
        let first = DigestPage::build(&rows, 1, 0, 2).expect("the first page");
        assert_eq!(first.end_key(), Some(key(2)), "where page 1 starts");
        let last = DigestPage::build(&rows, 1, 1, 2).expect("the last page");
        assert_eq!(last.end_key(), None, "no page after the last");
    }

    /// A page that `build` returns is a page its own wire parser accepts.
    #[test]
    fn a_built_page_survives_the_wire_round_trip() {
        let rows = [entry(1), entry(2)];
        let built = DigestPage::build(&rows, 1, 0, 1);
        let wire_form = built.map(|page| {
            let text = serde_json::to_string(&page).expect("a page serializes");
            let parsed: Result<DigestPage, _> = serde_json::from_str(&text);
            parsed
        });
        assert!(
            !matches!(wire_form, Ok(Err(_))),
            "build returned a page that the parser refuses: {wire_form:?}"
        );
    }

    /// A total past the number of pages that the entries fill is refused, so no empty trailing page
    /// falls back to the zero key and overlaps the first page.
    #[test]
    fn build_refuses_a_total_that_the_entries_do_not_fill() {
        let rows = [entry(1), entry(2)];
        let built = DigestPage::build(&rows, 1, 3, 5);
        assert!(
            matches!(built, Err(DigestError::BadTotal)),
            "an empty trailing page must be refused, got {built:?}"
        );
    }

    #[test]
    fn build_of_a_huge_index_is_refused_and_does_not_overflow() {
        let built = DigestPage::build(&[entry(1)], 2, usize::MAX - 1, usize::MAX);
        assert!(
            matches!(built, Err(DigestError::BadTotal)),
            "a huge total is not the page count, got {built:?}"
        );
    }

    #[test]
    fn the_page_row_estimate_covers_the_measured_row() {
        let row_entry = DigestEntry::new(key(1), MAX_SAFE_INTEGER, ContentHash::of(b"row"));
        let row = serde_json::to_string(&row_wire(&row_entry).expect("a row in range"))
            .expect("a row must serialize")
            .len()
            + 1;
        assert!(
            PAGE_ROW >= row,
            "PAGE_ROW must cover the measured {row} bytes"
        );
    }

    #[test]
    fn a_digest_page_with_unsorted_entries_is_refused() {
        let rows = vec![entry(1), entry(2)];
        let page = DigestPage::build(&rows, 2, 0, 1).expect("a page of two sorted rows");
        let mut value: Value = serde_json::to_value(&page).expect("a page must serialize");
        value["entries"]
            .as_array_mut()
            .expect("a list of rows")
            .reverse();
        let parsed: Result<DigestPage, _> = serde_json::from_value(value);
        assert!(parsed.is_err(), "entries out of key order must be refused");
    }

    /// Two pages of one row each: the first starts at the zero key, and the last has no end key.
    fn two_pages() -> (Value, Value) {
        let rows = vec![entry(1), entry(2)];
        let first = DigestPage::build(&rows, 1, 0, 2).expect("the first page");
        let last = DigestPage::build(&rows, 1, 1, 2).expect("the last page");
        (
            serde_json::to_value(&first).expect("a page must serialize"),
            serde_json::to_value(&last).expect("a page must serialize"),
        )
    }

    fn hex(byte: u8) -> Value {
        json!(String::from_utf8(key(byte).hex().to_vec()).expect("hex is text"))
    }

    /// A page that is not the last has an end key, and a range that ends at or before its start is
    /// empty: a store builds neither, so the wire refuses them.
    #[test]
    fn a_middle_page_without_an_end_key_and_an_empty_range_are_refused() {
        let (mut first, _) = two_pages();
        first["end_key"] = Value::Null;
        let open_ended: Result<DigestPage, _> = serde_json::from_value(first.clone());
        assert!(
            open_ended.is_err(),
            "a page before the last must have an end key"
        );

        let (mut second, _) = two_pages();
        second["end_key"] = hex(0);
        let empty_range: Result<DigestPage, _> = serde_json::from_value(second);
        assert!(
            empty_range.is_err(),
            "an end key at or before the first key is an empty range"
        );
    }

    /// The contract of a range: the first page starts at the zero key, and the last page has no end
    /// key. A page that a store would not build is refused on the wire, whatever its entries.
    #[test]
    fn a_first_page_that_does_not_start_at_the_zero_key_is_refused() {
        let (mut first, _) = two_pages();
        let good: Result<DigestPage, _> = serde_json::from_value(first.clone());
        assert!(
            good.is_ok(),
            "the control: the page that a store builds parses"
        );

        first["first_key"] = hex(1);
        let parsed: Result<DigestPage, _> = serde_json::from_value(first);

        assert!(
            parsed.is_err(),
            "a first page with a first key above the zero key was accepted"
        );
    }

    #[test]
    fn a_last_page_with_an_end_key_is_refused() {
        let (_, mut last) = two_pages();
        let good: Result<DigestPage, _> = serde_json::from_value(last.clone());
        assert!(
            good.is_ok(),
            "the control: the page that a store builds parses"
        );

        last["end_key"] = hex(9);
        let parsed: Result<DigestPage, _> = serde_json::from_value(last);

        assert!(parsed.is_err(), "a last page with an end key was accepted");
    }

    #[test]
    fn a_page_that_breaks_the_range_contract_names_the_bad_range() {
        let (mut first, _) = two_pages();
        first["first_key"] = hex(1);

        let parsed: Result<DigestPage, _> = serde_json::from_value(first);
        let message = parsed.expect_err("the page is refused").to_string();

        assert!(
            message.contains(&DigestError::BadRange.to_string()),
            "the refusal does not name the range: {message}"
        );
    }

    #[test]
    fn a_digest_page_past_its_total_is_refused() {
        let page = DigestPage::build(&[entry(1)], 1, 0, 1).expect("a page the store would build");
        let text = serde_json::to_string(&page).expect("a page must serialize");
        let mut value: Value = serde_json::from_str(&text).expect("a value");
        value["index"] = json!(5);
        let parsed: Result<DigestPage, _> = serde_json::from_value(value);
        assert!(parsed.is_err(), "an index past the total must be refused");
    }

    #[test]
    fn a_digest_page_round_trips_through_its_wire_form() {
        let page = DigestPage::build(&[entry(1)], 1, 0, 1).expect("a page the store would build");
        let text = serde_json::to_string(&page).expect("a page must serialize");
        let back: DigestPage = serde_json::from_str(&text).expect("a page must parse");
        assert_eq!(back, page, "a page must come back equal from its wire form");
        let unknown = text.replacen('{', "{\"extra\":1,", 1);
        let parsed: Result<DigestPage, _> = serde_json::from_str(&unknown);
        assert!(parsed.is_err(), "an unknown field must be refused");
    }

    #[test]
    fn a_page_with_a_wrong_hash_is_refused() {
        let page = DigestPage::build(&[entry(1)], 1, 0, 1).expect("a page the store would build");
        let text = serde_json::to_string(&page).expect("a page must serialize");
        let mut value: Value = serde_json::from_str(&text).expect("a value");
        value["hash"] = json!("0".repeat(64));
        let parsed: Result<DigestPage, _> = serde_json::from_value(value);
        assert!(
            parsed.is_err(),
            "a page whose hash does not match its entries must be refused"
        );
    }
}

#[cfg(test)]
mod parser_properties {
    use arbitrary::{Result, Unstructured};
    use habilis_network_property::{Paths, Property, bytes, collection, mutated, overwritten};

    use super::{DigestEntry, DigestError, DigestPage, page_hash};
    use crate::digest::DigestRoot;
    use crate::{AuthorKey, ContentHash};

    /// A page that parses holds keys in order inside its range, and the writer gives it back.
    fn assert_valid_page(data: &[u8]) -> bool {
        let parsed: serde_json::Result<DigestPage> = serde_json::from_slice(data);
        let Ok(page) = parsed else {
            return false;
        };
        let keys: Vec<AuthorKey> = page.entries().iter().map(DigestEntry::key).collect();
        assert!(
            keys.is_sorted_by(|left, right| left.as_bytes() < right.as_bytes()),
            "keys in order"
        );
        assert!(keys.iter().all(|key| page.covers(key)), "keys in the range");
        assert!(page.index() < page.total(), "an index under the total");
        assert_eq!(
            page.hash(),
            page_hash(page.entries()),
            "the hash of the entries"
        );
        let text = serde_json::to_vec(&page).expect("a parsed page serializes");
        let again: DigestPage = serde_json::from_slice(&text).expect("it parses");
        assert_eq!(again, page, "a page after a second trip");
        true
    }

    /// A root that parses is the same root after a second trip.
    fn assert_valid_root(data: &[u8]) -> bool {
        let parsed_root: serde_json::Result<DigestRoot> = serde_json::from_slice(data);
        let Ok(root) = parsed_root else {
            return false;
        };
        let text = serde_json::to_vec(&root).expect("a parsed root serializes");
        let again: DigestRoot = serde_json::from_slice(&text).expect("it parses");
        assert_eq!(again, root, "a root after a second trip");
        true
    }

    fn page(input: &mut Unstructured<'_>) -> Result<DigestPage> {
        let mut sorted: Vec<u8> = bytes(input, 1..=4)?;
        sorted.sort_unstable();
        sorted.dedup();
        let entries: Vec<DigestEntry> = sorted
            .iter()
            .map(|&first| {
                DigestEntry::new(AuthorKey::from([first; 32]), 1, ContentHash::of(&[first]))
            })
            .collect();
        let rows = input.int_in_range(1..=4_usize)?;
        let total = entries.len().div_ceil(rows);
        let index = input.int_in_range(0..=total - 1)?;
        Ok(DigestPage::build(&entries, rows, index, total).expect("sorted rows make a page"))
    }

    /// `written` with 1 edit of its rows, its index or its total, under the hash of the rows as
    /// they are then: the parser gets to the rules on the rows.
    fn rehashed_page(input: &mut Unstructured<'_>, written: &[u8]) -> Result<Vec<u8>> {
        let mut page: serde_json::Value = serde_json::from_slice(written).expect("a page is JSON");
        let rows = page["entries"].as_array_mut().expect("rows");
        let at = input.int_in_range(0..=rows.len() - 1)?;
        match input.int_in_range(0..=4_u8)? {
            0 => rows[at][1] = serde_json::Value::from(input.int_in_range(1..=9_u8)?),
            1 => {
                let first: u8 = input.arbitrary()?;
                let key = AuthorKey::from([first; 32]);
                rows[at][0] = serde_json::to_value(key).expect("a key serializes");
            }
            2 => {
                let row = rows[at].clone();
                rows.push(row);
            }
            3 => page["total"] = serde_json::Value::from(input.int_in_range(0..=4_u8)?),
            _ => page["index"] = serde_json::Value::from(input.int_in_range(0..=4_u8)?),
        }
        let entries: Vec<DigestEntry> = page["entries"]
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| {
                let key = row[0].as_str().and_then(AuthorKey::decode_hex);
                let hash = row[2].as_str().and_then(ContentHash::decode_hex);
                let version = row[1].as_u64().expect("a version");
                DigestEntry::new(key.expect("a key"), version, hash.expect("a hash"))
            })
            .collect();
        page["hash"] = serde_json::to_value(page_hash(&entries)).expect("a hash serializes");
        Ok(serde_json::to_vec(&page).expect("a value serializes"))
    }

    /// `written` as page 0 of 2 that ends at the key of its last row, which the range does not
    /// hold. Few edits of `rehashed_page` put a row out of the range.
    fn cut_page(written: &[u8]) -> Vec<u8> {
        let mut page: serde_json::Value = serde_json::from_slice(written).expect("a page is JSON");
        let rows = page["entries"].as_array().expect("rows");
        let last = rows.last().expect("a row")[0].clone();
        page["index"] = serde_json::Value::from(0_u8);
        page["total"] = serde_json::Value::from(2_u8);
        page["end_key"] = last;
        serde_json::to_vec(&page).expect("a value serializes")
    }

    #[test]
    fn prop_a_digest_is_valid() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut pages = Paths::default();
        let mut roots = Paths::default();
        // The rules on the rows and the range of a page. Each one must refuse some pages.
        let mut rules = [
            (DigestError::Unsorted, 0),
            (DigestError::OutsideRange, 0),
            (DigestError::BadRange, 0),
            (DigestError::IndexPastTotal, 0),
        ];
        Property::new(1024).check(|input| {
            let written = serde_json::to_vec(&page(input)?).expect("a page serializes");
            assert!(assert_valid_page(&written), "a built page parses");
            pages.record(assert_valid_page(&mutated(input, &written)?));
            // The page hash covers the entries, so the bytes above are almost all refused. A new
            // hash after an edit of the rows takes the edit past it.
            let edited = rehashed_page(input, &written)?;
            pages.record(assert_valid_page(&edited));
            let cut = cut_page(&written);
            pages.record(assert_valid_page(&cut));
            for broken in [edited, cut] {
                let refused: serde_json::Result<DigestPage> = serde_json::from_slice(&broken);
                if let Err(error) = refused {
                    let text = error.to_string();
                    for (rule, count) in &mut rules {
                        *count += usize::from(text.starts_with(&rule.to_string()));
                    }
                }
            }
            let counts: Vec<u8> = collection(input, 2..=2, |input| input.int_in_range(1..=9))?;
            let root = format!(
                r#"{{"root":"{}","total":{}}}"#,
                String::from_utf8_lossy(&ContentHash::of(&counts).hex()),
                counts[0]
            );
            assert!(assert_valid_root(root.as_bytes()), "a written root parses");
            roots.record(assert_valid_root(&mutated(input, root.as_bytes())?));
            let other = overwritten(input, root.as_bytes())?;
            roots.record(assert_valid_root(&other));
            // Another digit at 1 place of the hash keeps the form of a root.
            let at = r#"{"root":""#.len() + input.int_in_range(0..=63_usize)?;
            let mut redigited = root.clone().into_bytes();
            redigited[at] = *input.choose(b"0123456789abcdefg")?;
            roots.record(assert_valid_root(&redigited));
            let total = input.int_in_range(0..=9_u8)?;
            let retotaled = root.replace(
                &format!(r#""total":{}"#, counts[0]),
                &format!(r#""total":{total}"#),
            );
            assert_eq!(
                assert_valid_root(retotaled.as_bytes()),
                total != 0,
                "a root of {total} pages"
            );
            let raw = bytes(input, 0..=120)?;
            pages.record(assert_valid_page(&raw));
            roots.record(assert_valid_root(&raw));

            Ok(())
        });
        pages.assert_both("DigestPage");
        for (rule, count) in rules {
            eprintln!("count DigestPage {rule:?}: {count}");
            assert!(count >= 16, "{rule:?} refused {count} pages");
        }
        roots.assert_both("DigestRoot");
    }
}
