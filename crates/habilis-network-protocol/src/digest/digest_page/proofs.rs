//! Kani proofs of the digest pages.

use crate::digest::digest_page;

/// The pages of a digest partition the key space: with the page count that `build` requires, the
/// first page starts at the zero key, each page ends where the next one starts, the last page runs to
/// the end of the key space, and every key is in exactly one page.
#[kani::proof]
#[kani::unwind(6)]
fn the_pages_of_a_digest_partition_the_key_space() {
    let keys: [u8; 4] = kani::any();
    let len: usize = kani::any_where(|len: &usize| *len <= keys.len());
    let rows: usize = kani::any_where(|rows: &usize| (1..=3).contains(rows));
    let sorted = &keys[..len];
    kani::assume(sorted.windows(2).all(|pair| pair[0] < pair[1]));
    let total = digest_page::page_count(len, rows);
    let probe: u8 = kani::any();

    let mut covering = 0usize;
    let mut expected_first = 0u8;
    let mut index = 0;
    while index < total {
        let (first, end) = digest_page::page_range(sorted, |key| *key, rows, index, 0u8);
        if index == 0 {
            assert_eq!(first, 0, "the first page starts at the zero key");
        } else {
            assert_eq!(
                first, expected_first,
                "a page starts where the one before it ends"
            );
        }
        assert_eq!(
            end.is_none(),
            index + 1 == total,
            "only the last page runs to the end of the key space"
        );
        if let Some(end_key) = end {
            assert!(first < end_key, "a page with an end is not empty of range");
            expected_first = end_key;
        }
        if digest_page::in_range(&probe, &first, end.as_ref()) {
            covering += 1;
        }
        index += 1;
    }

    assert_eq!(
        covering, 1,
        "a key in no page, or in two, breaks the pull of a digest"
    );
    kani::cover!(total == 1, "a one page digest is reachable");
    kani::cover!(total == 3, "a three page digest is reachable");
    kani::cover!(len == 0, "an empty store is one page");
}
