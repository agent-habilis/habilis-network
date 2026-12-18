//! Kani proofs of the progression of a reading of a digest, page by page.

use crate::gossip::digest_round;

/// The next page is the one after, still inside the digest, or the reading ends; and from the first page the pages that are
/// read are exactly the pages of the digest, one after the other, and then it ends. No count wraps, whatever the
/// index.
#[kani::proof]
#[kani::unwind(6)]
fn a_reading_visits_each_page_once_and_then_ends() {
    let total: usize = kani::any();
    kani::assume(total >= 1 && total <= 4);

    let mut index = digest_round::FIRST_PAGE;
    let mut visited = 1;
    while let Some(next) = digest_round::next_page(index, total) {
        assert_eq!(next, index + 1, "the next page is the one after");
        assert!(next < total, "the next page is inside the digest");
        index = next;
        visited += 1;
    }

    assert_eq!(
        visited, total,
        "the pages read are those of the digest, each once"
    );
    assert!(index + 1 == total, "the reading ends on the last page");
    assert_eq!(
        digest_round::FIRST_PAGE,
        0,
        "a reading starts at the first page, the one that the index 0 of a digest names"
    );
    kani::cover!(total == 1, "a digest of one page");
    kani::cover!(total == 4, "a digest of four pages");
}

/// A reading at any index, a count at the top of `usize` included, ends or goes to the page after, never wraps.
#[kani::proof]
fn the_page_after_never_wraps() {
    let index: usize = kani::any();
    let total: usize = kani::any();

    match digest_round::next_page(index, total) {
        Some(next) => {
            assert_eq!(next, index + 1, "the next page is the one after");
            assert!(next < total, "and it is inside the digest");
        }
        None => assert!(
            index == usize::MAX || index + 1 >= total,
            "the reading ends only on the last page, or at the top of the count"
        ),
    }
    kani::cover!(index == usize::MAX, "an index at the top of usize");
    kani::cover!(
        index < total && index != usize::MAX,
        "an index inside the digest"
    );
}
