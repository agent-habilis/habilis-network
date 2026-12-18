//! Kani proofs of the answer cap of the proof book, for every size of roster.

use crate::daemon::state::proof_book::{
    self, ANSWERS_PER_MINUTE, ANSWERS_PER_MINUTE_MAX, ProofBook,
};
use crate::util::clock::Instant;
use crate::util::table::vec_table::VecTable;

/// This proves the clamp of the answer cap; the rule that a small book answers the floor of 30 askers a minute is
/// the unit test `a_small_book_still_answers_thirty_askers_a_minute`. The answers per minute never fall below the documented floor, whatever the roster, never pass the ceiling of
/// the list that holds them, and never fall as the roster grows.
#[kani::proof]
fn the_answer_cap_is_between_the_floor_and_the_ceiling_and_grows_with_the_roster() {
    let small: usize = kani::any();
    let large: usize = kani::any();
    kani::assume(small <= large);

    let low = proof_book::answer_cap(small);
    let high = proof_book::answer_cap(large);

    assert!(
        (ANSWERS_PER_MINUTE..=ANSWERS_PER_MINUTE_MAX).contains(&low),
        "the cap of a small roster is at least the floor and at most the ceiling"
    );
    assert!(low <= high, "a larger roster is never answered less");
    kani::cover!(small < ANSWERS_PER_MINUTE, "a roster under the floor");
    kani::cover!(large > ANSWERS_PER_MINUTE_MAX, "a roster over the ceiling");
}

/// The book of the proofs: `u8` sessions and proofs, a cap of two, and a table on an array.
type Book = ProofBook<u8, u8, VecTable<u8, u8>, VecTable<u8, Instant>>;

/// At the cap, a proof that comes in takes the place of the oldest session that is not live, and never the place of a
/// live one: every live session that was held is held after, the book holds no more than its cap, and when every held
/// session is live the proof is refused and counted.
#[kani::proof]
#[kani::unwind(6)]
fn a_proof_that_comes_in_never_evicts_a_live_session() {
    let mut book = Book::with_cap(2);
    let live_zero: bool = kani::any();
    let live_one: bool = kani::any();
    book.insert(0, 10);
    book.insert(1, 11);
    let refused_before = book.refused();
    let is_live = |key: &u8, _: &u8| if *key == 0 { live_zero } else { live_one };

    book.insert_evicting(2, 12, is_live);

    assert!(book.len() <= 2, "the book holds no more than its cap");
    if live_zero {
        assert!(book.get(&0).is_some(), "a live session is never evicted");
    }
    if live_one {
        assert!(book.get(&1).is_some(), "a live session is never evicted");
    }
    if live_zero && live_one {
        assert!(
            book.get(&2).is_none(),
            "with every session live the new proof is refused"
        );
        assert_eq!(
            book.refused(),
            refused_before + 1,
            "and the refusal is counted"
        );
    } else {
        assert!(
            book.get(&2).is_some(),
            "with a session that is not live the new proof is held"
        );
        if !live_zero {
            assert!(
                book.get(&0).is_none(),
                "the oldest session that is not live is the one that goes"
            );
        }
        if live_zero && !live_one {
            assert!(
                book.get(&1).is_none(),
                "the newer session goes when the older one is live"
            );
        }
    }
    kani::cover!(
        live_zero && !live_one,
        "the older session is live and the newer is not"
    );
    kani::cover!(!live_zero && live_one, "the older session is not live");
    kani::cover!(live_zero && live_one, "every session live");
}
