//! Kani proofs of the byte ledger, for every charge and release.

use crate::reassembly::byte_ledger::{AuthorBytes, ByteLedger};

/// Three authors, each holding a count of bytes; the proof needs no heap and no hash map.
#[derive(Default)]
struct ArrayMap {
    held: [usize; 3],
}

impl AuthorBytes<usize> for ArrayMap {
    fn held(&self, author: &usize) -> usize {
        self.held[*author]
    }

    fn hold(&mut self, author: usize, bytes: usize) {
        self.held[author] = bytes;
    }
}

/// The bytes of one author or one step: below 2^20, so no sum of the proof overflows.
fn bytes() -> usize {
    kani::any_where(|count: &usize| *count < 1 << 20)
}

/// A ledger whose total is the sum of its authors.
fn ledger() -> ByteLedger<ArrayMap> {
    let held = [bytes(), bytes(), bytes()];
    ByteLedger {
        total: held[0] + held[1] + held[2],
        authors: ArrayMap { held },
    }
}

/// The bytes that the three authors hold together.
fn held_sum(ledger: &ByteLedger<ArrayMap>) -> usize {
    let held = ledger.authors.held;
    held[0] + held[1] + held[2]
}

/// A charge adds its bytes to the author and the total, and nothing else changes. One step of an induction:
/// the total is the sum of the authors before the step and after it.
#[kani::proof]
fn a_charge_keeps_the_total_the_sum_of_the_authors() {
    let mut ledger = ledger();
    let author: usize = kani::any_where(|at: &usize| *at < 3);
    let step = bytes();
    let before = ledger.authors.held;

    ledger.charge(author, step);

    assert_eq!(
        ledger.total,
        held_sum(&ledger),
        "the total is the sum of the authors after a charge"
    );
    assert_eq!(
        ledger.held_by(&author),
        before[author] + step,
        "the author holds what it held and the charge"
    );
    kani::cover!(step > 0, "a charge of some bytes");
}

/// A release of bytes that were charged takes them from the author and the total, with no underflow, and
/// leaves the total the sum of the authors. An author that holds nothing after it holds no entry.
#[kani::proof]
fn a_release_of_charged_bytes_keeps_the_total_the_sum_of_the_authors() {
    let mut ledger = ledger();
    let author: usize = kani::any_where(|at: &usize| *at < 3);
    let step: usize = kani::any_where(|count: &usize| *count <= ledger.authors.held[author]);
    let before = ledger.authors.held;

    ledger.release(author, step);

    assert_eq!(
        ledger.total,
        held_sum(&ledger),
        "the total is the sum of the authors after a release"
    );
    assert_eq!(
        ledger.held_by(&author),
        before[author] - step,
        "the author holds what it held less the release"
    );
    kani::cover!(
        ledger.held_by(&author) == 0 && step > 0,
        "a release that empties an author"
    );
    kani::cover!(
        ledger.held_by(&author) > 0 && step > 0,
        "a release that leaves bytes held"
    );
}
