//! The bytes that the buffered shards are charged, in total and by author.

use std::collections::HashMap;
use std::hash::Hash;

/// The bytes held by each author, behind a seam so a proof can use a small map. An author that holds none has
/// no entry.
pub(super) trait AuthorBytes<Author> {
    /// The bytes that `author` holds.
    fn held(&self, author: &Author) -> usize;
    /// Sets the bytes that `author` holds; none removes the entry.
    fn hold(&mut self, author: Author, bytes: usize);
}

impl<Author: Eq + Hash> AuthorBytes<Author> for HashMap<Author, usize> {
    fn held(&self, author: &Author) -> usize {
        self.get(author).copied().unwrap_or(0)
    }

    fn hold(&mut self, author: Author, bytes: usize) {
        if bytes == 0 {
            self.remove(&author);
        } else {
            self.insert(author, bytes);
        }
    }
}

/// Every byte that a charge adds, a release takes away exactly: a release is of bytes that were charged to that
/// author, so the total is the sum of the authors and no count goes below zero.
#[derive(Debug, Default, Clone)]
pub(super) struct ByteLedger<Map> {
    /// The bytes held by all authors.
    pub(super) total: usize,
    /// The bytes held by each author.
    pub(super) authors: Map,
}

impl<Map> ByteLedger<Map> {
    /// The bytes that `author` holds.
    pub(super) fn held_by<Author>(&self, author: &Author) -> usize
    where
        Map: AuthorBytes<Author>,
    {
        self.authors.held(author)
    }

    /// Charges `bytes` to `author`.
    pub(super) fn charge<Author: Copy>(&mut self, author: Author, bytes: usize)
    where
        Map: AuthorBytes<Author>,
    {
        self.total += bytes;
        self.authors
            .hold(author, self.authors.held(&author) + bytes);
    }

    /// Releases `bytes` that were charged to `author`. A release of more than was charged is a bug of the caller: a debug
    /// build asserts it, and a release build stops at zero, so a wrong count never wraps into a count that no budget can reach.
    pub(super) fn release<Author: Copy>(&mut self, author: Author, bytes: usize)
    where
        Map: AuthorBytes<Author>,
    {
        let held = self.authors.held(&author);
        debug_assert!(
            bytes <= held && bytes <= self.total,
            "a release of {bytes} bytes, of which the author holds {held} and the ledger {}",
            self.total
        );
        self.total = self.total.saturating_sub(bytes);
        self.authors.hold(author, held.saturating_sub(bytes));
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::ByteLedger;

    /// A release takes back what a charge added, for the author and in total.
    #[test]
    fn a_release_takes_back_a_charge() {
        let mut ledger: ByteLedger<HashMap<u8, usize>> = ByteLedger::default();
        ledger.charge(1, 10);
        ledger.charge(2, 5);

        ledger.release(1, 4);

        assert_eq!(ledger.total, 11, "the total after a release");
        assert_eq!(ledger.held_by(&1), 6, "the author that released");
        assert_eq!(ledger.held_by(&2), 5, "the other author");
        ledger.release(1, 6);
        assert_eq!(
            ledger.held_by(&1),
            0,
            "an author that released all holds none"
        );
        assert!(!ledger.authors.contains_key(&1), "and has no entry");
    }

    /// A release of more than was charged stops at zero, for the author and in total, and wraps nowhere: this is the release build.
    #[cfg(not(debug_assertions))]
    #[test]
    fn a_release_of_more_than_was_charged_stops_at_zero_in_a_release_build() {
        let mut ledger: ByteLedger<HashMap<u8, usize>> = ByteLedger::default();
        ledger.charge(1, 10);
        ledger.charge(2, 5);

        ledger.release(1, 11);

        assert_eq!(ledger.held_by(&1), 0, "the author stops at zero");
        assert_eq!(
            ledger.total, 4,
            "the total loses the 11 bytes, and no more than it held"
        );
        ledger.release(2, 100);
        assert_eq!(ledger.total, 0, "the total stops at zero");
        assert_eq!(ledger.held_by(&2), 0, "the other author stops at zero");
    }

    /// A release of more than was charged is a bug of the caller: a debug build says so.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "a release of 11 bytes")]
    fn a_release_of_more_than_was_charged_is_refused_in_a_debug_build() {
        let mut ledger: ByteLedger<HashMap<u8, usize>> = ByteLedger::default();
        ledger.charge(1, 10);

        ledger.release(1, 11);
    }
}
