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

    /// Releases `bytes` that were charged to `author`.
    pub(super) fn release<Author: Copy>(&mut self, author: Author, bytes: usize)
    where
        Map: AuthorBytes<Author>,
    {
        self.total -= bytes;
        self.authors
            .hold(author, self.authors.held(&author) - bytes);
    }
}

#[cfg(kani)]
mod proofs;
