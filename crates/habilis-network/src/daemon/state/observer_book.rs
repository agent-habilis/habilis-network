//! The keys that said that they are observers.

use std::collections::VecDeque;

use crate::protocol::AuthorKey;

/// The most keys that the book holds. A key costs its signer nothing, so the book has a cap.
pub(crate) const OBSERVER_BOOK_CAP: usize = 1024;

/// Whether a write of a marked key was reported in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Report {
    Due,
    Made,
}

/// The keys that named themselves observers in a `PeerInfo`, in the order that they did.
///
/// A mark stays while its key is known: a later `PeerInfo` without the field does not clear it. The
/// role of a node is fixed for its run and the key is new at each run, so a node that starts again as
/// a normal member has a key with no mark. Only the signer of a `PeerInfo` marks a key, and it marks
/// its own.
#[derive(Debug, Default)]
pub(crate) struct ObserverBook {
    marked: VecDeque<(AuthorKey, Report)>,
}

impl ObserverBook {
    /// Marks `key`. Returns whether the mark is new. A full book first drops the oldest key that
    /// `is_known` does not hold, else the oldest key. So when every one of the `OBSERVER_BOOK_CAP`
    /// marks is of a known key, the oldest known one goes: its slices are taken again, until a
    /// `PeerInfo` of that key marks it again.
    pub(crate) fn mark(&mut self, key: AuthorKey, is_known: impl Fn(&AuthorKey) -> bool) -> bool {
        if self.holds(&key) {
            return false;
        }
        if self.marked.len() >= OBSERVER_BOOK_CAP {
            let stranger = self.marked.iter().position(|(held, _)| !is_known(held));
            self.marked.remove(stranger.unwrap_or(0));
        }
        self.marked.push_back((key, Report::Due));
        true
    }

    /// How many keys are marked.
    pub(crate) fn len(&self) -> usize {
        self.marked.len()
    }

    /// Whether `key` is marked.
    pub(crate) fn holds(&self, key: &AuthorKey) -> bool {
        self.marked.iter().any(|(held, _)| held == key)
    }

    /// Whether a write of `key` that is dropped now is to be reported: true once for a marked key.
    pub(crate) fn report_due(&mut self, key: &AuthorKey) -> bool {
        let due = self
            .marked
            .iter_mut()
            .find(|(held, report)| held == key && *report == Report::Due);
        match due {
            Some((_, report)) => {
                *report = Report::Made;
                true
            }
            None => false,
        }
    }

    /// Drops the mark of `key`.
    pub(crate) fn forget(&mut self, key: &AuthorKey) {
        self.marked.retain(|(held, _)| held != key);
    }
}

#[cfg(test)]
mod tests {
    use super::{OBSERVER_BOOK_CAP, ObserverBook};
    use crate::protocol::AuthorKey;

    fn key(number: usize) -> AuthorKey {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&u64::try_from(number).unwrap_or(u64::MAX).to_le_bytes());
        AuthorKey::from(bytes)
    }

    #[test]
    fn a_write_of_a_marked_key_is_reported_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut book = ObserverBook::default();
        assert!(!book.report_due(&key(1)), "an unmarked key");

        assert!(book.mark(key(1), |_| false), "the first mark");
        assert!(!book.mark(key(1), |_| false), "the second mark");
        assert!(book.report_due(&key(1)), "the first write");
        assert!(!book.report_due(&key(1)), "the second write");

        book.forget(&key(1));
        assert!(!book.holds(&key(1)), "a forgotten key");
    }

    /// Ten times the cap of keys, known or not, leaves the book at its cap with the newest keys.
    #[test]
    fn the_book_stays_at_its_cap() {
        let _guard = ::habilis_network_test_tracing::init();
        for known in [false, true] {
            let mut book = ObserverBook::default();
            for number in 0..OBSERVER_BOOK_CAP * 10 {
                book.mark(key(number), |_| known);
            }

            assert_eq!(book.len(), OBSERVER_BOOK_CAP, "known keys: {known}");
            assert!(
                book.holds(&key(OBSERVER_BOOK_CAP * 10 - 1)),
                "the newest key is marked, known keys: {known}"
            );
            assert!(
                !book.holds(&key(0)),
                "the oldest key went, known keys: {known}"
            );
        }
    }

    #[test]
    fn a_full_book_drops_a_stranger_before_a_known_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut book = ObserverBook::default();
        for number in 0..OBSERVER_BOOK_CAP {
            book.mark(key(number), |_| false);
        }

        let known = key(0);
        book.mark(key(OBSERVER_BOOK_CAP), |held| *held == known);

        assert!(book.holds(&known), "the oldest key is known, so it stays");
        assert!(!book.holds(&key(1)), "the oldest stranger goes");
        assert!(book.holds(&key(OBSERVER_BOOK_CAP)), "the new key");
    }
}
