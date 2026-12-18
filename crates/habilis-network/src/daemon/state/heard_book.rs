//! When each peer was last heard: the deadline of the silence sweep, and the instant that the roster reports.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::Duration;

use crate::protocol::AuthorKey;
use crate::util::clock::Instant;

/// When one peer was last heard, on one clock, as two instants that move apart only by a stall.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Heard<Time> {
    /// The eviction mark: the sweep evicts the peer when the mark is older than the alive timeout. The stall
    /// forgiveness moves it to the present, so a late sweep does not evict every peer at once.
    pub(crate) mark: Time,
    /// The real last-heard instant, which the roster and the timeout event report. The forgiveness leaves it.
    pub(crate) real: Time,
}

impl<Time: Copy + Ord> Heard<Time> {
    /// A peer heard at `at`: the mark and the real instant are one.
    pub(crate) fn at(at: Time) -> Self {
        Self { mark: at, real: at }
    }

    /// The record after a frame of the peer at `now`. A peer that is new to the book gets its first record from any frame, or
    /// the sweep could never evict it. A peer that is in it moves only when `refresh` says that the frame vouches for it.
    #[must_use]
    pub(crate) fn after_frame(held: Option<Self>, now: Time, refresh: bool) -> Self {
        match held {
            Some(heard) if !refresh => heard,
            Some(_) | None => Self::at(now),
        }
    }

    /// The forgiveness of a stall at `now`: the mark moves to the present and the real instant stays.
    #[must_use]
    pub(crate) fn forgiven_at(self, now: Time) -> Self {
        Self { mark: now, ..self }
    }

    /// Whether the silence of the peer is past `timeout` at `now`, by the mark. `elapsed` reads the span between two
    /// instants.
    pub(crate) fn is_silent(
        &self,
        now: Time,
        timeout: Duration,
        elapsed: impl Fn(Time, Time) -> Duration,
    ) -> bool {
        elapsed(now, self.mark) > timeout
    }
}

/// The last-heard record of each peer of the roster.
#[derive(Debug, Clone, Default)]
pub(crate) struct HeardBook {
    entries: HashMap<AuthorKey, Heard<Instant>>,
}

impl HeardBook {
    /// Record `key` as heard at `at`, with the mark and the real instant at it.
    #[cfg(test)]
    pub(crate) fn insert(&mut self, key: AuthorKey, at: Instant) {
        self.entries.insert(key, Heard::at(at));
    }

    /// A frame of `key` reached us at `now`. A peer that is new to the book gets its first entry from any frame, or
    /// the sweep could never evict it. A peer that is in it moves only when `refresh` says the frame vouches for it. One lookup, and
    /// no write when the record does not change.
    pub(crate) fn note(&mut self, key: AuthorKey, now: Instant, refresh: bool) {
        match self.entries.entry(key) {
            Entry::Occupied(mut slot) => {
                let next = Heard::after_frame(Some(*slot.get()), now, refresh);
                if next != *slot.get() {
                    slot.insert(next);
                }
            }
            Entry::Vacant(slot) => {
                slot.insert(Heard::after_frame(None, now, refresh));
            }
        }
    }

    /// The eviction mark of `key`.
    #[cfg(test)]
    pub(crate) fn get(&self, key: &AuthorKey) -> Option<&Instant> {
        self.entries.get(key).map(|heard| &heard.mark)
    }

    /// The eviction mark of `key`, which a test expects to be there.
    #[cfg(test)]
    pub(crate) fn mark(&self, key: &AuthorKey) -> Instant {
        self.get(key).copied().expect("the peer was heard")
    }

    /// When `key` was really heard.
    pub(crate) fn real(&self, key: &AuthorKey) -> Option<&Instant> {
        self.entries.get(key).map(|heard| &heard.real)
    }

    /// Whether the book holds `key`.
    #[cfg(test)]
    pub(crate) fn contains_key(&self, key: &AuthorKey) -> bool {
        self.entries.contains_key(key)
    }

    /// The number of peers in the book.
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Take `key` out of the book, with when it was heard.
    pub(crate) fn remove(&mut self, key: &AuthorKey) -> Option<Heard<Instant>> {
        self.entries.remove(key)
    }

    /// The forgiveness of a stall at `now`: every peer gets a full timeout from now, and the real instants stay.
    pub(crate) fn forgive_stall(&mut self, now: Instant) {
        for heard in self.entries.values_mut() {
            *heard = heard.forgiven_at(now);
        }
    }

    /// The peers whose silence is past `timeout` at `now`.
    pub(crate) fn silent(&self, now: Instant, timeout: Duration) -> Vec<AuthorKey> {
        let elapsed = |later: Instant, earlier: Instant| later.duration_since(earlier);
        let silent = self
            .entries
            .iter()
            .filter(|(_, heard)| heard.is_silent(now, timeout, elapsed));
        silent.map(|(key, _)| *key).collect()
    }

    /// Keep the peers that `keep` accepts.
    pub(crate) fn retain(&mut self, keep: impl Fn(&AuthorKey) -> bool) {
        self.entries.retain(|key, _| keep(key));
    }
}

#[cfg(kani)]
mod proofs;
