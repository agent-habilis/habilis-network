//! How long each quiet peer has been silent: when it went quiet, and the suspends that made it older.

use std::collections::HashMap;
use std::time::Duration;

use crate::protocol::AuthorKey;
use crate::util::clock::Instant;

/// One quiet peer: when it was last heard before it went quiet, and the silence that the wall clock counted and
/// the monotonic clock did not (a suspend). The second is a span, not a moved instant: an `Instant` cannot go
/// back past the origin of its clock, and a browser clock starts at the page load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuietSpell<Time> {
    /// The last-heard instant of the peer when it went quiet.
    pub(crate) since: Time,
    /// The suspends that came after it was last heard, as one span.
    pub(crate) aged: Duration,
}

impl<Time: Copy> QuietSpell<Time> {
    /// A peer that went quiet, last heard at `since`, with no suspend yet.
    pub(crate) fn begun(since: Time) -> Self {
        Self {
            since,
            aged: Duration::ZERO,
        }
    }

    /// The spell after a suspend of `missed`: the peer is older by it.
    #[must_use]
    pub(crate) fn aged_by(self, missed: Duration) -> Self {
        Self {
            aged: self.aged.saturating_add(missed),
            ..self
        }
    }

    /// How long the peer has been silent at `now`, suspends included. `elapsed` reads the span between two instants.
    pub(crate) fn silence(&self, now: Time, elapsed: impl Fn(Time, Time) -> Duration) -> Duration {
        elapsed(now, self.since).saturating_add(self.aged)
    }
}

/// Where a quiet peer stands in its quiet time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuietPhase {
    /// The peer was silent for no more than the quiet TTL: it can return, and its state is kept for it.
    Quiet,
    /// The peer was silent past the quiet TTL: it leaves the quiet set, and a later frame can still bring it back.
    Lapsed,
}

impl QuietPhase {
    /// The phase of a peer that has been silent for `silence`: lapsed exactly when the silence passes `ttl`.
    pub(crate) fn of(silence: Duration, ttl: Duration) -> Self {
        if silence > ttl {
            Self::Lapsed
        } else {
            Self::Quiet
        }
    }
}

/// The spell of each quiet peer. It holds the keys of the quiet set that have a recency: the sweep keeps it to them.
#[derive(Debug, Clone, Default)]
pub(crate) struct QuietBook {
    spells: HashMap<AuthorKey, QuietSpell<Instant>>,
}

impl QuietBook {
    /// `key` went quiet, last heard at `since`: it starts a spell with no suspend, in place of an older one.
    pub(crate) fn begin(&mut self, key: AuthorKey, since: Instant) {
        self.spells.insert(key, QuietSpell::begun(since));
    }

    /// Every quiet peer is older by `missed`.
    pub(crate) fn age_all(&mut self, missed: Duration) {
        for spell in self.spells.values_mut() {
            *spell = spell.aged_by(missed);
        }
    }

    /// `key` is older by `missed`, if it is quiet.
    pub(crate) fn age(&mut self, key: &AuthorKey, missed: Duration) {
        if let Some(spell) = self.spells.get_mut(key) {
            *spell = spell.aged_by(missed);
        }
    }

    /// How long `key` has been silent at `now`, suspends included.
    pub(crate) fn silence(&self, key: &AuthorKey, now: Instant) -> Option<Duration> {
        let elapsed = |later: Instant, earlier: Instant| later.duration_since(earlier);
        self.spells
            .get(key)
            .map(|spell| spell.silence(now, elapsed))
    }

    /// The quiet peers that have a spell.
    #[cfg(test)]
    pub(crate) fn keys(&self) -> Vec<AuthorKey> {
        self.spells.keys().copied().collect()
    }

    /// The quiet peers that lapsed at `now`: silent for longer than `ttl`, suspends included.
    pub(crate) fn lapsed(&self, now: Instant, ttl: Duration) -> Vec<AuthorKey> {
        let elapsed = |later: Instant, earlier: Instant| later.duration_since(earlier);
        let lapsed = self.spells.iter().filter(|(_, spell)| {
            QuietPhase::of(spell.silence(now, elapsed), ttl) == QuietPhase::Lapsed
        });
        lapsed.map(|(key, _)| *key).collect()
    }

    /// The number of spells.
    pub(crate) fn len(&self) -> usize {
        self.spells.len()
    }

    /// End the spell of `key`: it is back, or it lapsed, or it left.
    pub(crate) fn end(&mut self, key: &AuthorKey) {
        self.spells.remove(key);
    }

    /// Keep the spells of the keys that `keep` accepts.
    pub(crate) fn retain(&mut self, keep: impl Fn(&AuthorKey) -> bool) {
        self.spells.retain(|key, _| keep(key));
    }

    /// Start a spell for a test, as `begin` does.
    #[cfg(test)]
    pub(crate) fn insert(&mut self, key: AuthorKey, since: Instant) {
        self.begin(key, since);
    }

    /// Whether `key` has a spell.
    #[cfg(test)]
    pub(crate) fn contains_key(&self, key: &AuthorKey) -> bool {
        self.spells.contains_key(key)
    }
}

#[cfg(kani)]
mod proofs;
