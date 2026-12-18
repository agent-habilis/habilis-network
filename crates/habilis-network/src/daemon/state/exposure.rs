//! What the operator was shown of each peer of the roster: shown, or held back.

use std::collections::HashMap;

use crate::protocol::AuthorKey;

/// What the operator was shown of one peer. A peer that was never shown has no entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shown {
    /// The arrival, or the return, of the peer was shown.
    Surfaced,
    /// The peer came back from quiet with frames stamped before our join: the operator read "timed out" for it and
    /// reads its return when a frame shows it.
    HeldBack,
}

/// What one step does to what the operator was shown of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Move {
    /// Show the key.
    Surface,
    /// Take the key out of the shown peers.
    Unsurface,
    /// Hold the return of the key back.
    HoldBack,
}

impl Move {
    /// What the step leaves of `entry`. A shown peer and a held-back return are the two values of one entry, so a key is
    /// never both. A surface shows the key whatever it was, so a held-back return is shown by it. An unsurface takes only a
    /// shown peer, and a hold-back holds back only a key that is not shown: a shown peer stays shown.
    pub(crate) fn on(self, entry: Option<Shown>) -> Option<Shown> {
        match (self, entry) {
            (Self::Surface, _) => Some(Shown::Surfaced),
            (Self::Unsurface, Some(Shown::Surfaced)) => None,
            (Self::HoldBack, None | Some(Shown::HeldBack)) => Some(Shown::HeldBack),
            (Self::Unsurface | Self::HoldBack, held) => held,
        }
    }
}

/// The shown peers and the held-back returns, in one map.
#[derive(Debug, Clone, Default)]
pub(crate) struct Exposure {
    shown: HashMap<AuthorKey, Shown>,
}

impl Exposure {
    fn apply(&mut self, key: AuthorKey, step: Move) {
        match step.on(self.shown.get(&key).copied()) {
            Some(shown) => self.shown.insert(key, shown),
            None => self.shown.remove(&key),
        };
    }

    /// Show `key`: a held-back return is shown by this call too.
    pub(crate) fn surface(&mut self, key: AuthorKey) {
        self.apply(key, Move::Surface);
    }

    /// Whether the arrival or the return of `key` was shown.
    pub(crate) fn is_surfaced(&self, key: &AuthorKey) -> bool {
        self.shown.get(key) == Some(&Shown::Surfaced)
    }

    /// Take `key` out of the shown peers. A held-back return stays.
    pub(crate) fn unsurface(&mut self, key: &AuthorKey) {
        self.apply(*key, Move::Unsurface);
    }

    /// Hold the return of `key` back until a frame shows it. A key that is shown stays shown.
    pub(crate) fn hold_back(&mut self, key: AuthorKey) {
        self.apply(key, Move::HoldBack);
    }

    /// Whether the return of `key` is held back.
    pub(crate) fn is_held_back(&self, key: &AuthorKey) -> bool {
        self.shown.get(key) == Some(&Shown::HeldBack)
    }

    /// Forget everything shown of `key`.
    pub(crate) fn forget(&mut self, key: &AuthorKey) {
        self.shown.remove(key);
    }

    /// The number of shown peers.
    pub(crate) fn surfaced_len(&self) -> usize {
        self.shown
            .values()
            .filter(|shown| **shown == Shown::Surfaced)
            .count()
    }

    /// Keep the held-back returns of the keys that `keep` accepts. The shown peers stay.
    pub(crate) fn retain_held_back(&mut self, keep: impl Fn(&AuthorKey) -> bool) {
        self.shown
            .retain(|key, shown| *shown == Shown::Surfaced || keep(key));
    }
}

#[cfg(kani)]
mod proofs;
