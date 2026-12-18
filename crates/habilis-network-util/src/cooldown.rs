//! A per-key throttle bounded by construction.
//!
//! Records each key's last `note` time and reports whether it is still within a
//! fixed window. `note` self-prunes expired entries, so — unlike a raw
//! `HashMap<K, Instant>` whose bounded-ness relies on every caller remembering
//! to prune — the map can never outgrow the keys touched within one window. Two
//! instances tame the membership amplifier: the re-link throttle and the
//! `PeerInfo`-reflood throttle (see `habilis-network`'s `EventLoopState`).

use std::collections::HashMap;
use std::marker::PhantomData;
use std::time::Duration;

use crate::clock::Instant;
use crate::moment::Moment;
use crate::table::Table;

/// A set of keys each "on cooldown" until `window` after its last [`note`].
///
/// [`note`]: Cooldown::note
///
/// # Examples
///
/// A key that was noted stays on cooldown for the whole window.
///
/// ```
/// use std::time::{Duration, Instant};
///
/// use habilis_network_util::cooldown::Cooldown;
///
/// let mut cooldown: Cooldown<&str> = Cooldown::new(Duration::from_secs(5));
/// let now = Instant::now();
/// cooldown.note("peer", now);
/// assert!(cooldown.on_cooldown(&"peer", now));
/// ```
#[derive(Debug, Clone)]
pub struct Cooldown<Key, Time = Instant, Map = HashMap<Key, Time>> {
    seen: Map,
    window: Duration,
    kinds: PhantomData<(Key, Time)>,
}

impl<Key, Time, Map> Cooldown<Key, Time, Map>
where
    Key: Clone,
    Time: Moment,
    Map: Table<Key, Time> + Default,
{
    /// A throttle with the given cooldown `window`.
    #[must_use]
    pub fn new(window: Duration) -> Self {
        Self {
            seen: Map::default(),
            window,
            kinds: PhantomData,
        }
    }

    /// `true` if `key` was [`note`]d within the last `window` of `now`, so the
    /// caller should skip the throttled action.
    ///
    /// [`note`]: Cooldown::note
    pub fn on_cooldown(&self, key: &Key, now: Time) -> bool {
        self.seen
            .get(key)
            .is_some_and(|at| now.since(*at) < self.window)
    }

    /// Record `key` at `now`, dropping expired entries first so the map stays
    /// bounded by the keys seen within the active window.
    pub fn note(&mut self, key: Key, now: Time) {
        let window = self.window;
        self.seen.retain(|_, at| now.since(*at) < window);
        self.seen.insert(key, now);
    }

    /// Drop every entry. The starvation watchdog resets both per-peer
    /// throttles before re-announcing, so a recovery is never muted by a
    /// cooldown noted moments before the mesh died.
    pub fn clear(&mut self) {
        self.seen.clear();
    }

    /// Drop `key`'s entry, so the next check is not throttled. `true` if one
    /// was live.
    ///
    /// For the case where the throttled thing has since *succeeded*, and
    /// holding the peer off for the rest of the window would be wrong: a dial
    /// that finally connected, a peer that left gracefully and may rejoin.
    pub fn forget(&mut self, key: &Key) -> bool {
        self.seen.remove(key).is_some()
    }

    /// Live entry count — for the state's bounded-ness assertions.
    #[cfg(any(test, kani, feature = "test-fixtures"))]
    #[must_use]
    pub fn len(&self) -> usize {
        self.seen.len()
    }

    /// Whether no entries are live.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use crate::clock::Instant;
    use std::time::Duration;

    use super::Cooldown;

    const WINDOW: Duration = Duration::from_secs(10);

    #[test]
    fn note_then_on_cooldown_within_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut cooldown: Cooldown<u8> = Cooldown::new(WINDOW);
        let start = Instant::now();
        assert!(
            !cooldown.on_cooldown(&1, start),
            "unseen key is never on cooldown"
        );
        cooldown.note(1, start);
        assert!(
            cooldown.on_cooldown(&1, start),
            "a noted key is on cooldown within the window"
        );
        // Past the window the key is free again (no permanent lockout).
        assert!(
            !cooldown.on_cooldown(&1, start + WINDOW + Duration::from_secs(1)),
            "a noted key is off cooldown after the window"
        );
    }

    #[test]
    fn clear_drops_every_active_cooldown() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut cooldown: Cooldown<u8> = Cooldown::new(WINDOW);
        let start = Instant::now();
        cooldown.note(1, start);
        cooldown.note(2, start);
        assert!(
            cooldown.on_cooldown(&1, start),
            "a noted key is on cooldown before the clear"
        );
        cooldown.clear();
        // A starvation recovery must be able to re-announce immediately.
        assert!(
            !cooldown.on_cooldown(&1, start),
            "a clear drops the cooldown of the key"
        );
        assert!(
            !cooldown.on_cooldown(&2, start),
            "a clear drops every cooldown"
        );
    }

    #[test]
    fn is_per_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut cooldown: Cooldown<u8> = Cooldown::new(WINDOW);
        let start = Instant::now();
        cooldown.note(1, start);
        assert!(
            cooldown.on_cooldown(&1, start),
            "one key's cooldown does not hold another key"
        );
        assert!(
            !cooldown.on_cooldown(&2, start),
            "one key's cooldown never gates another"
        );
    }

    #[test]
    fn note_self_prunes_expired_entries() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut cooldown: Cooldown<u8> = Cooldown::new(WINDOW);
        let start = Instant::now();
        // Many distinct keys spread across more than a full window: each `note`
        // drops entries older than the window, so the map never accumulates all.
        for seed in 0..50u8 {
            cooldown.note(seed, start + Duration::from_secs(u64::from(seed)));
        }
        assert!(
            cooldown.len()
                <= usize::try_from(WINDOW.as_secs())
                    .expect("the test window is a few seconds, which fits in usize")
                    + 1,
            "expired entries pruned: {}",
            cooldown.len()
        );
    }

    #[test]
    fn a_clock_that_reads_earlier_than_the_note_neither_panics_nor_throttles_forever() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut cooldown: Cooldown<u8> = Cooldown::new(WINDOW);
        let earlier = Instant::now();
        cooldown.note(1, earlier + WINDOW);

        assert!(
            cooldown.on_cooldown(&1, earlier),
            "a reading before the note is a zero span, so the key is on cooldown"
        );
        cooldown.note(2, earlier);
        assert_eq!(
            cooldown.len(),
            2,
            "a reading before the note prunes nothing and does not panic"
        );
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod boundary_tests {
    use std::time::Duration;

    use super::Cooldown;
    use crate::clock::Instant;

    const WINDOW: Duration = Duration::from_secs(10);

    /// A key is on cooldown for less than the window, and off it at exactly the window; a note drops the entries that are at exactly
    /// the window, and the table says whether it holds any.
    #[test]
    fn the_window_ends_at_exactly_its_length() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut cooldown: Cooldown<u8> = Cooldown::new(WINDOW);
        assert!(cooldown.is_empty(), "a new throttle is empty");
        cooldown.note(1, start);
        assert!(!cooldown.is_empty(), "a throttle with a key is not empty");
        assert!(
            cooldown.on_cooldown(&1, start + Duration::from_millis(9_999)),
            "a key is on cooldown just inside the window"
        );
        assert!(
            !cooldown.on_cooldown(&1, start + WINDOW),
            "a key is off cooldown at exactly the window"
        );
        cooldown.note(2, start + WINDOW);
        assert_eq!(
            cooldown.len(),
            1,
            "the key at exactly the window was dropped"
        );
    }
}
