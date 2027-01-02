//! The slices that wait for their author to join the roster.
//!
//! A slice from a key outside the roster is not applied. It waits here, one frame per key, until
//! the key joins or returns. The set is bounded in count and in time, so a flood of fresh keys
//! cannot grow it without limit.

use std::collections::HashMap;
use std::hash::Hash;
use std::marker::PhantomData;
use std::time::Duration;

use habilis_network_protocol::AuthorKey;
use habilis_network_protocol::messages::Verified;
use habilis_network_util::clock::Instant;
use habilis_network_util::moment::Moment;
use habilis_network_util::table::Table;

/// One signed frame per author, held until its author is in the roster.
///
/// The set is the same code on the node (`AuthorKey`, `Verified`, `Instant`, a `HashMap`) and in a proof (a small
/// key, a small frame, a count of seconds, an array table).
#[derive(Debug)]
pub(crate) struct PendingSlices<Key, Frame, Time, Map> {
    held: Map,
    /// The number that the next new key takes: a key that arrived first has the lower number.
    next_arrival: u64,
    cap: usize,
    ttl: Duration,
    frames: PhantomData<(Key, Frame, Time)>,
}

/// The set of the node: keyed by author, holding verified frames, on the portable clock and a `HashMap`.
pub(crate) type NodePending =
    PendingSlices<AuthorKey, Verified, Instant, HashMap<AuthorKey, Waiting<Verified, Instant>>>;

/// A frame that waits, with the version it carries and the time that its wait started.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Waiting<Frame, Time> {
    frame: Frame,
    version: u64,
    since: Time,
    /// The place of the key in the order of first arrival. A replace keeps it.
    arrival: u64,
}

/// What [`PendingSlices::hold`] did with a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Held {
    /// The frame was not held: its version is not newer than the held one, or the set has no place.
    Refused,
    /// The frame replaced an older version of its key, which keeps its place in the order.
    Replaced,
    /// The frame is the first of its key. `evicted` is whether a key lost its place to it.
    New {
        /// A key that waited was dropped to make room.
        evicted: bool,
    },
}

impl<Key, Frame, Time, Map> PendingSlices<Key, Frame, Time, Map>
where
    Key: Copy + Eq + Hash,
    Frame: Clone,
    Time: Moment,
    Map: Table<Key, Waiting<Frame, Time>> + Default,
{
    /// Makes an empty set that holds at most `cap` keys, each for at most `ttl`.
    #[must_use]
    pub(crate) fn new(cap: usize, ttl: Duration) -> Self {
        Self {
            held: Map::default(),
            next_arrival: 0,
            cap,
            ttl,
            frames: PhantomData,
        }
    }

    /// Holds `frame` of `key` at `version` unless a version at least as new is already held.
    ///
    /// A full set drops the keys that waited for the TTL first. If it is still full, it evicts the
    /// key that arrived first. A newer version restarts the wait of its key
    /// but not its place in the order, so the cap bounds the number of keys, not how long each one
    /// waits. Says `Refused` for a version that is not newer than the held one, or for a set whose
    /// cap is zero.
    pub(crate) fn hold(&mut self, key: Key, frame: &Frame, version: u64, now: Time) -> Held {
        if let Some(waiting) = self.held.get_mut(&key) {
            if version <= waiting.version {
                return Held::Refused;
            }
            *waiting = Waiting {
                frame: frame.clone(),
                version,
                since: now,
                arrival: waiting.arrival,
            };
            return Held::Replaced;
        }
        self.expire(now);
        let evicted = self.held.len() >= self.cap;
        if evicted {
            // A set with no place (a cap of zero) has no key to evict, and holds nothing.
            let Some(oldest) = self
                .held
                .iter()
                .min_by_key(|(_, waiting)| waiting.arrival)
                .map(|(oldest_key, _)| *oldest_key)
            else {
                return Held::Refused;
            };
            self.held.remove(&oldest);
        }
        self.held.insert(
            key,
            Waiting {
                frame: frame.clone(),
                version,
                since: now,
                arrival: self.next_arrival,
            },
        );
        self.next_arrival = self.next_arrival.saturating_add(1);
        Held::New { evicted }
    }

    /// Removes and returns the held frame of `key`.
    pub(crate) fn take(&mut self, key: &Key) -> Option<Frame> {
        self.held.remove(key).map(|waiting| waiting.frame)
    }

    /// Drops every key that has waited for the TTL or longer at `now`.
    pub(crate) fn expire(&mut self, now: Time) {
        let ttl = self.ttl;
        self.held
            .retain(|_, waiting| now.since(waiting.since) < ttl);
    }
}

#[cfg(test)]
impl NodePending {
    /// Returns the version held for `key`, or `None` when no frame of it waits.
    pub(crate) fn held_version(&self, key: &AuthorKey) -> Option<u64> {
        self.held.get(key).map(|waiting| waiting.version)
    }

    /// Returns the number of keys that wait.
    fn len(&self) -> usize {
        Table::len(&self.held)
    }

    /// Returns `true` when no key waits.
    fn is_empty(&self) -> bool {
        Table::is_empty(&self.held)
    }
}

#[cfg(test)]
mod tests {
    use super::{Held, NodePending};
    use habilis_network_protocol::messages::Verified;
    use habilis_network_protocol::{AuthorKey, Channel, MeshId, Message, MessageBody, Nickname};
    use habilis_network_util::clock::Instant;
    use serde_json::json;
    use std::time::Duration;

    fn key(byte: u8) -> AuthorKey {
        AuthorKey::from([byte; 32])
    }

    /// A signed meta frame of `key` whose body holds `version`.
    fn frame(key: AuthorKey, version: u64) -> Verified {
        let body = json!({"version": version, "value": {}}).to_string();
        Verified::fixture_unchecked(
            Message::new_channel_event(
                &MeshId::from("test"),
                &Nickname::from("peer"),
                MessageBody::from(body.as_str()),
                Channel::Meta,
            ),
            key,
        )
    }

    /// Whether a hold kept the frame.
    fn kept(outcome: Held) -> bool {
        outcome != Held::Refused
    }

    fn pending() -> NodePending {
        NodePending::new(1024, Duration::from_secs(90))
    }

    #[test]
    fn a_newer_version_replaces_the_held_one() {
        let mut held = pending();
        let t0 = Instant::now();
        assert!(
            kept(held.hold(key(1), &frame(key(1), 1), 1, t0)),
            "a first frame is held"
        );
        assert!(
            kept(held.hold(key(1), &frame(key(1), 2), 2, t0)),
            "a newer version is held"
        );
        assert_eq!(
            held.held_version(&key(1)),
            Some(2),
            "the held version is the newer one"
        );
        assert_eq!(held.len(), 1, "one key is held after a replacement");
    }

    #[test]
    fn an_older_or_equal_version_is_not_held() {
        let mut held = pending();
        let t0 = Instant::now();
        assert!(
            kept(held.hold(key(1), &frame(key(1), 5), 5, t0)),
            "the first version is held"
        );
        assert!(
            !kept(held.hold(key(1), &frame(key(1), 4), 4, t0)),
            "an older version is refused"
        );
        assert!(
            !kept(held.hold(key(1), &frame(key(1), 5), 5, t0)),
            "an equal version is refused"
        );
        assert_eq!(
            held.held_version(&key(1)),
            Some(5),
            "the held version stays at the first one"
        );
    }

    #[test]
    fn a_full_set_evicts_the_oldest_arrival_and_keeps_the_new_one() {
        let mut held = NodePending::new(2, Duration::from_secs(90));
        let t0 = Instant::now();
        assert!(
            kept(held.hold(key(1), &frame(key(1), 1), 1, t0)),
            "the first key is held"
        );
        assert!(
            kept(held.hold(key(2), &frame(key(2), 1), 1, t0)),
            "the second key is held"
        );
        assert!(
            kept(held.hold(key(3), &frame(key(3), 1), 1, t0)),
            "the third key is held"
        );
        assert_eq!(
            held.held_version(&key(1)),
            None,
            "the oldest key is evicted"
        );
        assert_eq!(held.held_version(&key(2)), Some(1), "the second key stays");
        assert_eq!(
            held.held_version(&key(3)),
            Some(1),
            "the newest key is held"
        );
    }

    /// A key that is replaced keeps the place of its first arrival, and its wait restarts. A full set
    /// must drop the keys that waited too long before it evicts one, or it throws away a fresh slice
    /// while an expired key holds a place: A arrives, B arrives a second later, A is replaced at 80 s,
    /// and C arrives at 92 s, when B has expired and A has not.
    #[test]
    fn a_full_set_drops_the_expired_keys_before_it_evicts_a_fresh_one() {
        let mut held = NodePending::new(2, Duration::from_secs(90));
        let t0 = Instant::now();
        assert!(
            kept(held.hold(key(1), &frame(key(1), 1), 1, t0)),
            "A is held"
        );
        assert!(
            kept(held.hold(key(2), &frame(key(2), 1), 1, t0 + Duration::from_secs(1))),
            "B is held"
        );
        assert!(
            kept(held.hold(key(1), &frame(key(1), 2), 2, t0 + Duration::from_secs(80))),
            "A is replaced, and its wait restarts"
        );

        assert!(
            kept(held.hold(key(3), &frame(key(3), 1), 1, t0 + Duration::from_secs(92))),
            "C is held"
        );

        assert_eq!(
            held.held_version(&key(1)),
            Some(2),
            "the fresh slice of A was evicted while the expired B held a place"
        );
        assert_eq!(held.held_version(&key(2)), None, "the expired B is gone");
        assert_eq!(held.held_version(&key(3)), Some(1), "C is held");
    }

    /// The cap bounds the number of keys, whatever the cap: a set with no place holds no key.
    #[test]
    fn a_set_with_a_cap_of_zero_holds_nothing() {
        let mut held = NodePending::new(0, Duration::from_secs(90));
        let t0 = Instant::now();
        let was_kept = kept(held.hold(key(1), &frame(key(1), 1), 1, t0));
        assert!(
            !was_kept && held.is_empty(),
            "a set with a cap of zero held {} key(s)",
            held.len()
        );
    }

    #[test]
    fn an_entry_older_than_the_ttl_expires_and_a_fresh_one_stays() {
        let mut held = pending();
        let t0 = Instant::now();
        assert!(
            kept(held.hold(key(1), &frame(key(1), 1), 1, t0)),
            "the frame is held before its TTL"
        );
        held.expire(t0 + Duration::from_secs(60));
        assert_eq!(
            held.held_version(&key(1)),
            Some(1),
            "the frame is still held inside its TTL"
        );
        held.expire(t0 + Duration::from_secs(91));
        assert_eq!(
            held.held_version(&key(1)),
            None,
            "the frame is gone past its TTL"
        );
        assert!(held.is_empty(), "the set is empty after the TTL");
    }

    #[test]
    fn take_returns_the_held_frame_and_removes_it() {
        let mut held = pending();
        let t0 = Instant::now();
        assert!(
            kept(held.hold(key(1), &frame(key(1), 3), 3, t0)),
            "the frame is held"
        );
        let taken = held.take(&key(1)).expect("the frame is held");
        assert_eq!(
            taken.key(),
            key(1),
            "take returns the key of the held frame"
        );
        assert_eq!(
            held.take(&key(1)).map(|_| ()),
            None,
            "a second take finds nothing"
        );
        assert!(held.is_empty(), "take leaves the set empty");
    }

    /// A key waits for less than the TTL and is gone at exactly the TTL: the wait is a span that ends, not one that is reached.
    #[test]
    fn a_held_key_is_gone_at_exactly_the_ttl() {
        let mut held = pending();
        let t0 = Instant::now();
        assert!(
            kept(held.hold(key(1), &frame(key(1), 1), 1, t0)),
            "the frame is held"
        );
        held.expire(t0 + Duration::from_millis(89_999));
        assert_eq!(
            held.held_version(&key(1)),
            Some(1),
            "a millisecond short of the TTL it stays"
        );
        held.expire(t0 + Duration::from_secs(90));
        assert_eq!(
            held.held_version(&key(1)),
            None,
            "at exactly the TTL it is gone"
        );
    }
}

#[cfg(kani)]
mod proofs;
