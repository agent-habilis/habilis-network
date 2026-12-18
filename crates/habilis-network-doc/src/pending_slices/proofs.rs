//! Kani proofs of the pending set, on a small key, a count of seconds and an array table.

use std::time::Duration;

use habilis_network_util::moment::Moment;
use habilis_network_util::table::Table;
use habilis_network_util::table::vec_table::VecTable;

use crate::pending_slices::{Held, PendingSlices, Waiting};

/// A moment of the proofs' clock, in seconds.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Tick(u8);

impl Moment for Tick {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// The TTL of the proofs, in seconds.
const TTL: u8 = 5;

type Pending = PendingSlices<u8, u8, Tick, VecTable<u8, Waiting<u8, Tick>>>;

/// The keys of the proofs.
const KEYS: u8 = 3;

/// The place of `key` in the order of arrival, if it is held.
fn arrival_of(pending: &Pending, key: u8) -> Option<u64> {
    pending.held.get(&key).map(|waiting| waiting.arrival)
}

/// The set holds no more keys than its cap, and each key has its own place in the order of arrival.
fn assert_consistent(pending: &Pending) {
    assert!(
        pending.held.len() <= pending.cap,
        "the set holds more keys than its cap"
    );
    let places = [
        arrival_of(&pending, 0),
        arrival_of(&pending, 1),
        arrival_of(&pending, 2),
    ];
    for place in places {
        assert!(
            place.is_none_or(|arrival| arrival < pending.next_arrival),
            "a key has an arrival that was never given"
        );
    }
    for (first, second) in [(0, 1), (0, 2), (1, 2)] {
        assert!(
            places[first].is_none() || places[first] != places[second],
            "two keys share a place in the order"
        );
    }
}

/// A version of the proofs: the order of two versions is all that a hold reads, so a few of them are every case.
fn bounded_version() -> u64 {
    let version: u64 = kani::any();
    kani::assume(version < 3);
    version
}

/// A full set of two keys, with any versions, any waits and either order of arrival.
fn full_set(now: Tick) -> Pending {
    let mut pending = Pending::new(2, Duration::from_secs(u64::from(TTL)));
    let first_wait: u8 = kani::any();
    let second_wait: u8 = kani::any();
    let first_older: bool = kani::any();
    kani::assume(first_wait <= now.0 && second_wait <= now.0);
    let (first_arrival, second_arrival) = if first_older { (0, 1) } else { (1, 0) };
    pending.held.insert(
        0,
        Waiting {
            frame: 0,
            version: bounded_version(),
            since: Tick(first_wait),
            arrival: first_arrival,
        },
    );
    pending.held.insert(
        1,
        Waiting {
            frame: 1,
            version: bounded_version(),
            since: Tick(second_wait),
            arrival: second_arrival,
        },
    );
    pending.next_arrival = 2;
    pending
}

/// One hold of any key, version and time into a set that is consistent leaves it consistent. A replace keeps its place,
/// and an eviction drops the key that arrived first, and only when no held key had expired.
#[kani::proof]
#[kani::unwind(5)]
fn a_hold_keeps_the_cap_and_one_place_for_each_key_and_a_replace_keeps_its_place() {
    let at: u8 = kani::any();
    kani::assume(at <= 20);
    let mut pending = full_set(Tick(at));
    let key: u8 = kani::any();
    let version: u64 = kani::any();
    let step: u8 = kani::any();
    kani::assume(key < KEYS && step <= 2 * TTL && version < 4);
    let now = Tick(at + step);
    let arrival_before = arrival_of(&pending, key);
    let first_before = arrival_of(&pending, 0);
    let second_before = arrival_of(&pending, 1);
    let old = pending.held.get(&key).copied();
    // The frame of the proofs is its key, so a frame of 9 is no held frame.
    let outcome = pending.hold(key, &9, version, now);
    assert_consistent(&pending);
    if let Some(before) = old {
        let after = pending
            .held
            .get(&key)
            .copied()
            .expect("a held key stays held");
        if version <= before.version {
            assert!(
                outcome == Held::Refused,
                "a version that is not newer than the held one was not refused"
            );
            assert!(
                after.version == before.version
                    && after.since == before.since
                    && after.frame == before.frame,
                "a refused frame changed the held one"
            );
        } else {
            assert!(
                outcome == Held::Replaced,
                "a newer version of a held key did not replace it"
            );
            assert!(
                after.version == version && after.since == now && after.frame == 9,
                "a replace did not take the version, the time and the frame of the new frame"
            );
        }
    } else {
        assert!(
            outcome != Held::Refused && outcome != Held::Replaced,
            "a key that was not held was refused or replaced"
        );
    }
    if outcome == Held::Replaced {
        assert!(
            arrival_of(&pending, key) == arrival_before,
            "a replace moves a key in the order"
        );
    }
    if let Held::New { evicted: true } = outcome {
        for other in 0..KEYS {
            if let Some(waiting) = pending.held.get(&other) {
                assert!(
                    other == key || now.since(waiting.since) < Duration::from_secs(u64::from(TTL)),
                    "a key was evicted while another held key had expired"
                );
            }
        }
        let first_gone = first_before != Some(0) || !pending.held.contains_key(&0);
        let second_gone = second_before != Some(0) || !pending.held.contains_key(&1);
        assert!(
            first_gone && second_gone,
            "the key that arrived first is still held"
        );
    }
    kani::cover!(outcome == Held::Replaced, "a replace");
    kani::cover!(outcome == (Held::New { evicted: true }), "an eviction");
    kani::cover!(
        outcome == (Held::New { evicted: false }),
        "a new key into room that an expiry made"
    );
    kani::cover!(outcome == Held::Refused, "a refused version");
}

/// A key that is taken after the expiry is a key that has waited less than the TTL.
#[kani::proof]
#[kani::unwind(5)]
fn a_key_taken_after_the_expiry_has_waited_less_than_the_ttl() {
    let at: u8 = kani::any();
    let later: u8 = kani::any();
    let key: u8 = kani::any();
    kani::assume(at <= 20 && later <= 20 && key < 2);
    let mut pending = full_set(Tick(at));
    let now = Tick(at + later);
    pending.expire(now);
    assert_consistent(&pending);
    if let Some(waiting) = pending.held.get(&key) {
        assert!(
            now.since(waiting.since) < Duration::from_secs(u64::from(TTL)),
            "a key that waited for the TTL survived the expiry"
        );
    }
    let taken = pending.take(&key);
    assert!(
        !pending.held.contains_key(&key),
        "a taken key is still held"
    );
    kani::cover!(taken.is_some(), "a live key is taken");
    kani::cover!(taken.is_none(), "an expired key is not taken");
}
