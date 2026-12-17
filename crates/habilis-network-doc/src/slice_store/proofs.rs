//! Kani proofs of the winner rule, the write bucket, the gone set and the version of a slice.

use std::collections::VecDeque;
use std::time::Duration;

use crate::slice_store::{self, Asked, Judged, Restamp};
use habilis_network_util::consts::MAX_MESSAGE_SIZE;

/// The winner rule on one frame: a higher version takes the slice and spends a token, a lower one is
/// stale, and a tie goes to the lower hash without a token, the same frame being a duplicate and the
/// higher hash a conflict. A store with no slice takes any frame.
#[kani::proof]
fn the_winner_rule_orders_by_version_then_by_the_lower_hash() {
    let held_version: u64 = kani::any();
    let held_hash: u8 = kani::any();
    let version: u64 = kani::any();
    let hash: u8 = kani::any();

    let judged = slice_store::judge(Some((held_version, held_hash)), (version, hash));

    if version > held_version {
        assert_eq!(
            judged,
            Judged::Take { is_new: true },
            "a higher version takes"
        );
    } else if version < held_version {
        assert_eq!(judged, Judged::Stale, "a lower version is stale");
    } else if hash == held_hash {
        assert_eq!(judged, Judged::Duplicate, "the same frame is a duplicate");
    } else if hash < held_hash {
        assert_eq!(
            judged,
            Judged::Take { is_new: false },
            "a tie goes to the lower hash"
        );
    } else {
        assert_eq!(judged, Judged::Conflict, "the higher hash loses a tie");
    }
    assert_eq!(
        slice_store::judge(None, (version, hash)),
        Judged::Take { is_new: true },
        "an empty slot takes any frame"
    );
    kani::cover!(judged == Judged::Conflict, "a conflict is reachable");
    kani::cover!(
        judged == Judged::Take { is_new: false },
        "a tie won by the lower hash is reachable"
    );
    kani::cover!(judged == Judged::Duplicate, "a duplicate is reachable");
}

/// Plays `frames` into an empty slot in `order` and returns the slice that is held at the end.
fn play(frames: [(u64, u8); 3], order: [usize; 3]) -> Option<(u64, u8)> {
    let mut held: Option<(u64, u8)> = None;
    for at in order {
        if let Judged::Take { .. } = slice_store::judge(held, frames[at]) {
            held = Some(frames[at]);
        }
    }
    held
}

/// Three frames of one key give the same slice in every order: the one with the highest version and,
/// among those, the lowest hash. Every member that sees the same frames keeps the same slice, so the
/// digest round converges.
#[kani::proof]
#[kani::unwind(9)]
fn three_frames_give_the_same_slice_in_every_order() {
    let frames: [(u64, u8); 3] = [
        (
            kani::any_where(|version: &u64| *version <= 2),
            kani::any_where(|hash: &u8| *hash <= 2),
        ),
        (
            kani::any_where(|version: &u64| *version <= 2),
            kani::any_where(|hash: &u8| *hash <= 2),
        ),
        (
            kani::any_where(|version: &u64| *version <= 2),
            kani::any_where(|hash: &u8| *hash <= 2),
        ),
    ];
    let order: [usize; 3] = [kani::any(), kani::any(), kani::any()];
    kani::assume(order[0] < 3 && order[1] < 3 && order[2] < 3);
    kani::assume(order[0] != order[1] && order[1] != order[2] && order[0] != order[2]);

    let held = play(frames, order);

    let best = frames
        .iter()
        .copied()
        .min_by_key(|(version, hash)| (u64::MAX - *version, *hash));
    assert_eq!(
        held, best,
        "the slice is the highest version, then the lowest hash"
    );
    kani::cover!(
        frames[0].0 == frames[1].0 && frames[0].1 != frames[1].1,
        "a tie of versions is reachable"
    );
    kani::cover!(
        order[0] == 2 && order[1] == 1 && order[2] == 0,
        "a reversed order is reachable"
    );
}

/// A bucket never earns more than its burst, and one that cannot hold a token earns none: a burst of
/// zero refuses every write.
#[kani::proof]
fn a_bucket_earns_no_more_than_its_burst() {
    let earned: u128 = kani::any();
    let burst: u32 = kani::any();
    let tokens: u32 = kani::any_where(|tokens: &u32| *tokens <= burst);

    let add = slice_store::tokens_added(earned, burst);
    let after = tokens.saturating_add(add).min(burst);

    assert!(add <= burst, "the earned tokens are within the burst");
    assert!(after <= burst, "the bucket holds at most its burst");
    if burst == 0 {
        assert_eq!(after, 0, "a burst of zero leaves no token to take");
    }
    assert_eq!(
        u128::from(add),
        earned.min(u128::from(burst)),
        "the bucket earns the intervals that passed, up to its burst"
    );
    kani::cover!(
        u128::from(burst) < earned,
        "a long wait is capped by the burst"
    );
    kani::cover!(add > 0 && add < burst, "a part of a burst is earned");
}

/// The gone set holds at most `cap` keys, each once, and the newest key last whenever the set can
/// hold one: a cap of zero keeps nothing, and the oldest key is the one that goes. The set starts
/// with two keys, whatever the cap, as a set whose cap was lowered would.
#[kani::proof]
#[kani::unwind(6)]
fn the_gone_set_holds_each_key_once_within_its_cap() {
    let cap: usize = kani::any_where(|cap: &usize| *cap <= 3);
    let key: u8 = kani::any_where(|key: &u8| *key < 4);
    let mut gone: VecDeque<(u8, u8)> = VecDeque::new();
    gone.push_back((0, 0));
    gone.push_back((1, 1));

    slice_store::keep_in(&mut gone, key, 9, cap);

    assert!(gone.len() <= cap, "the gone set is within its cap");
    assert_eq!(
        gone.back().copied(),
        (cap > 0).then_some((key, 9)),
        "the newest key is last"
    );
    let entries_of_key = gone.iter().filter(|(held, _)| *held == key).count();
    assert!(entries_of_key <= 1, "a key takes one entry");
    if cap == 2 && key > 1 {
        assert_eq!(gone.front().copied(), Some((1, 1)), "the oldest key went");
    }
    kani::cover!(
        cap == 2 && key > 1,
        "an eviction of the oldest is reachable"
    );
    kani::cover!(
        cap >= 2 && key == 0,
        "a key that is moved to the end is reachable"
    );
    kani::cover!(cap == 0, "a cap of zero is reachable");
}

/// The next version of a slice is its version plus one, the first for no slice, and none past the last
/// version, where it would wrap.
#[kani::proof]
fn the_next_version_never_wraps() {
    let current: Option<u64> = if kani::any() { Some(kani::any()) } else { None };

    let next = slice_store::next_version(current);

    match current {
        None => assert_eq!(next, Some(1), "the first write is version one"),
        Some(u64::MAX) => assert_eq!(next, None, "the last version has no next one"),
        Some(version) => assert_eq!(next, Some(version + 1), "the next version is one more"),
    }
    kani::cover!(next.is_none(), "the last version is reachable");
}

/// A digest page holds at least one row, and when it holds more than the one that is owed, its rows
/// and its overhead fit one message.
#[kani::proof]
fn a_page_has_a_row_and_fits_one_message() {
    let overhead: usize = kani::any();

    let rows = slice_store::rows_for(overhead);

    assert!(rows >= 1, "a digest always has a page row");
    if rows > 1 {
        assert!(
            rows * slice_store::PAGE_ROW + overhead <= MAX_MESSAGE_SIZE,
            "the rows and the overhead fit one message"
        );
    }
    kani::cover!(rows > 1, "a page of many rows is reachable");
    kani::cover!(rows == 1, "a page of the one owed row is reachable");
}

/// One take from a bucket, at the nanosecond: the tokens stay within the burst, a burst of zero grants
/// nothing, a wait of less than an interval earns nothing, the refill instant moves forward by whole
/// intervals and never past the instant of the take (so no write is refused that came at the rate of the
/// interval), and a token that is granted leaves one less.
#[kani::proof]
fn a_take_keeps_the_bucket_within_its_burst_and_the_clock_behind_the_take() {
    let burst: u32 = kani::any_where(|burst: &u32| *burst <= 4);
    let tokens: u32 = kani::any_where(|tokens: &u32| *tokens <= burst);
    let elapsed_nanos: u64 = kani::any_where(|nanos: &u64| *nanos <= 1 << 12);
    let interval_nanos: u64 = kani::any_where(|nanos: &u64| *nanos >= 1 && *nanos <= 1 << 8);
    let elapsed = Duration::from_nanos(elapsed_nanos);
    let interval = Duration::from_nanos(interval_nanos);

    let spent = slice_store::spend_token(tokens, elapsed, interval, burst);

    assert!(spent.tokens <= burst, "the bucket holds at most its burst");
    if burst == 0 {
        assert!(!spent.granted, "a burst of zero grants nothing");
    }
    if tokens == 0 && elapsed < interval {
        assert!(!spent.granted, "no token is earned inside one interval");
    }
    if tokens == 0 && elapsed >= interval && burst >= 1 {
        assert!(
            spent.granted,
            "a write that comes after one interval is granted"
        );
    }
    if let Restamp::Advance(by) = spent.restamp {
        assert!(
            by <= elapsed,
            "the refill instant never passes the instant of the take"
        );
    }
    kani::cover!(spent.granted, "a granted take is reachable");
    kani::cover!(!spent.granted && burst > 0, "a refused take is reachable");
    kani::cover!(
        matches!(spent.restamp, Restamp::Advance(by) if by > Duration::ZERO),
        "a kept part of an interval is reachable"
    );
    kani::cover!(
        spent.restamp == Restamp::Now,
        "a full bucket restamps at the take"
    );
}

/// A small set of keys, in place of the hash set, for the proof.
struct SmallSet {
    held: [Option<u8>; 4],
}

impl Asked<u8> for SmallSet {
    fn first_time(&mut self, name: u8) -> bool {
        if self.held.iter().any(|held| *held == Some(name)) {
            return false;
        }
        if let Some(place) = self.held.iter_mut().find(|held| held.is_none()) {
            *place = Some(name);
        }
        true
    }
}

/// A pull of three keys is answered with the first `limit` distinct keys that it names, in the order
/// that it names them: no key twice, no more than `limit`, as many as there are distinct keys up to the
/// limit, and a key that is named again does not take a place of the page.
#[kani::proof]
#[kani::unwind(6)]
fn a_pull_is_answered_with_the_first_distinct_keys_up_to_the_limit() {
    let keys: [u8; 3] = [
        kani::any_where(|key: &u8| *key < 3),
        kani::any_where(|key: &u8| *key < 3),
        kani::any_where(|key: &u8| *key < 3),
    ];
    let limit: usize = kani::any_where(|limit: &usize| *limit <= 3);
    let set = SmallSet { held: [None; 4] };
    let mut answered = [0u8; 3];
    let mut count = 0;

    for key in slice_store::first_distinct(&keys, set, limit) {
        answered[count] = key;
        count += 1;
    }

    let distinct =
        1 + usize::from(keys[1] != keys[0]) + usize::from(keys[2] != keys[0] && keys[2] != keys[1]);
    assert_eq!(
        count,
        distinct.min(limit),
        "as many as there are distinct keys, up to the limit"
    );
    if count >= 1 {
        assert_eq!(answered[0], keys[0], "the first key leads the answer");
    }
    if count >= 2 {
        assert!(answered[1] != answered[0], "no key twice");
        let second = if keys[1] != keys[0] { keys[1] } else { keys[2] };
        assert_eq!(
            answered[1], second,
            "the second is the next key that is new"
        );
    }
    if count == 3 {
        assert!(
            answered[2] != answered[0] && answered[2] != answered[1],
            "no key twice"
        );
    }
    kani::cover!(keys[0] == keys[1], "a key named twice is reachable");
    kani::cover!(
        count == limit && limit > 0 && distinct > limit,
        "a pull cut at the limit is reachable"
    );
    kani::cover!(
        count == 3,
        "a full answer of three distinct keys is reachable"
    );
}

/// The answer to a pull holds what the store has of the first `limit` distinct keys asked: at most one
/// page, never a frame twice, never a frame of a key that the store does not hold, and the frames of
/// the held keys among the asked ones come in the order that they were asked.
#[kani::proof]
#[kani::unwind(6)]
fn a_pull_is_answered_with_at_most_a_page_of_held_distinct_keys() {
    let keys: [u8; 3] = [
        kani::any_where(|key: &u8| *key < 3),
        kani::any_where(|key: &u8| *key < 3),
        kani::any_where(|key: &u8| *key < 3),
    ];
    let limit: usize = kani::any_where(|limit: &usize| *limit <= 3);
    let holds_odd: bool = kani::any();
    let set = SmallSet { held: [None; 4] };
    let mut answered = [0u8; 3];
    let mut count = 0;

    for frame in slice_store::served(&keys, set, limit, |key| {
        (u8::from(holds_odd) == key % 2).then_some(key)
    }) {
        answered[count] = frame;
        count += 1;
    }

    assert!(count <= limit, "no more than one page");
    for at in 0..count {
        assert_eq!(
            u8::from(holds_odd),
            answered[at] % 2,
            "only a key that the store holds"
        );
        for before in 0..at {
            assert!(answered[before] != answered[at], "no frame twice");
        }
    }
    kani::cover!(
        count == 0 && limit > 0,
        "a pull of keys that are not held is reachable"
    );
    kani::cover!(count >= 2, "an answer of two frames is reachable");
    kani::cover!(
        count < limit && limit > 0 && count > 0,
        "an answer cut short by a key that is not held is reachable"
    );
}
