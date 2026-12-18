//! Kani proofs of the winner rule, the write bucket, the gone set and the version of a slice.

use std::collections::VecDeque;
use std::time::Duration;

use habilis_network_protocol::js_int::MAX_SAFE_INTEGER;
use habilis_network_util::moment::Moment;

use crate::slice_store::{self, Admit, Asked, Judged, Restamp, Room};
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
        Some(version) if version >= MAX_SAFE_INTEGER => {
            assert_eq!(next, None, "the last version has no next one");
        }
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
    // The page is as long as it can be: one more row would not fit the message, unless the one row owed is all it has.
    if rows > 1 {
        assert!(
            (rows + 1) * slice_store::PAGE_ROW + overhead > MAX_MESSAGE_SIZE,
            "a page holds fewer rows than fit one message"
        );
    }
    kani::cover!(rows > 1, "a page of many rows is reachable");
    kani::cover!(rows == 1, "a page of the one owed row is reachable");
}

/// One take from a bucket, at the nanosecond: the tokens stay within the burst, a burst of zero grants
/// nothing, a wait of less than an interval earns nothing, the refill instant moves forward by whole
/// intervals and never past the instant of the take (so no write is refused that came at the rate of the
/// interval), and a token that is granted leaves one less. A write interval of zero and an `interval * add`
/// that overflows a `Duration` are outside the proof: the interval is from 1 ns to 256 ns and the wait
/// up to 4096 ns, and the bound `by <= elapsed` shows that the product fits whenever the interval is not zero.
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

    // The reference: the first `limit` distinct names in the order that they were asked, each answered if it is held.
    let mut seen_mask = 0_u8;
    let mut asked_names = 0_usize;
    let mut expected = [0_u8; 3];
    let mut expected_count = 0_usize;
    for key in keys {
        if seen_mask & (1 << key) != 0 {
            continue;
        }
        if asked_names == limit {
            break;
        }
        seen_mask |= 1 << key;
        asked_names += 1;
        if u8::from(holds_odd) == key % 2 {
            expected[expected_count] = key;
            expected_count += 1;
        }
    }
    // The reference holds each held name once and no more than the limit, so equality says that the answer is at most a
    // page of held distinct keys, in the order asked.
    assert!(
        count == expected_count && answered == expected,
        "the answer is not the held frames of the first limit distinct names, in the order asked"
    );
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

/// The order of the checks of one frame: a frame that loses the winner rule is never full and never spends a token; a
/// frame of a key that the store holds is never refused as full; only a new key meets the cap; and a token is spent
/// only by a live frame that carries a new write.
#[kani::proof]
fn a_frame_that_loses_spends_nothing_and_only_a_new_key_meets_the_cap() {
    let held_version: u64 = kani::any();
    let held_hash: u8 = kani::any();
    let version: u64 = kani::any();
    let hash: u8 = kani::any();
    let holds_key: bool = kani::any();
    let authors: usize = kani::any();
    let cap: usize = kani::any();
    let live: bool = kani::any();
    let held = if holds_key {
        Some((held_version, held_hash))
    } else {
        None
    };
    let judged = slice_store::judge(held, (version, hash));
    let admit = slice_store::admit(
        judged,
        Room {
            holds_key,
            authors,
            cap,
        },
        live,
    );
    if let Admit::Full = admit {
        assert!(
            !holds_key && authors >= cap,
            "a store refused a frame as full that it had room for"
        );
    }
    if let Admit::Take { token: true } = admit {
        assert!(
            live && judged == (Judged::Take { is_new: true }),
            "a token was spent by a resend or by a tie"
        );
    }
    if let Judged::Take { .. } = judged {
        assert!(
            !holds_key || admit != Admit::Full,
            "the frame of a held key was refused as full"
        );
    } else {
        assert!(
            admit != Admit::Full && admit != (Admit::Take { token: true }),
            "a frame that loses was full or spent a token"
        );
    }
    if judged == (Judged::Take { is_new: true }) && live && (holds_key || authors < cap) {
        assert!(
            admit == (Admit::Take { token: true }),
            "a live new write with room did not take a token"
        );
    }
    if !holds_key && authors >= cap && matches!(judged, Judged::Take { .. }) {
        assert!(
            admit == Admit::Full,
            "a new key at the cap was not refused as full"
        );
    }
    kani::cover!(admit == Admit::Full, "a new key at the cap");
    kani::cover!(admit == (Admit::Take { token: true }), "a live new write");
    kani::cover!(
        admit == (Admit::Take { token: false }) && holds_key,
        "a tie won by the lower hash, or a resend"
    );
    kani::cover!(admit == Admit::Stale, "a stale frame");
}

/// A moment of the proofs' clock, in seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Tick(u8);

impl Moment for Tick {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// The gone set is swept from the front, so a set ordered by the time that its keys were kept has no key at or past the TTL
/// once it is swept, whatever the time and the TTL, and what stays is what was there, in its order, from the first key that
/// is not due: and keeping a key at a time that is not before the newest keeps the set ordered, which is what the sweep needs.
#[kani::proof]
#[kani::unwind(6)]
fn a_swept_gone_set_has_no_key_at_or_past_the_ttl_and_a_kept_key_keeps_the_order() {
    let first: u8 = kani::any();
    let second: u8 = kani::any();
    kani::assume(first <= second);
    let now = Tick(kani::any());
    let ttl_secs: u8 = kani::any();
    let ttl = Duration::from_secs(u64::from(ttl_secs));
    let mut gone: VecDeque<(u8, Tick)> = VecDeque::new();
    gone.push_back((0, Tick(first)));
    gone.push_back((1, Tick(second)));

    slice_store::expire_gone(&mut gone, now, ttl);

    for (_, kept) in &gone {
        assert!(
            now.since(*kept) < ttl,
            "a key at or past the TTL is still in the gone set"
        );
    }
    let due_first = slice_store::is_due(now, Tick(first), ttl);
    let due_second = slice_store::is_due(now, Tick(second), ttl);
    assert!(
        !due_second || gone.is_empty(),
        "the newest key is due, and so is every key before it"
    );
    assert!(
        due_first || gone.len() == 2,
        "nothing is dropped while the oldest key is not due"
    );

    let newest = second.max(now.0);
    slice_store::keep_in(&mut gone, 9, Tick(newest), 4);
    let mut previous: Option<Tick> = None;
    for (_, stamp) in &gone {
        assert!(
            previous.is_none_or(|before| before <= *stamp),
            "the gone set is no longer ordered by the time that its keys were kept"
        );
        previous = Some(*stamp);
    }
    kani::cover!(due_first && !due_second, "a part of the set is dropped");
    kani::cover!(!due_first, "nothing is due");
    kani::cover!(due_second, "every key is due");
}
