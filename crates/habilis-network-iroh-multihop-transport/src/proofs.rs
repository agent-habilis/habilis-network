//! Kani proofs of the sequence number of a link-vector.

use habilis_network_util::js_int;

/// The next sequence number is above the last one, unless the last one is the largest a JSON reader holds exactly: then it stays there. It
/// is never above that largest value, and never below the wall clock unless the clock is past it, so a restart that lost `last` still
/// moves forward.
#[kani::proof]
fn the_next_seq_rises_above_the_last_unless_it_is_the_largest() {
    let now: u64 = kani::any();
    let last: u64 = kani::any();

    let next = crate::next_seq(now, last);

    assert!(
        next <= js_int::MAX_SAFE_INTEGER,
        "no sequence number is past the bound of a JSON integer"
    );
    if last >= js_int::MAX_SAFE_INTEGER {
        assert_eq!(
            next,
            js_int::MAX_SAFE_INTEGER,
            "the largest value stays, and nothing wraps"
        );
    } else {
        assert!(
            next > last,
            "the next sequence number is above the last one"
        );
    }
    assert!(
        next >= now.min(js_int::MAX_SAFE_INTEGER),
        "the sequence number never falls below the clock"
    );
    kani::cover!(
        next > now && last != u64::MAX,
        "a clock that is behind the last number"
    );
    kani::cover!(
        next == now && now > last,
        "a clock that is ahead of the last number"
    );
    kani::cover!(last >= js_int::MAX_SAFE_INTEGER, "the largest number");
}
