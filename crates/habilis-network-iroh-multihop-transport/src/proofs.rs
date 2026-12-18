//! Kani proofs of the sequence number of a link-vector.

/// The next sequence number is above the last one, unless the last one is the largest: then it stays there. It is never
/// below the wall clock either, so a restart that lost `last` still moves forward.
#[kani::proof]
fn the_next_seq_rises_above_the_last_unless_it_is_the_largest() {
    let now: u64 = kani::any();
    let last: u64 = kani::any();

    let next = crate::next_seq(now, last);

    if last == u64::MAX {
        assert_eq!(next, u64::MAX, "the largest value stays, and nothing wraps");
    } else {
        assert!(
            next > last,
            "the next sequence number is above the last one"
        );
    }
    assert!(
        next >= now,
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
    kani::cover!(last == u64::MAX, "the largest number");
}
