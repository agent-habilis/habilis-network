//! Kani proofs of the backoff ladder of the transport, for every step and every longest step.

use std::time::Duration;

use crate::transport::backoff_ladder::Ladder;

/// A span in whole milliseconds, up to 2^20, or the largest span there is.
fn span() -> Duration {
    if kani::any() {
        Duration::MAX
    } else {
        Duration::from_millis(kani::any_where(|ms: &u64| *ms < 1 << 20))
    }
}

/// A step never passes the longest, never overflows, and never shrinks while it is under the longest: the wait of
/// a peer that keeps refusing grows to the longest and stays there.
#[kani::proof]
fn a_step_grows_to_the_longest_step_and_stays_there() {
    let step = span();
    let longest = span();

    let next = Ladder::new(longest).doubled(step);

    assert!(next <= longest, "a step never passes the longest");
    if step <= longest {
        assert!(next >= step, "a step under the longest never shrinks");
    }
    if step >= longest {
        assert_eq!(next, longest, "a step at the longest stays there");
    }
    kani::cover!(step < longest && next > step, "a step that grows");
    kani::cover!(step == Duration::MAX, "the largest step does not overflow");
}

/// A record is forgotten exactly when its wait ended the longest step ago or more, so the boundary is one: a
/// quiet of the longest step starts the peer again.
#[kani::proof]
fn a_record_is_forgotten_exactly_after_a_quiet_of_the_longest_step() {
    let quiet = span();
    let longest = span();

    let forgotten = Ladder::new(longest).is_forgotten(quiet);

    assert_eq!(
        forgotten,
        quiet >= longest,
        "the boundary is the longest step"
    );
    kani::cover!(forgotten, "a record that is forgotten");
    kani::cover!(!forgotten, "a record that is kept");
}
