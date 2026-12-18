//! Kani proofs of the wait between two asks of one session.

use crate::daemon::state::proof_exchange::{self, FIRST_RETRY_WAIT, RETRIES, SLOW_RETRY_WAIT};

/// The wait after an ask never falls as the asks go on, starts at the first wait, doubles for each of the fast
/// retries, and then stays at the slow wait: a session that never answers is asked ever less often, never more.
#[kani::proof]
fn the_wait_between_two_asks_never_falls_and_ends_at_the_slow_wait() {
    let tries: u8 = kani::any();
    let later: u8 = kani::any();
    kani::assume(tries <= later);

    let wait = proof_exchange::retry_wait(tries);
    let after = proof_exchange::retry_wait(later);

    assert!(wait <= after, "the wait never falls as the tries go on");
    assert!(
        wait >= FIRST_RETRY_WAIT,
        "no wait is shorter than the first"
    );
    if tries < RETRIES - 1 {
        assert_eq!(
            proof_exchange::retry_wait(tries + 1),
            wait * 2,
            "each fast retry waits twice as long as the one before"
        );
    }
    if tries >= RETRIES {
        assert_eq!(
            wait, SLOW_RETRY_WAIT,
            "after the fast retries the wait is the slow one"
        );
    } else {
        assert!(
            wait < SLOW_RETRY_WAIT,
            "a fast retry waits less than the slow wait"
        );
    }
    kani::cover!(tries == 0, "the first ask is reachable");
    kani::cover!(
        tries < RETRIES && later >= RETRIES,
        "the end of the fast retries is reachable"
    );
}
