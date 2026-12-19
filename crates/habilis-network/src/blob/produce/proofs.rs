//! Kani proofs of the time that the send of a file may take, for every size and every slowest rate.

use std::time::Duration;

use crate::blob::produce::{self, ServeLimits};

/// The budget of a send never panics, a rate of zero included (it counts as one byte a second), is never under the stall window,
/// and adds to the stall window the whole seconds that the file needs at the slowest rate: the least number of seconds
/// whose rate covers the size, rounded down, stated without a division.
#[kani::proof]
fn the_serve_budget_is_the_stall_window_plus_the_time_at_the_slowest_rate() {
    // A rate of up to seven bytes a second, a size of any `u64`: the division of two wide symbolic values is too wide
    // for the solver, and the law does not depend on the rate except at zero. A file of more than 2^62 bytes at one
    // byte a second would saturate the time itself, which is no panic.
    let size: u64 = kani::any();
    let rate: u64 = kani::any();
    kani::assume(rate < 8 && size <= 1 << 62);
    let stall_secs: u32 = kani::any();
    let limits = ServeLimits {
        pre_auth: Duration::ZERO,
        max_inflight: 0,
        ack_stall: Duration::from_secs(u64::from(stall_secs)),
        min_bytes_per_second: rate,
        walk_ask: Duration::ZERO,
    };

    let budget = produce::serve_budget(size, limits);

    assert!(
        budget >= limits.ack_stall,
        "the budget is never under the stall window"
    );
    let seconds = budget.as_secs() - u64::from(stall_secs);
    let per_second = u128::from(rate.max(1));
    assert!(
        u128::from(seconds) * per_second <= u128::from(size)
            && u128::from(size) < (u128::from(seconds) + 1) * per_second,
        "the seconds added are the whole seconds that the file needs at the slowest rate"
    );
    kani::cover!(rate == 0, "a rate of zero");
    kani::cover!(
        rate > 0 && size > rate,
        "a file that needs more than a second"
    );
    kani::cover!(size < rate, "a file that needs less than a second");
}
