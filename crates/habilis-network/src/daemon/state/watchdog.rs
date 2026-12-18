//! When the starvation watchdog may run a recovery.

use std::time::Duration;

/// The longest back-off of the watchdog, as a power of two of the threshold: trips beyond this share it.
const MAX_BACKOFF_DOUBLINGS: u32 = 3;

/// Whether a recovery is due: nothing came in for more than `threshold` (`silence`), and the last recovery, if
/// any, was longer ago than the threshold doubled once per trip, up to eight times. A node that is the last
/// survivor of its mesh retries sparsely, with no overflow for any count of trips.
pub(crate) fn due(
    silence: Duration,
    since_recovery: Option<Duration>,
    trips: u32,
    threshold: Duration,
) -> bool {
    let backoff = threshold.saturating_mul(1 << trips.min(MAX_BACKOFF_DOUBLINGS));
    silence > threshold && since_recovery.is_none_or(|ago| ago > backoff)
}

#[cfg(kani)]
mod proofs;
