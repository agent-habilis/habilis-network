//! Kani proofs of the starvation watchdog, for every silence, recovery and count of trips.

use std::time::Duration;

use crate::daemon::state::watchdog;

/// A span of up to 2^10 ms: small, so the doubling stays cheap, and the rule compares spans.
fn span() -> Duration {
    Duration::from_millis(kani::any_where(|ms: &u64| *ms < 1 << 10))
}

/// A recovery is due only after more than the threshold of silence, and a repeat only after more than the
/// threshold doubled once per trip, up to eight times: a count of trips as large as `u32::MAX` neither
/// overflows nor shortens the wait.
#[kani::proof]
fn a_recovery_is_due_only_after_the_silence_and_the_backoff_of_its_trips() {
    let silence = span();
    let since_recovery: Option<Duration> = if kani::any() { Some(span()) } else { None };
    let trips: u32 = kani::any();
    let threshold = span();

    let due = watchdog::due(silence, since_recovery, trips, threshold);

    let doublings = u32::from(trips.min(3) as u8);
    let backoff = threshold.saturating_mul(1 << doublings);
    if due {
        assert!(
            silence > threshold,
            "a recovery needs more than the threshold of silence"
        );
        assert!(
            since_recovery.is_none_or(|ago| ago > backoff),
            "a repeat needs more than the backoff since the last recovery"
        );
    }
    if silence > threshold && since_recovery.is_none() {
        assert!(due, "the first recovery is due after the silence");
    }
    if trips >= 3 {
        assert!(
            !watchdog::due(silence, Some(threshold.saturating_mul(8)), trips, threshold),
            "the backoff never passes eight thresholds, whatever the trips"
        );
    }
    kani::cover!(due && since_recovery.is_some(), "a repeated recovery");
    kani::cover!(
        !due && silence > threshold,
        "a recovery held back by the backoff"
    );
}
