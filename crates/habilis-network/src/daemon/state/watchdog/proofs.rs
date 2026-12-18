//! Kani proofs of the starvation watchdog, for every silence, recovery and count of trips.

use std::time::Duration;

use crate::daemon::state::watchdog;

/// A span of up to 2^10 ms: small, so the doubling stays cheap, and the rule compares spans.
fn span() -> Duration {
    Duration::from_millis(kani::any_where(|ms: &u64| *ms < 1 << 10))
}

/// What the rule says, without its expression: a recovery is due only after more than the threshold of silence; a
/// repeat is due only when the last recovery is more than the threshold ago; the first one is due as soon as the silence
/// passes the threshold; and a repeat that is more than eight thresholds ago is due after enough silence, for any count
/// of trips, up to `u32::MAX`, with no overflow.
#[kani::proof]
fn a_recovery_is_due_only_after_the_silence_and_the_backoff_of_its_trips() {
    let silence = span();
    let since_recovery: Option<Duration> = if kani::any() { Some(span()) } else { None };
    let trips: u32 = kani::any();
    let threshold = span();

    let due = watchdog::due(silence, since_recovery, trips, threshold);

    if due {
        assert!(
            silence > threshold,
            "a recovery needs more than the threshold of silence"
        );
        if let Some(ago) = since_recovery {
            assert!(
                ago > threshold,
                "a repeat needs the last recovery to be more than the threshold ago"
            );
        }
    }
    if silence > threshold && since_recovery.is_none() {
        assert!(due, "the first recovery is due after the silence");
    }
    if let Some(ago) = since_recovery
        && silence > threshold
        && ago > threshold.saturating_mul(8)
    {
        assert!(
            due,
            "a repeat more than eight thresholds after the last recovery is due, whatever the trips"
        );
    }
    kani::cover!(due && since_recovery.is_some(), "a repeated recovery");
    kani::cover!(
        !due && silence > threshold,
        "a recovery held back by the backoff"
    );
    kani::cover!(
        trips == u32::MAX && due && since_recovery.is_some(),
        "a repeat after the most trips there are"
    );
}
