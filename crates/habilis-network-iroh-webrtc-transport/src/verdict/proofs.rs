//! Kani proofs of the watchdog's verdict on a connection.

use crate::connection_phase::ConnectionPhase;
use crate::verdict::{self, Verdict};

/// A healthy connection is kept and a dead one removed, whatever the elapsed figure; a disconnected one
/// waits while it is inside the grace and is removed at or past it, and a figure that is not a number
/// is removed too: only a number below the grace waits.
#[kani::proof]
fn only_a_disconnect_inside_the_grace_waits_and_a_figure_that_is_no_number_does_not() {
    let elapsed: Option<f64> = if kani::any() { Some(kani::any()) } else { None };
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    let phase = match kind {
        0 => ConnectionPhase::Healthy,
        1 => ConnectionPhase::Dead,
        _ => ConnectionPhase::Disconnected,
    };

    let verdict = verdict::judge_state(phase, elapsed);

    match phase {
        ConnectionPhase::Healthy => {
            assert_eq!(verdict, Verdict::Keep, "a healthy connection is kept")
        }
        ConnectionPhase::Dead => {
            assert_eq!(verdict, Verdict::Remove, "a dead connection is removed")
        }
        ConnectionPhase::Disconnected => {
            let inside = elapsed.is_none_or(|figure| figure < verdict::DISCONNECT_GRACE_MS);
            assert_eq!(
                verdict == Verdict::Wait,
                inside,
                "a disconnect waits exactly while it is inside the grace"
            );
        }
    }
    kani::cover!(
        phase == ConnectionPhase::Disconnected && elapsed.is_some_and(f64::is_nan),
        "a figure that is not a number"
    );
    kani::cover!(
        phase == ConnectionPhase::Disconnected && elapsed.is_some_and(|figure| figure < 0.0),
        "a negative figure"
    );
    kani::cover!(
        phase == ConnectionPhase::Disconnected
            && elapsed.is_some_and(|figure| figure >= verdict::DISCONNECT_GRACE_MS),
        "the grace is up"
    );
    kani::cover!(verdict == Verdict::Wait, "a wait");
}

/// Whatever the reading and the figure, a wait is a sleep of at least a millisecond and no more than the
/// grace, and a step is a wait exactly when the verdict is.
#[kani::proof]
fn a_sleep_is_never_longer_than_the_grace_and_never_zero() {
    let elapsed: f64 = kani::any();
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    let phase = match kind {
        0 => ConnectionPhase::Healthy,
        1 => ConnectionPhase::Dead,
        _ => ConnectionPhase::Disconnected,
    };

    let step = verdict::watch_step(phase, elapsed);

    if let verdict::WatchStep::SleepAgain(rest) = step {
        assert!(rest >= 1, "a sleep lasts at least a millisecond");
        assert!(
            f64::from(rest) <= verdict::DISCONNECT_GRACE_MS,
            "a sleep is no longer than the grace"
        );
        assert_eq!(
            verdict::judge_state(phase, Some(elapsed)),
            Verdict::Wait,
            "a step is a sleep exactly when the verdict is a wait"
        );
        // The sleep is what is left of the grace, rounded up: not less (the watchdog would look early and sleep again),
        // and at most a millisecond more.
        let left = verdict::DISCONNECT_GRACE_MS - elapsed.max(0.0);
        assert!(
            f64::from(rest) >= left,
            "a sleep is not shorter than what is left of the grace"
        );
        assert!(
            f64::from(rest) <= left + 1.0,
            "and it rounds up by at most a millisecond"
        );
    }
    kani::cover!(
        matches!(step, verdict::WatchStep::SleepAgain(1)),
        "the last millisecond"
    );
    kani::cover!(
        matches!(step, verdict::WatchStep::SleepAgain(10_000)),
        "the whole grace"
    );
    kani::cover!(
        matches!(step, verdict::WatchStep::SleepAgain(rest) if rest > 1 && rest < 10_000),
        "part of the grace"
    );
    kani::cover!(step == verdict::WatchStep::Remove, "a removal");
}
