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
