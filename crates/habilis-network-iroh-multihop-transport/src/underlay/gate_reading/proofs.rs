//! Kani proofs of when the relay gate reads and when it logs.

use std::time::Duration;

use crate::underlay::gate_reading::Reading;

/// A rule that allows the relay never reads. Otherwise a reading younger than the recheck stands, and one as old as it, or none,
/// is read again.
#[kani::proof]
fn an_allowed_relay_is_never_read_and_an_old_reading_is_read_again() {
    let allow: bool = kani::any();
    let known: bool = kani::any();
    let age_millis: u16 = kani::any();
    let recheck_millis: u16 = kani::any();
    let age = known.then(|| Duration::from_millis(u64::from(age_millis)));
    let recheck = Duration::from_millis(u64::from(recheck_millis));

    let step = Reading::of(allow, age, recheck);

    if allow {
        assert_eq!(step, Reading::NotNeeded, "an allowed relay never reads");
    } else {
        assert_eq!(
            step == Reading::Reuse,
            (known && age_millis < recheck_millis),
            "a reading is reused exactly while it is younger than the recheck"
        );
        assert_eq!(
            step == Reading::Reread,
            !(known && age_millis < recheck_millis),
            "no reading, or an old one, is read again"
        );
    }
    kani::cover!(step == Reading::Reuse, "a reading that stands");
    kani::cover!(step == Reading::Reread && age.is_some(), "an old reading");
    kani::cover!(step == Reading::Reread && age.is_none(), "no reading yet");
    kani::cover!(step == Reading::NotNeeded, "an allowed relay");
}

/// Only a refusal logs, and only a new one: a fresh reading or a verdict that moved. An admitted call never logs.
#[kani::proof]
fn only_a_new_refusal_logs() {
    let pick: u8 = kani::any();
    let step = match pick % 3 {
        0 => Reading::NotNeeded,
        1 => Reading::Reuse,
        _ => Reading::Reread,
    };
    let last_admitted: Option<bool> = kani::any();
    let admitted: bool = kani::any();

    let logs = step.logs(last_admitted, admitted);

    if admitted {
        assert!(!logs, "an admitted call is silent");
    }
    if logs {
        assert!(
            step == Reading::Reread || last_admitted != Some(admitted),
            "a log needs a fresh reading or a verdict that moved"
        );
    }
    if !admitted && (step == Reading::Reread || last_admitted != Some(admitted)) {
        assert!(
            logs,
            "a refusal on a fresh reading, or one that moved the verdict, is logged"
        );
    }
    if !admitted && step == Reading::Reuse && last_admitted == Some(false) {
        assert!(
            !logs,
            "a refusal that repeats on a reused reading is silent"
        );
    }
    kani::cover!(logs, "a new refusal");
    kani::cover!(!admitted && !logs, "a refusal that repeats");
}
