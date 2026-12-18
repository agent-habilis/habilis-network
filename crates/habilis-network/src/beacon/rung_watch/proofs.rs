//! Kani proofs of the fence on the reports of a rung.

use crate::beacon::rung_watch::{self, ReportStep};

/// A report of an older ask than the one in flight changes nothing, and a report that is kept is never older than
/// the floor or than the reading that it replaces: a stale holder never overwrites a newer one.
#[kani::proof]
fn a_report_of_an_older_ask_never_ends_a_newer_one_or_overwrites_a_newer_reading() {
    let asked: Option<u64> = if kani::any() { Some(kani::any()) } else { None };
    let floor: u64 = kani::any();
    let stored: Option<u64> = if kani::any() { Some(kani::any()) } else { None };
    let report: u64 = kani::any();

    let step = rung_watch::report_step(asked, floor, stored, report);

    if let Some(generation) = asked {
        assert_eq!(
            step == ReportStep::Ignored,
            generation != report,
            "a report is ignored exactly when it answers another ask than the one in flight"
        );
    }
    if matches!(step, ReportStep::Recorded | ReportStep::Unasked) {
        assert!(report >= floor, "a kept report is not older than the floor");
        assert!(
            stored.is_none_or(|generation| report >= generation),
            "a kept report does not overwrite a newer reading"
        );
    }
    kani::cover!(
        step == ReportStep::Ignored && asked.is_some(),
        "a report of another ask"
    );
    kani::cover!(
        step == ReportStep::AskEnded,
        "an ask ended by a stale answer"
    );
    kani::cover!(step == ReportStep::Recorded, "an answer kept");
    kani::cover!(
        step == ReportStep::Unasked,
        "an answer kept with no ask in flight"
    );
}
