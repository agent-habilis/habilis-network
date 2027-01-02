//! An event that the filter of the capture drops has no line of its own. The captured lines that a failure prints are
//! then the last ones before the event, also when its thread wrote an older line. The capture buffer is shared by the
//! tests of a binary, so this test has a binary of its own.

use std::panic::AssertUnwindSafe;
use std::thread;

mod support;

#[test]
fn an_event_with_no_line_prints_the_lines_just_before_it() {
    support::without_rust_log(
        "an_event_with_no_line_prints_the_lines_just_before_it",
        || {
            let failure = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(|| {
                let _log = habilis_network_test_tracing::init_capturing("capture_excluded=info");
                tracing::info!(target: "capture_excluded", "the old line");
                let log = || {
                    for step in 0..250 {
                        tracing::info!(target: "capture_excluded", "other {step:03}");
                    }
                };
                thread::spawn(log).join().expect("the other thread logs");
                tracing::warn!(target: "elsewhere", "link lost");
            }))
            .expect_err("the guard must panic");
            let text: &String = failure.downcast_ref().expect("panic text");
            assert!(text.contains("other 249"), "{text}");
            assert!(!text.contains("the old line"), "{text}");
        },
    );
}
