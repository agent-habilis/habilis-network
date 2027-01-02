//! The captured lines that a failure prints are the lines around the first unexpected event. The capture buffer
//! is shared by the tests of a binary, so this test has a binary of its own.

use std::panic::AssertUnwindSafe;

mod support;

#[test]
fn a_failure_prints_the_lines_around_the_first_unexpected_event() {
    support::without_rust_log(
        "a_failure_prints_the_lines_around_the_first_unexpected_event",
        || {
            let err = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(|| {
                let log = habilis_network_test_tracing::init_capturing("capture_window=info");
                log.expect_warn("elsewhere", "slow relay");
                tracing::warn!(target: "elsewhere", "slow relay");
                for step in 0..250 {
                    tracing::info!(target: "capture_window", "early {step:03}");
                }
                tracing::warn!(target: "elsewhere", "link lost");
                for step in 0..250 {
                    tracing::info!(target: "capture_window", "late {step:03}");
                }
            }))
            .expect_err("the guard must panic");
            let text: &String = err.downcast_ref().expect("panic text");
            assert!(text.contains("early 249"), "{text}");
            assert!(text.contains("late 019"), "{text}");
            assert!(!text.contains("late 020"), "{text}");
            assert!(!text.contains("early 069"), "{text}");
        },
    );
}
