//! A failure after a clear of the capture buffer prints the last lines, not the lines at the old place of the
//! event. The buffer is shared by the tests of a binary, so this test has a binary of its own.

use std::panic::AssertUnwindSafe;

mod support;

#[test]
fn a_failure_after_a_clear_prints_the_last_lines() {
    support::without_rust_log("a_failure_after_a_clear_prints_the_last_lines", || {
        let err = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(|| {
            let _log = habilis_network_test_tracing::init_capturing("capture_cleared=info");
            tracing::info!(target: "capture_cleared", "before the event");
            tracing::warn!(target: "elsewhere", "link lost");
            habilis_network_test_tracing::clear_captured_logs();
            for step in 0..250 {
                tracing::info!(target: "capture_cleared", "after the clear {step:03}");
            }
        }))
        .expect_err("the guard must panic");
        let text: &String = err.downcast_ref().expect("panic text");
        assert!(text.contains("link lost"), "{text}");
        assert!(text.contains("after the clear 249"), "{text}");
        assert!(!text.contains("after the clear 000"), "{text}");
    });
}
