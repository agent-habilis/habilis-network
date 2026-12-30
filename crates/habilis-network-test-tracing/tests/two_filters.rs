//! The binary has 1 log subscriber, so a second filter would be lost in silence. A test
//! that reads a line of its filter then depends on which test started first.

use std::panic::AssertUnwindSafe;

#[test]
fn a_second_different_filter_in_one_binary_panics() {
    drop(habilis_network_test_tracing::init_capturing("first=info"));
    drop(habilis_network_test_tracing::init_capturing("first=info"));
    let outcome = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(|| {
        habilis_network_test_tracing::init_capturing("second=trace")
    }));
    let failure = outcome.expect_err("the second filter must panic");
    let text: &String = failure.downcast_ref().expect("a panic with a text");

    assert!(text.contains("2 log filters in 1 test binary"), "{text}");
}
