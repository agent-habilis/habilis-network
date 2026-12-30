//! A WARN that a test allows can come or not. It excuses that WARN only: the same text with
//! another field, or at another level, fails the test.

use std::panic::AssertUnwindSafe;

const ALLOWED: &str = "dial failed: timed out peer=7820c1cfba";

fn panic_text(body: impl FnOnce() + Send) -> Option<String> {
    let err = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(body)).err()?;
    let text: Option<&String> = err.downcast_ref();
    text.cloned()
}

#[test]
fn an_allowed_warn_that_occurs_passes() {
    let log = habilis_network_test_tracing::init();
    log.allow_warn(module_path!(), ALLOWED);
    tracing::warn!(peer = %"7820c1cfba", "dial failed: timed out");
}

#[test]
fn an_allowed_warn_that_does_not_occur_passes() {
    let log = habilis_network_test_tracing::init();
    log.allow_warn(module_path!(), ALLOWED);
}

#[test]
fn a_warn_that_the_calling_thread_allows_passes() {
    let _log = habilis_network_test_tracing::init();
    habilis_network_test_tracing::allow_warn(module_path!(), ALLOWED);
    tracing::warn!(peer = %"7820c1cfba", "dial failed: timed out");
}

#[test]
fn an_allowed_warn_does_not_excuse_the_same_warn_of_another_peer() {
    let text = panic_text(|| {
        let log = habilis_network_test_tracing::init();
        log.allow_warn(module_path!(), ALLOWED);
        tracing::warn!(peer = %"4b47487e43", "dial failed: timed out");
    });
    let text = text.expect("the guard must panic");
    assert!(text.contains("unexpected WARN"), "{text}");
    assert!(text.contains("peer=4b47487e43"), "{text}");
}

#[test]
fn an_allowed_warn_does_not_excuse_an_error_of_the_same_text() {
    let text = panic_text(|| {
        let log = habilis_network_test_tracing::init();
        log.allow_warn(module_path!(), ALLOWED);
        tracing::error!(peer = %"7820c1cfba", "dial failed: timed out");
    });
    let text = text.expect("the guard must panic");
    assert!(text.contains("unexpected ERROR"), "{text}");
}
